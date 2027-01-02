package coord

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// maxLogBytes bounds the ring buffer of one process.
const maxLogBytes = 1 << 20

const (
	// healthyWindow is how long a node may go without a heartbeat before the
	// coordinator stops placing new processes on it and calls its processes
	// lost.
	healthyWindow = 20 * time.Second
	// lostWindow is how long a node may be silent before its processes fail.
	lostWindow = 2 * time.Minute
	// forgetWindow is how long a silent node stays in the registry.
	forgetWindow = 24 * time.Hour
	// maxMissed is how many heartbeats in a row may leave out a process that
	// the node took. One or two can be older than the job.
	maxMissed = 3
)

// maxFinished is how many finished processes stay in the table. Each one can
// hold a full log ring, so without a limit the coordinator grows for ever.
const maxFinished = 1024

// Store is the coordinator state: the node registry, the process table and the
// log rings. One mutex guards all of it; the table is small and every operation
// is short.
type Store struct {
	mu      sync.Mutex
	token   string
	epoch   string
	started time.Time
	nodes   map[string]*nodeState
	procs   map[int32]*procState
	pids    pidAllocator
	nextJob int64
	picks   int
}

type nodeState struct {
	node api.Node
	jobs chan api.Job
}

type procState struct {
	proc api.Process
	logs *logBuf
	// job is the exec job. It is dropped once the process started.
	job api.Job
	// delivered is true once a node took the exec job, and missed counts the
	// heartbeats since then that do not name the process.
	delivered bool
	missed    int
	// abandoned is true when the coordinator failed the process although its
	// node may still run it. The node must kill it when it comes back.
	abandoned bool
	lastBatch int64 // highest output batch in logs
}

// New creates an empty store. token guards every request.
func New(token string) *Store {
	return &Store{
		token:   token,
		epoch:   rand.Text(),
		started: time.Now(),
		nodes:   make(map[string]*nodeState),
		procs:   make(map[int32]*procState),
		pids:    pidAllocator{next: minPID},
	}
}

// Token returns the cluster token.
func (s *Store) Token() string { return s.token }

// NodeID is the registry key of one container: "name/container". Two agents
// with the same name but different containers are two registry entries.
func NodeID(name, container string) string {
	if container == "" {
		container = api.DefaultContainer
	}
	return name + "/" + container
}

var (
	errNoNodeID    = errors.New("node is required")
	errUnknownNode = errors.New("unknown node")
	// errInstance answers an agent whose name belongs to another agent.
	errInstance = errors.New("another agent uses this node and container name")
)

// Register adds or refreshes a container. The key is derived from the node name
// and the container name, so a restarting agent keeps its identity.
//
// A new Instance under a known key is a new agent process with a new sandbox.
// It is refused while the old agent still sends heartbeats, because two agents
// with one name would steal each other's jobs. Otherwise every process that the
// old one took is gone and fails here, and jobs that are still queued go to the
// new agent. The same Instance is a live agent that registers again.
//
// live are the processes that the agent holds. The ones that are not in the
// table come from before a coordinator restart and are added again.
func (s *Store) Register(n api.Node, live []api.Process) (api.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n.Container == "" {
		n.Container = api.DefaultContainer
	}
	id := NodeID(n.Name, n.Container)
	now := time.Now()
	n.ID = id
	n.StartedAt = now
	n.LastSeen = now
	n.Healthy = true
	st, ok := s.nodes[id]
	if !ok {
		st = &nodeState{jobs: make(chan api.Job, 128)}
		s.nodes[id] = st
	} else {
		if n.Instance != st.node.Instance {
			if now.Sub(st.node.LastSeen) <= healthyWindow {
				return api.Node{}, errInstance
			}
			for _, ps := range s.procs {
				if ps.proc.NodeID == id && ps.delivered && !ps.proc.Done() {
					s.failLocked(ps, now, fmt.Sprintf("node %s restarted; the sandbox died with it", n.Name))
				}
			}
		}
		n.StartedAt = st.node.StartedAt
	}
	st.node = n
	for _, p := range live {
		s.adoptLocked(st, p)
	}
	return n, nil
}

// adoptLocked adds a process that a node holds and that is not in the table.
// Its earlier output went away with the old coordinator.
func (s *Store) adoptLocked(st *nodeState, p api.Process) {
	if _, ok := s.procs[p.PID]; ok || p.PID <= 0 {
		return
	}
	p.Node, p.NodeID, p.Container = st.node.Name, st.node.ID, st.node.Container
	p.State = api.StatePending
	if p.GuestPID != 0 {
		p.State = api.StateRunning
	}
	p.EndedAt = nil
	p.LogBytes = 0
	ps := &procState{proc: p, logs: newLogBuf(maxLogBytes), delivered: true}
	ps.logs.add([]api.LogRecord{{
		Stream: api.StreamSystem,
		Data:   []byte("the coordinator restarted; its log starts again here\n"),
	}})
	s.procs[p.PID] = ps
	s.pids.skipTo(p.PID)
}

// Leave removes a container whose agent stops. Its sandbox stops with it, so
// its processes fail at once and not after the lost window.
func (s *Store) Leave(id, instance, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.nodeLocked(id, instance)
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("node %s stopped", st.node.Name)
	if reason != "" {
		msg += ": " + reason
	}
	now := time.Now()
	for _, ps := range s.procs {
		if ps.proc.NodeID == id && !ps.proc.Done() {
			s.failLocked(ps, now, msg)
		}
	}
	delete(s.nodes, id)
	return nil
}

// nodeLocked returns a container when instance is the agent that owns it.
func (s *Store) nodeLocked(id, instance string) (*nodeState, error) {
	if id == "" {
		return nil, errNoNodeID
	}
	st, ok := s.nodes[id]
	if !ok {
		return nil, errUnknownNode
	}
	if st.node.Instance != instance {
		return nil, errInstance
	}
	return st, nil
}

// Heartbeat records that a node is alive and compares the processes that it
// holds with the table:
//
//   - A lost process that the node holds is running again.
//   - A process that the node holds but that the table gave up is in the kill
//     list of the answer.
//   - A process that the node took but does not name is gone. It starts again
//     when the job was lost on the way, and fails when it had started.
func (s *Store) Heartbeat(id, instance string, hb api.Heartbeat) (api.HeartbeatReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.nodeLocked(id, instance)
	if err != nil {
		return api.HeartbeatReply{}, err
	}
	now := time.Now()
	st.node.LastSeen = now
	st.node.Total = hb.Total
	var reply api.HeartbeatReply
	held := make(map[int32]bool)
	for _, h := range hb.Processes {
		ps, ok := s.procs[h.PID]
		if !ok || ps.proc.NodeID != id || ps.abandoned {
			reply.Kill = append(reply.Kill, h.PID)
			continue
		}
		held[h.PID] = true
		ps.missed = 0
		if h.GuestPID != 0 {
			s.startedLocked(ps, h.GuestPID)
		} else if ps.proc.State == api.StateLost {
			ps.proc.State = api.StatePending
		}
	}
	for pid, ps := range s.procs {
		if ps.proc.NodeID != id || !ps.delivered || ps.proc.Done() || held[pid] {
			continue
		}
		if ps.missed++; ps.missed < maxMissed {
			continue
		}
		if ps.proc.GuestPID == 0 && ps.job.Kind != "" {
			ps.proc.State = api.StatePending
			ps.delivered = false
			s.enqueueLocked(st, ps.job)
			continue
		}
		s.failLocked(ps, now, fmt.Sprintf("node %s no longer has the process", st.node.Name))
	}
	return reply, nil
}

// Nodes returns a snapshot of the registry, sorted by ID.
func (s *Store) Nodes() []api.Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	live := s.liveLocked()
	out := make([]api.Node, 0, len(s.nodes))
	for _, st := range s.nodes {
		n := st.node
		n.Running = live[n.ID]
		n.Healthy = time.Since(n.LastSeen) <= healthyWindow
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// liveLocked counts the unfinished processes of every container.
func (s *Store) liveLocked() map[string]int {
	live := make(map[string]int)
	for _, ps := range s.procs {
		if !ps.proc.Done() {
			live[ps.proc.NodeID]++
		}
	}
	return live
}

// Shares returns the union of the share lists that the nodes reported, with the
// most restrictive mode for a path that two nodes disagree on.
func (s *Store) Shares() []api.Share {
	s.mu.Lock()
	defer s.mu.Unlock()
	byPath := make(map[string]string)
	for _, st := range s.nodes {
		for _, sh := range st.node.Shares {
			if old, ok := byPath[sh.Path]; ok && old == "ro" {
				continue
			}
			byPath[sh.Path] = sh.Mode
		}
	}
	out := make([]api.Share, 0, len(byPath))
	for path, mode := range byPath {
		out = append(out, api.Share{Path: path, Mode: mode})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

var errNoNode = fmt.Errorf("no healthy node")

// Start allocates a cluster PID and places the process on a node. The node gets
// the job through its long poll.
func (s *Store) Start(req api.StartRequest) (api.Process, error) {
	if len(req.Argv) == 0 {
		return api.Process{}, fmt.Errorf("empty argv")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id, err := s.pickLocked(req.Node, req.Container)
	if err != nil {
		return api.Process{}, err
	}
	st := s.nodes[id]
	pid, err := s.pids.alloc(func(pid int32) bool { _, used := s.procs[pid]; return used })
	if err != nil {
		return api.Process{}, err
	}
	p := api.Process{
		PID:       pid,
		Node:      st.node.Name,
		NodeID:    id,
		Container: st.node.Container,
		Argv:      append([]string(nil), req.Argv...),
		Env:       append([]string(nil), req.Env...),
		Dir:       req.Dir,
		User:      req.User,
		Comm:      req.Argv[0],
		State:     api.StatePending,
		StartedAt: time.Now(),
	}
	ps := &procState{proc: p, logs: newLogBuf(maxLogBytes)}
	s.procs[p.PID] = ps
	ps.job = api.Job{
		Kind:  api.JobExec,
		PID:   p.PID,
		Argv:  p.Argv,
		Env:   p.Env,
		Dir:   p.Dir,
		User:  p.User,
		Stdin: append([]byte(nil), req.Stdin...),
	}
	s.enqueueLocked(st, ps.job)
	// Return the stored process, not the copy above: a full queue fails it at
	// once, and the caller must see that state.
	return ps.proc, nil
}

// pickLocked chooses a container: an explicit node name or container ID wins,
// otherwise the healthy container with the smallest part of its -max-procs in
// use, round robin on ties. An empty container name means "any container".
func (s *Store) pickLocked(want, container string) (string, error) {
	now := time.Now()
	var candidates []string
	for id, st := range s.nodes {
		if now.Sub(st.node.LastSeen) > healthyWindow {
			continue
		}
		if want != "" && id != want && st.node.Name != want {
			continue
		}
		if container != "" && st.node.Container != container {
			continue
		}
		candidates = append(candidates, id)
	}
	if want != "" && len(candidates) == 0 {
		known, healthy := false, false
		for id, st := range s.nodes {
			if id == want || st.node.Name == want {
				known = true
				healthy = healthy || now.Sub(st.node.LastSeen) <= healthyWindow
			}
		}
		switch {
		case !known:
			return "", fmt.Errorf("unknown node %q", want)
		case !healthy:
			return "", fmt.Errorf("node %q is down", want)
		}
		return "", fmt.Errorf("node %q has no healthy container %q", want, container)
	}
	if len(candidates) == 0 {
		if container != "" {
			return "", fmt.Errorf("no healthy node in container %q", container)
		}
		return "", errNoNode
	}
	sort.Strings(candidates)
	live := s.liveLocked()
	best := 0.0
	var ties []string
	for _, id := range candidates {
		load := float64(live[id]) / float64(max(s.nodes[id].node.MaxProcs, 1))
		switch {
		case len(ties) == 0 || load < best:
			best = load
			ties = []string{id}
		case load == best:
			ties = append(ties, id)
		}
	}
	pick := ties[s.picks%len(ties)]
	s.picks++
	return pick, nil
}

// enqueueLocked reports whether the queue had room.
func (s *Store) enqueueLocked(st *nodeState, job api.Job) bool {
	s.nextJob++
	job.ID = s.nextJob
	select {
	case st.jobs <- job:
		return true
	default:
		// A node that cannot keep up misses the job rather than blocking the
		// whole coordinator, so the process is failed here instead of waiting
		// forever.
		if job.Kind == api.JobExec {
			if ps, ok := s.procs[job.PID]; ok && !ps.proc.Done() {
				s.failLocked(ps, time.Now(), "node queue is full")
			}
		}
		return false
	}
}

// Reap updates the processes of silent nodes. First they are lost: the node may
// only have a network problem. After lostWindow they fail, and the node gets
// the order to kill them if it ever comes back. A process that the node never
// took fails at once. Reap also forgets old nodes and the oldest finished
// processes above maxFinished. It is safe to call it often.
func (s *Store) Reap() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	silent := make(map[string]time.Duration)
	for id, st := range s.nodes {
		if d := now.Sub(st.node.LastSeen); d > healthyWindow {
			silent[id] = d
		}
	}
	for _, ps := range s.procs {
		d, down := silent[ps.proc.NodeID]
		if !down || ps.proc.Done() {
			continue
		}
		switch {
		case !ps.delivered:
			s.failLocked(ps, now, fmt.Sprintf("node %s went down before the process started", ps.proc.Node))
		case d > lostWindow:
			s.failLocked(ps, now, fmt.Sprintf("node %s went down", ps.proc.Node))
			ps.abandoned = true
		default:
			ps.proc.State = api.StateLost
		}
	}
	for id, d := range silent {
		st := s.nodes[id]
	drain:
		for {
			select {
			case <-st.jobs:
			default:
				break drain
			}
		}
		if d > forgetWindow {
			delete(s.nodes, id)
		}
	}
	s.pruneLocked()
}

// pruneLocked forgets the processes that finished first when more than
// maxFinished are in the table.
func (s *Store) pruneLocked() {
	var done []*procState
	for _, ps := range s.procs {
		if ps.proc.Done() {
			done = append(done, ps)
		}
	}
	if len(done) <= maxFinished {
		return
	}
	sort.Slice(done, func(i, j int) bool { return done[i].proc.EndedAt.Before(*done[j].proc.EndedAt) })
	for _, ps := range done[:len(done)-maxFinished] {
		delete(s.procs, ps.proc.PID)
	}
}

func (s *Store) failLocked(ps *procState, now time.Time, msg string) {
	ps.proc.State = api.StateFailed
	ps.proc.Error = msg
	ps.proc.EndedAt = &now
	ps.job = api.Job{}
	ps.logs.finish()
}

// WaitJob blocks until a job is available for the node or ctx is done.
func (s *Store) WaitJob(ctx context.Context, nodeID, instance string) (api.Job, error) {
	s.mu.Lock()
	st, err := s.nodeLocked(nodeID, instance)
	s.mu.Unlock()
	if err != nil {
		return api.Job{}, err
	}
	select {
	case job := <-st.jobs:
		s.mu.Lock()
		defer s.mu.Unlock()
		if st.node.Instance != instance {
			// A new agent took over while this one waited.
			s.enqueueLocked(st, job)
			return api.Job{}, errInstance
		}
		if ps, ok := s.procs[job.PID]; ok && job.Kind == api.JobExec {
			ps.delivered = true
			ps.missed = 0
		}
		return job, nil
	case <-ctx.Done():
		return api.Job{}, ctx.Err()
	}
}

// Requeue puts back a job that WaitJob returned but that did not reach the
// node, because the node's poll connection was already gone. A process that
// failed in the meantime must not start any more, so its job is dropped.
func (s *Store) Requeue(nodeID string, job api.Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if job.Kind == api.JobExec {
		ps, ok := s.procs[job.PID]
		if !ok || ps.proc.Done() {
			return
		}
		ps.delivered = false
	}
	if st, ok := s.nodes[nodeID]; ok {
		s.enqueueLocked(st, job)
	}
}

// Signal queues a POSIX signal for a running process.
func (s *Store) Signal(pid int32, sig string) error {
	if sig == "" {
		sig = "SIGTERM"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.procs[pid]
	if !ok {
		return fmt.Errorf("unknown pid %d", pid)
	}
	if ps.proc.Done() {
		return fmt.Errorf("pid %d is not running", pid)
	}
	st, ok := s.nodes[ps.proc.NodeID]
	if !ok || ps.proc.State == api.StateLost {
		return fmt.Errorf("pid %d: node %s does not answer", pid, ps.proc.Node)
	}
	if !s.enqueueLocked(st, api.Job{
		Kind:     api.JobSignal,
		PID:      pid,
		GuestPID: ps.proc.GuestPID,
		Signal:   sig,
	}) {
		return fmt.Errorf("pid %d: node queue is full", pid)
	}
	return nil
}

// Started records the guest PID of a process and moves it to running. The
// report of a short process can arrive after its exit report; the process then
// keeps its terminal state.
func (s *Store) Started(pid, guestPID int32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.procs[pid]
	if !ok {
		return false
	}
	s.startedLocked(ps, guestPID)
	return true
}

func (s *Store) startedLocked(ps *procState, guestPID int32) {
	ps.proc.GuestPID = guestPID
	ps.job = api.Job{}
	if !ps.proc.Done() {
		ps.proc.State = api.StateRunning
	}
}

// Exit records the terminal state of a process. The first terminal state wins,
// so a repeated report changes nothing.
func (s *Store) Exit(pid int32, rep api.ExitReport) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.procs[pid]
	if !ok {
		return false
	}
	if ps.proc.Done() {
		return true
	}
	now := time.Now()
	if ps.proc.GuestPID == 0 {
		ps.proc.GuestPID = rep.GuestPID
	}
	ps.proc.ExitCode = rep.ExitCode
	ps.proc.Signal = rep.Signal
	ps.proc.Error = rep.Error
	ps.proc.EndedAt = &now
	switch {
	case rep.Error != "":
		ps.proc.State = api.StateFailed
	case rep.Signal != 0:
		ps.proc.State = api.StateKilled
	default:
		ps.proc.State = api.StateExited
	}
	ps.job = api.Job{}
	ps.logs.finish()
	return true
}

// AppendLog adds output to the ring of a process. The agent numbers its batches
// from 1 and sends one again when it got no answer, so a batch that is already
// in the ring is dropped. Batch 0 is never dropped.
func (s *Store) AppendLog(pid int32, batch int64, recs []api.LogRecord) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.procs[pid]
	if !ok {
		return false
	}
	if batch != 0 {
		if batch <= ps.lastBatch {
			return true
		}
		ps.lastBatch = batch
	}
	ps.logs.add(recs)
	for _, r := range recs {
		ps.proc.LogBytes += int64(len(r.Data))
	}
	return true
}

// Logs returns buffered output from index from, optionally waiting for more.
func (s *Store) Logs(ctx context.Context, pid int32, from int, wait bool) (api.LogPage, error) {
	s.mu.Lock()
	ps, ok := s.procs[pid]
	s.mu.Unlock()
	if !ok {
		return api.LogPage{}, fmt.Errorf("unknown pid %d", pid)
	}
	if wait {
		ps.logs.wait(ctx, from)
	}
	// Read the state before the records. The other way round, output and the
	// exit could both arrive in between, and a reader that stops at Done would
	// miss that output.
	s.mu.Lock()
	p := ps.proc
	s.mu.Unlock()
	recs, from, next := ps.logs.page(from)
	return api.LogPage{
		Records:  recs,
		From:     from,
		Next:     next,
		State:    p.State,
		ExitCode: p.ExitCode,
		Signal:   p.Signal,
		Error:    p.Error,
		Done:     p.Done(),
		Epoch:    s.epoch,
	}, nil
}

// Process returns one process by cluster PID.
func (s *Store) Process(pid int32) (api.Process, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.procs[pid]
	if !ok {
		return api.Process{}, false
	}
	return ps.proc, true
}

// Processes returns the process table sorted by cluster PID.
func (s *Store) Processes() []api.Process {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]api.Process, 0, len(s.procs))
	for _, ps := range s.procs {
		out = append(out, ps.proc)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PID < out[j].PID })
	return out
}

// Cluster returns the description that the CLI prints.
func (s *Store) Cluster(coordinator string) api.ClusterInfo {
	return api.ClusterInfo{
		Coordinator: coordinator,
		APIVersion:  api.APIVersion,
		StartedAt:   s.started,
		Nodes:       s.Nodes(),
		Shares:      s.Shares(),
	}
}

// recordOverhead is added to the size of every record, so that many tiny ones
// cannot make the ring or a JSON page much larger than maxLogBytes.
const recordOverhead = 64

func recordCost(r api.LogRecord) int { return len(r.Data) + recordOverhead }

// logBuf is a bounded ring of log records with a change notification.
type logBuf struct {
	mu     sync.Mutex
	recs   []api.LogRecord
	base   int
	bytes  int
	max    int
	notify chan struct{}
	done   bool // the process ended, so a reader must not wait for more
}

func newLogBuf(max int) *logBuf { return &logBuf{max: max} }

func (b *logBuf) add(recs []api.LogRecord) {
	b.mu.Lock()
	b.recs = append(b.recs, recs...)
	for _, r := range recs {
		b.bytes += recordCost(r)
	}
	for b.bytes > b.max && len(b.recs) > 1 {
		b.bytes -= recordCost(b.recs[0])
		b.recs[0] = api.LogRecord{} // release the data; the array lives on
		b.recs = b.recs[1:]
		b.base++
	}
	b.wakeLocked()
	b.mu.Unlock()
}

// finish wakes every waiting reader and keeps later ones from waiting.
func (b *logBuf) finish() {
	b.mu.Lock()
	b.done = true
	b.wakeLocked()
	b.mu.Unlock()
}

func (b *logBuf) wakeLocked() {
	if b.notify != nil {
		close(b.notify)
		b.notify = nil
	}
}

// page returns the records from index from on, the index of the first one and
// the index after the last one. Records that left the ring are skipped.
func (b *logBuf) page(from int) (recs []api.LogRecord, first, next int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if from < b.base {
		from = b.base
	}
	if from > b.base+len(b.recs) {
		from = b.base + len(b.recs)
	}
	off := from - b.base
	return append([]api.LogRecord(nil), b.recs[off:]...), from, b.base + len(b.recs)
}

// wait blocks until a record at or after from exists, the process ends, or ctx
// is done.
func (b *logBuf) wait(ctx context.Context, from int) {
	for {
		b.mu.Lock()
		if b.done || from < b.base+len(b.recs) {
			b.mu.Unlock()
			return
		}
		if b.notify == nil {
			b.notify = make(chan struct{})
		}
		ch := b.notify
		b.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}
