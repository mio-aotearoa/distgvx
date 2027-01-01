package coord

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// maxLogBytes bounds the ring buffer of one process.
const maxLogBytes = 1 << 20

// healthyWindow is how long a node may go without a heartbeat before the
// coordinator stops placing new processes on it and fails its processes.
const healthyWindow = 20 * time.Second

// maxFinished is how many finished processes stay in the table. Each one can
// hold a full log ring, so without a limit the coordinator grows for ever.
const maxFinished = 1024

// Store is the coordinator state: the node registry, the process table and the
// log rings. One mutex guards all of it; the table is small and every operation
// is short.
type Store struct {
	mu      sync.Mutex
	token   string
	started time.Time
	nodes   map[string]*nodeState
	procs   map[int32]*procState
	nextPID int32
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
	// delivered is true once a node took the exec job.
	delivered bool
}

// New creates an empty store. token guards every request.
func New(token string) *Store {
	return &Store{
		token:   token,
		started: time.Now(),
		nodes:   make(map[string]*nodeState),
		procs:   make(map[int32]*procState),
		nextPID: 1000,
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

// Register adds or refreshes a container. The key is derived from the node name
// and the container name, so a restarting agent keeps its identity and its
// running count resets.
//
// A new Instance under a known key is a new agent process with a new sandbox,
// so every process that the old one took is gone and fails here. Jobs that are
// still queued go to the new agent. The same Instance is a live agent that
// registers again, for example after a coordinator restart.
func (s *Store) Register(n api.Node) api.Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n.Name == "" {
		n.Name = n.ID
	}
	if n.Container == "" {
		n.Container = api.DefaultContainer
	}
	id := NodeID(n.Name, n.Container)
	n.ID = id
	now := time.Now()
	// After a coordinator restart the nodes still run processes with PIDs of
	// the old table. Continue above them.
	s.nextPID = max(s.nextPID, n.LastPID)
	if st, ok := s.nodes[id]; ok {
		if n.Instance != st.node.Instance {
			for _, ps := range s.procs {
				if ps.proc.NodeID == id && ps.delivered && !ps.proc.Done() {
					s.failLocked(ps, now, fmt.Sprintf("node %s restarted; the sandbox died with it", n.Name))
				}
			}
		}
		n.StartedAt = st.node.StartedAt
		n.LastSeen = now
		n.Healthy = true
		st.node = n
		return n
	}
	n.StartedAt = now
	n.LastSeen = now
	n.Healthy = true
	s.nodes[id] = &nodeState{node: n, jobs: make(chan api.Job, 128)}
	return n
}

// Heartbeat records live counters from a node.
func (s *Store) Heartbeat(id string, hb api.Heartbeat) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.nodes[id]
	if !ok {
		return false
	}
	st.node.LastSeen = time.Now()
	st.node.Running = hb.Running
	st.node.Total = hb.Total
	st.node.Healthy = true
	return true
}

// Nodes returns a snapshot of the registry, sorted by ID.
func (s *Store) Nodes() []api.Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]api.Node, 0, len(s.nodes))
	for _, st := range s.nodes {
		n := st.node
		n.Healthy = time.Since(n.LastSeen) <= healthyWindow
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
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
	s.nextPID++
	p := api.Process{
		PID:       s.nextPID,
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
	s.enqueueLocked(st, api.Job{
		Kind:  api.JobExec,
		PID:   p.PID,
		Argv:  p.Argv,
		Env:   p.Env,
		Dir:   p.Dir,
		User:  p.User,
		Stdin: append([]byte(nil), req.Stdin...),
	})
	// Return the stored process, not the copy above: a full queue fails it at
	// once, and the caller must see that state.
	return ps.proc, nil
}

// pickLocked chooses a container: an explicit node name or container ID wins,
// otherwise the healthy container with the fewest running processes, round
// robin on ties. An empty container name means "any container".
//
// The load is the larger of the last heartbeat count and the unfinished
// processes in the table. The heartbeat alone is up to 5 s old, so a burst of
// starts would all land on one container.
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
	live := make(map[string]int)
	for _, ps := range s.procs {
		if !ps.proc.Done() {
			live[ps.proc.NodeID]++
		}
	}
	best := -1
	var ties []string
	for _, id := range candidates {
		load := max(live[id], s.nodes[id].node.Running)
		switch {
		case best < 0 || load < best:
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

func (s *Store) enqueueLocked(st *nodeState, job api.Job) {
	s.nextJob++
	job.ID = s.nextJob
	select {
	case st.jobs <- job:
	default:
		// A node that cannot keep up misses the job rather than blocking the
		// whole coordinator, so the process is failed here instead of waiting
		// forever.
		if job.Kind == api.JobExec {
			if ps, ok := s.procs[job.PID]; ok && !ps.proc.Done() {
				s.failLocked(ps, time.Now(), "node queue is full")
			}
		}
	}
}

// Reap fails processes that can never finish: processes placed on a node that
// went down, because the sandbox died with the node. It also drops jobs that
// are still queued for a node that is down, and the oldest finished processes
// above maxFinished. It is safe to call it often.
func (s *Store) Reap() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	down := make(map[string]bool)
	for id, st := range s.nodes {
		if now.Sub(st.node.LastSeen) > healthyWindow {
			down[id] = true
		}
	}
	for _, ps := range s.procs {
		if ps.proc.Done() {
			continue
		}
		switch {
		case down[ps.proc.NodeID] && ps.proc.State == api.StatePending:
			s.failLocked(ps, now, fmt.Sprintf("node %s went down before the process started", ps.proc.Node))
		case down[ps.proc.NodeID]:
			s.failLocked(ps, now, fmt.Sprintf("node %s went down; the sandbox died with it", ps.proc.Node))
		}
	}
	for id := range down {
		st := s.nodes[id]
	drain:
		for {
			select {
			case <-st.jobs:
			default:
				break drain
			}
		}
	}
	s.pruneLocked()
}

// pruneLocked forgets the processes that finished first when more than
// maxFinished are in the table. Their PIDs are not used again.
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
	ps.logs.finish()
}

// WaitJob blocks until a job is available for the node or ctx is done.
func (s *Store) WaitJob(ctx context.Context, nodeID string) (api.Job, error) {
	s.mu.Lock()
	st, ok := s.nodes[nodeID]
	s.mu.Unlock()
	if !ok {
		return api.Job{}, fmt.Errorf("unknown node %q", nodeID)
	}
	select {
	case job := <-st.jobs:
		s.setDelivered(job)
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

func (s *Store) setDelivered(job api.Job) {
	if job.Kind != api.JobExec {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ps, ok := s.procs[job.PID]; ok {
		ps.delivered = true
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
	if !ok {
		return fmt.Errorf("pid %d has no live node", pid)
	}
	s.enqueueLocked(st, api.Job{
		Kind:     api.JobSignal,
		PID:      pid,
		GuestPID: ps.proc.GuestPID,
		Signal:   sig,
	})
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
	ps.proc.GuestPID = guestPID
	if !ps.proc.Done() {
		ps.proc.State = api.StateRunning
	}
	return true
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
	ps.logs.finish()
	return true
}

// AppendLog adds output to the ring of a process.
func (s *Store) AppendLog(pid int32, recs []api.LogRecord) {
	s.mu.Lock()
	ps, ok := s.procs[pid]
	s.mu.Unlock()
	if !ok || len(recs) == 0 {
		return
	}
	ps.logs.add(recs)
	s.mu.Lock()
	if cur, ok := s.procs[pid]; ok {
		cur.proc.LogBytes += int64(recordBytes(recs))
	}
	s.mu.Unlock()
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

func recordBytes(recs []api.LogRecord) int {
	n := 0
	for _, r := range recs {
		n += len(r.Data)
	}
	return n
}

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
		b.bytes += len(r.Data)
	}
	for b.bytes > b.max && len(b.recs) > 1 {
		b.bytes -= len(b.recs[0].Data)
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
