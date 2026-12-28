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
	if st, ok := s.nodes[id]; ok {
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

// Nodes returns a snapshot of the registry, healthy nodes first.
func (s *Store) Nodes() []api.Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]api.Node, 0, len(s.nodes))
	for _, st := range s.nodes {
		n := st.node
		n.Healthy = time.Since(n.LastSeen) <= healthyWindow
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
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
		if st, ok := s.nodes[want]; ok {
			if now.Sub(st.node.LastSeen) > healthyWindow {
				return "", fmt.Errorf("node %q is down", st.node.Name)
			}
			return "", fmt.Errorf("node %q is not in container %q", want, container)
		}
		return "", fmt.Errorf("unknown node %q", want)
	}
	if len(candidates) == 0 {
		if container != "" {
			return "", fmt.Errorf("no healthy node in container %q", container)
		}
		return "", errNoNode
	}
	sort.Strings(candidates)
	sort.SliceStable(candidates, func(i, j int) bool {
		return s.nodes[candidates[i]].node.Running < s.nodes[candidates[j]].node.Running
	})
	best := s.nodes[candidates[0]].node.Running
	var ties []string
	for _, id := range candidates {
		if s.nodes[id].node.Running == best {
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
// are still queued for a node that is down. It is safe to call it often.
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
}

func (s *Store) failLocked(ps *procState, now time.Time, msg string) {
	ps.proc.State = api.StateFailed
	ps.proc.Error = msg
	ps.proc.EndedAt = &now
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
		return job, nil
	case <-ctx.Done():
		return api.Job{}, ctx.Err()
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

// Started records the guest PID of a process and moves it to running.
func (s *Store) Started(pid, guestPID int32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.procs[pid]
	if !ok {
		return false
	}
	ps.proc.GuestPID = guestPID
	ps.proc.State = api.StateRunning
	return true
}

// Exit records the terminal state of a process.
func (s *Store) Exit(pid int32, rep api.ExitReport) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.procs[pid]
	if !ok {
		return false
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
	if !wait {
		recs, next := ps.logs.page(from)
		return s.pageOf(ps, recs, from, next), nil
	}
	recs, next := ps.logs.wait(ctx, from)
	return s.pageOf(ps, recs, from, next), nil
}

func (s *Store) pageOf(ps *procState, recs []api.LogRecord, from, next int) api.LogPage {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := ps.proc
	return api.LogPage{
		Records:  recs,
		From:     from,
		Next:     next,
		State:    p.State,
		ExitCode: p.ExitCode,
		Signal:   p.Signal,
		Error:    p.Error,
		Done:     p.Done(),
	}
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
		b.recs = b.recs[1:]
		b.base++
	}
	if b.notify != nil {
		close(b.notify)
		b.notify = nil
	}
	b.mu.Unlock()
}

func (b *logBuf) page(from int) ([]api.LogRecord, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if from < b.base {
		from = b.base
	}
	if from > b.base+len(b.recs) {
		from = b.base + len(b.recs)
	}
	off := from - b.base
	return append([]api.LogRecord(nil), b.recs[off:]...), b.base + len(b.recs)
}

func (b *logBuf) wait(ctx context.Context, from int) ([]api.LogRecord, int) {
	for {
		b.mu.Lock()
		if from < b.base {
			from = b.base
		}
		if from < b.base+len(b.recs) {
			off := from - b.base
			recs := append([]api.LogRecord(nil), b.recs[off:]...)
			next := b.base + len(b.recs)
			b.mu.Unlock()
			return recs, next
		}
		ch := b.notify
		if ch == nil {
			ch = make(chan struct{})
			b.notify = ch
		}
		b.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			b.mu.Lock()
			next := b.base + len(b.recs)
			b.mu.Unlock()
			return nil, next
		}
	}
}
