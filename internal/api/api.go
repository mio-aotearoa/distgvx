// Package api holds the wire types shared by the distgvx coordinator, the node
// agent and the CLI. All of them are JSON over HTTP.
package api

import "time"

// APIVersion changes when the wire format changes. Every request except
// /healthz carries it in VersionHeader, and the coordinator refuses another
// version, so an old binary gets a clear error instead of odd behaviour.
const APIVersion = 2

const (
	// TokenHeader carries the cluster token on every request except /healthz.
	TokenHeader = "X-Distgvx-Token"
	// VersionHeader carries APIVersion.
	VersionHeader = "X-Distgvx-Api-Version"
)

// Share is one path that every node exposes at the same absolute path. Mode is
// "ro" or "rw".
type Share struct {
	Path string `json:"path"`
	Mode string `json:"mode"`
}

// DefaultContainer is the container name a node uses when it does not name
// one. A container is one gvx sandbox; a node can run several, each with its
// own image, rootfs, PID namespace and network namespace.
const DefaultContainer = "default"

// Node is one registered container: one node agent, one sandbox. Name is the
// machine; Container tells apart several sandboxes on that machine.
type Node struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Container string    `json:"container"`
	Addr      string    `json:"addr,omitempty"`
	SandboxID string    `json:"sandbox_id,omitempty"`
	Backend   string    `json:"backend,omitempty"`
	Image     string    `json:"image,omitempty"`
	Shares    []Share   `json:"shares,omitempty"`
	StartedAt time.Time `json:"started_at"`
	LastSeen  time.Time `json:"last_seen"`
	MaxProcs  int       `json:"max_procs,omitempty"`
	Running   int       `json:"running"` // unfinished processes, from the process table
	Total     int       `json:"total"`
	Healthy   bool      `json:"healthy"`
	// Instance is a random value that an agent picks when it starts. It tells
	// an agent that registers again from another agent with the same name.
	Instance string `json:"instance,omitempty"`
}

// Registration announces a container. Processes are the ones that the agent
// still holds, so a restarted coordinator can put them back in its table.
type Registration struct {
	Node
	Processes []Process `json:"processes,omitempty"`
}

// Process states. A process goes from pending to running to one of the
// terminal states exited, killed and failed, and a terminal state is final.
// Lost means that its node is silent: the process may still run. It goes back
// to running when the node returns, and to failed when the node stays away.
const (
	StatePending = "pending"
	StateRunning = "running"
	StateLost    = "lost"
	StateExited  = "exited"
	StateKilled  = "killed"
	StateFailed  = "failed"
)

// Process is one distributed process. PID is the cluster-wide identifier that
// the coordinator (the home node, in Sprite terms) allocates. GuestPID is the
// PID inside the node's sandbox and is only valid while the process runs.
type Process struct {
	PID       int32      `json:"pid"`
	Node      string     `json:"node"`
	NodeID    string     `json:"node_id"`
	Container string     `json:"container"`
	GuestPID  int32      `json:"guest_pid,omitempty"`
	Argv      []string   `json:"argv"`
	Env       []string   `json:"env,omitempty"`
	Dir       string     `json:"dir,omitempty"`
	User      string     `json:"user,omitempty"`
	Comm      string     `json:"comm,omitempty"`
	State     string     `json:"state"`
	ExitCode  int        `json:"exit_code"`
	Signal    int32      `json:"signal,omitempty"`
	Error     string     `json:"error,omitempty"`
	StartedAt time.Time  `json:"started_at"`
	EndedAt   *time.Time `json:"ended_at,omitempty"`
	LogBytes  int64      `json:"log_bytes"`
}

// Done reports whether the process has a terminal state.
func (p Process) Done() bool {
	return p.State == StateExited || p.State == StateKilled || p.State == StateFailed
}

// StartRequest asks the coordinator to place a new process.
type StartRequest struct {
	Argv []string `json:"argv"`
	Env  []string `json:"env,omitempty"`
	Dir  string   `json:"dir,omitempty"`
	User string   `json:"user,omitempty"`
	Node string   `json:"node,omitempty"` // node name or ID; empty means "pick one"
	// Container restricts placement to containers with this name. Empty means
	// any container.
	Container string `json:"container,omitempty"`
	// Stdin is written to the process stdin, then the stream is closed. It is
	// bounded by the client; use a shared file for larger input.
	Stdin []byte `json:"stdin,omitempty"`
}

// Job kinds. A node receives jobs from the coordinator's long poll.
const (
	JobExec   = "exec"
	JobSignal = "signal"
)

// Job is one unit of work for a node agent.
type Job struct {
	ID       int64    `json:"id"`
	Kind     string   `json:"kind"`
	PID      int32    `json:"pid"`
	GuestPID int32    `json:"guest_pid,omitempty"`
	Argv     []string `json:"argv,omitempty"`
	Env      []string `json:"env,omitempty"`
	Dir      string   `json:"dir,omitempty"`
	User     string   `json:"user,omitempty"`
	Stdin    []byte   `json:"stdin,omitempty"`
	Signal   string   `json:"signal,omitempty"`
}

// LogStream names the guest stream that produced a log record.
const (
	StreamStdout = "stdout"
	StreamStderr = "stderr"
	StreamSystem = "system"
)

// LogRecord is one chunk of process output. Data is base64 in JSON.
type LogRecord struct {
	Stream string `json:"stream"`
	Data   []byte `json:"data"`
}

// LogPage answers a log read. From is the index of the first record in Records,
// Next is the index to pass on the next call.
type LogPage struct {
	Records  []LogRecord `json:"records"`
	From     int         `json:"from"`
	Next     int         `json:"next"`
	State    string      `json:"state"`
	ExitCode int         `json:"exit_code"`
	Signal   int32       `json:"signal,omitempty"`
	Error    string      `json:"error,omitempty"`
	Done     bool        `json:"done"`
	// Epoch identifies the run of the coordinator that numbered the records. A
	// reader that sees it change must start again from index 0.
	Epoch string `json:"epoch"`
}

// StartedReport tells the coordinator the guest PID of a started process.
type StartedReport struct {
	GuestPID int32 `json:"guest_pid"`
}

// ExitReport tells the coordinator how a process ended.
type ExitReport struct {
	GuestPID int32  `json:"guest_pid,omitempty"`
	ExitCode int    `json:"exit_code"`
	Signal   int32  `json:"signal,omitempty"`
	Error    string `json:"error,omitempty"`
}

// SignalRequest asks the coordinator to deliver a POSIX signal.
type SignalRequest struct {
	Signal string `json:"signal"`
}

// Heartbeat tells the coordinator which processes a node holds: every one whose
// exit report the coordinator has not accepted.
type Heartbeat struct {
	Total     int           `json:"total"`
	Processes []HeldProcess `json:"processes,omitempty"`
}

// HeldProcess is one process in a heartbeat. GuestPID is zero before the start.
type HeldProcess struct {
	PID      int32 `json:"pid"`
	GuestPID int32 `json:"guest_pid,omitempty"`
}

// HeartbeatReply lists the processes that the node must kill, because the
// coordinator gave them up while the node was silent.
type HeartbeatReply struct {
	Kill []int32 `json:"kill,omitempty"`
}

// LeaveRequest is the last message of an agent that stops.
type LeaveRequest struct {
	Reason string `json:"reason,omitempty"`
}

// ClusterInfo is the read-only description of the cluster that the CLI prints.
type ClusterInfo struct {
	Coordinator string    `json:"coordinator"`
	APIVersion  int       `json:"api_version"`
	StartedAt   time.Time `json:"started_at"`
	Nodes       []Node    `json:"nodes"`
	Shares      []Share   `json:"shares"`
}

// Health is the unauthenticated liveness answer.
type Health struct {
	OK         bool   `json:"ok"`
	APIVersion int    `json:"api_version"`
	Role       string `json:"role"`
	Version    string `json:"version"`
}

// Error is the JSON body of a failed request.
type Error struct {
	Error string `json:"error"`
}
