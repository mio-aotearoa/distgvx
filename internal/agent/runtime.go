package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// ExecSpec is one process to start on this node.
type ExecSpec struct {
	Argv []string
	Env  []string
	Dir  string
	User string
	// Stdin is written to the process stdin before it can read, then the
	// stream gets EOF. Nil means an empty stdin.
	Stdin []byte
	// ProjectedPID is the cluster PID to show inside the sandbox. Zero means
	// that the runtime keeps its own numbering. The host runtime ignores it.
	ProjectedPID int32
}

// Sink receives output and the terminal status of one process.
type Sink interface {
	Log(stream string, data []byte)
	Exit(code int, signal int32, errText string)
}

// Runtime runs processes on a node. There are two: a gVisor sandbox (the
// default, isolated) and the plain host (development only, no isolation).
type Runtime interface {
	Start(ctx context.Context, spec ExecSpec, sink Sink) (guestPID int32, err error)
	Signal(guestPID int32, signal string) error
	Info() (sandboxID string, backend string)
	// Done is closed when the runtime can run no more processes, because its
	// sandbox stopped. A nil channel means that this cannot happen.
	Done() <-chan struct{}
	Close() error
}

// DefaultHelperArgv keeps the sandbox PID 1 alive so that exec sessions can be
// started and stopped for the life of the node agent.
var DefaultHelperArgv = []string{"/bin/sh", "-c", "while :; do sleep 3600; done"}

// SandboxConfig describes the sandbox of one node.
type SandboxConfig struct {
	Name       string
	Image      string
	Backend    string // auto, kvm, systrap, hvf, whpx
	Shares     []api.Share
	WorkDir    string
	StateDir   string
	MetaDir    string
	HelperArgv []string
}

// hostRuntime runs processes directly on the host. It exists for development,
// for hosts where no sandbox backend works, and for architectures that gvx
// does not support yet, such as riscv64. It gives no isolation at all.
type hostRuntime struct {
	mu   sync.Mutex
	cmds map[int32]*exec.Cmd
}

// NewHostRuntime returns the unsafe host runtime.
func NewHostRuntime() Runtime {
	return &hostRuntime{cmds: make(map[int32]*exec.Cmd)}
}

func (r *hostRuntime) Start(ctx context.Context, spec ExecSpec, sink Sink) (int32, error) {
	if len(spec.Argv) == 0 {
		return 0, fmt.Errorf("empty argv")
	}
	cmd := exec.Command(spec.Argv[0], spec.Argv[1:]...)
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	if len(spec.Stdin) > 0 {
		cmd.Stdin = bytes.NewReader(spec.Stdin)
	}
	// With writers, Wait returns only after it copied all output. WaitDelay
	// bounds that when a background child keeps the pipes open.
	cmd.Stdout = sinkWriter{sink, api.StreamStdout}
	cmd.Stderr = sinkWriter{sink, api.StreamStderr}
	cmd.WaitDelay = hostWaitDelay
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	pid := int32(cmd.Process.Pid)
	r.mu.Lock()
	r.cmds[pid] = cmd
	r.mu.Unlock()

	go func() {
		err := cmd.Wait()
		if errors.Is(err, exec.ErrWaitDelay) {
			err = nil // the process itself exited with 0
		}
		r.mu.Lock()
		delete(r.cmds, pid)
		r.mu.Unlock()
		code := 0
		var sig int32
		if err != nil {
			code = 1
			var ee *exec.ExitError
			if errors.As(err, &ee) {
				if ws, ok := ee.Sys().(syscall.WaitStatus); ok {
					if ws.Signaled() {
						sig = int32(ws.Signal())
						code = 128 + int(sig)
					} else {
						code = ws.ExitStatus()
					}
				}
			}
			sink.Exit(code, sig, "")
			return
		}
		sink.Exit(code, 0, "")
	}()
	return pid, nil
}

func (r *hostRuntime) Signal(guestPID int32, signal string) error {
	sig, ok := signalByName(signal)
	if !ok {
		return fmt.Errorf("unknown signal %q", signal)
	}
	// Only signal our own children: PID 0 or a negative one is a process group,
	// and a PID that is not in the map can belong to anything.
	r.mu.Lock()
	cmd, ok := r.cmds[guestPID]
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("no process %d", guestPID)
	}
	return cmd.Process.Signal(sig)
}

func (r *hostRuntime) Done() <-chan struct{} { return nil }

// hostWaitDelay is how long output is still read after a process ended.
const hostWaitDelay = 2 * time.Second

// sinkWriter sends one output stream of a process to its sink.
type sinkWriter struct {
	sink   Sink
	stream string
}

func (w sinkWriter) Write(p []byte) (int, error) {
	w.sink.Log(w.stream, bytes.Clone(p))
	return len(p), nil
}

func (r *hostRuntime) Info() (string, string) { return "", "host" }

func (r *hostRuntime) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for pid, cmd := range r.cmds {
		_ = cmd.Process.Kill()
		delete(r.cmds, pid)
	}
	return nil
}

func signalByName(name string) (syscall.Signal, bool) {
	n := strings.ToUpper(strings.TrimSpace(name))
	n = strings.TrimPrefix(n, "SIG")
	if num, err := parseSignalNum(n); err == nil {
		return num, true
	}
	switch n {
	case "TERM":
		return syscall.SIGTERM, true
	case "KILL":
		return syscall.SIGKILL, true
	case "INT":
		return syscall.SIGINT, true
	case "HUP":
		return syscall.SIGHUP, true
	case "QUIT":
		return syscall.SIGQUIT, true
	case "USR1":
		return syscall.SIGUSR1, true
	case "USR2":
		return syscall.SIGUSR2, true
	case "STOP":
		return syscall.SIGSTOP, true
	case "CONT":
		return syscall.SIGCONT, true
	case "PIPE":
		return syscall.SIGPIPE, true
	}
	return 0, false
}

func parseSignalNum(s string) (syscall.Signal, error) {
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, err
	}
	if n <= 0 || n > 64 {
		return 0, fmt.Errorf("signal number out of range")
	}
	return syscall.Signal(n), nil
}
