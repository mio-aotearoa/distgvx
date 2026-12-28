package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
	"z.gfire.dev/gvx/pkg/gvx"
	"z.gfire.dev/gvx/pkg/gvx/control"
)

// ExecSpec is one process to start on this node.
type ExecSpec struct {
	Argv []string
	Env  []string
	Dir  string
	User string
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

// gvxRuntime owns one long-lived sandbox and starts each distributed process as
// an exec session inside it.
type gvxRuntime struct {
	cfg      SandboxConfig
	sb       *gvx.Sandbox
	client   *control.Client
	cancel   context.CancelFunc
	sandbox  string
	backend  string
	closeOne sync.Once
}

// NewGvxRuntime prepares and starts the sandbox. It opens every host resource
// that the sandbox needs before gvx.New applies the host lockdown.
func NewGvxRuntime(ctx context.Context, cfg SandboxConfig) (Runtime, error) {
	if cfg.Image == "" {
		cfg.Image = "alpine:3.20"
	}
	if cfg.Backend == "" {
		cfg.Backend = "auto"
	}
	if len(cfg.HelperArgv) == 0 {
		cfg.HelperArgv = DefaultHelperArgv
	}
	for _, sh := range cfg.Shares {
		if _, err := os.Stat(sh.Path); err != nil {
			return nil, fmt.Errorf("share %s: %w", sh.Path, err)
		}
	}
	if err := os.MkdirAll(filepath.Join(cfg.StateDir, "layers"), 0o755); err != nil {
		return nil, err
	}

	// The control endpoint, its token and the layer cache must exist before the
	// lockdown, because the lockdown is irreversible and process-wide.
	endpoint, err := control.Listen("tcp://127.0.0.1:0", control.ListenOptions{
		TokenFile: filepath.Join(cfg.StateDir, "control.token"),
	})
	if err != nil {
		return nil, fmt.Errorf("control listener: %w", err)
	}
	rawToken, err := os.ReadFile(endpoint.TokenPath)
	if err != nil {
		return nil, fmt.Errorf("read control token: %w", err)
	}
	token := strings.TrimSpace(string(rawToken))

	mounts := make([]gvx.Mount, 0, len(cfg.Shares))
	for _, sh := range cfg.Shares {
		m := gvx.Mount{
			Kind:      gvx.MountBind,
			HostPath:  sh.Path,
			GuestPath: sh.Path,
			ReadOnly:  sh.Mode == "ro",
		}
		if !m.ReadOnly {
			m.MetaDir = cfg.MetaDir
		}
		mounts = append(mounts, m)
	}

	sb, err := gvx.New(ctx, gvx.Config{
		Platform:        gvx.PlatformType(cfg.Backend),
		NetworkMode:     gvx.NetModeNAT,
		OCIImage:        cfg.Image,
		OCICacheDir:     filepath.Join(cfg.StateDir, "layers"),
		Name:            cfg.Name,
		Hostname:        cfg.Name,
		Mounts:          mounts,
		Argv:            cfg.HelperArgv,
		WorkDir:         cfg.WorkDir,
		ControlListener: endpoint.Listener,
		ControlToken:    token,
		Stdin:           nil,
		Stdout:          io.Discard,
		Stderr:          io.Discard,
	})
	if err != nil {
		return nil, fmt.Errorf("start sandbox: %w", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	r := &gvxRuntime{cfg: cfg, sb: sb, cancel: cancel, backend: cfg.Backend}

	go func() {
		if err := sb.ServeControl(runCtx); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "distgvx node: control server: %v\n", err)
		}
	}()
	go func() {
		code, err := sb.Run(runCtx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "distgvx node: sandbox stopped: %v\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "distgvx node: sandbox exited with %d\n", code)
		}
	}()

	dialCtx, dialCancel := context.WithTimeout(ctx, 30*time.Second)
	defer dialCancel()
	var client *control.Client
	for {
		client, err = control.Dial(dialCtx, control.DialOptions{
			Endpoint: endpoint.Network + "://" + endpoint.Address,
			Token:    token,
		})
		if err == nil {
			break
		}
		select {
		case <-dialCtx.Done():
			cancel()
			_ = sb.Close()
			return nil, fmt.Errorf("connect sandbox control: %w", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	r.client = client
	if id := client.SandboxID(); id != "" {
		r.sandbox = id
	}
	return r, nil
}

func (r *gvxRuntime) Start(ctx context.Context, spec ExecSpec, sink Sink) (int32, error) {
	req := control.ExecStartRequest{
		Argv:    spec.Argv,
		Env:     spec.Env,
		WorkDir: spec.Dir,
		User:    spec.User,
	}
	stream, err := r.client.OpenStream(ctx, control.MethodExecStart, req)
	if err != nil {
		return 0, err
	}
	var started control.ExecStartResponse
	if err := stream.WaitResponse(ctx, &started); err != nil {
		stream.Close()
		return 0, err
	}
	go r.pump(stream, sink)
	return started.PID, nil
}

// pump copies guest stdout and stderr and reports the exit event.
func (r *gvxRuntime) pump(stream *control.Stream, sink Sink) {
	defer stream.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	for _, ch := range []struct {
		name string
		id   control.Channel
	}{{api.StreamStdout, control.ChannelStdout}, {api.StreamStderr, control.ChannelStderr}} {
		wg.Add(1)
		go func(name string, id control.Channel) {
			defer wg.Done()
			buf := make([]byte, 32<<10)
			rd := stream.ChannelReader(ctx, id)
			for {
				n, err := rd.Read(buf)
				if n > 0 {
					sink.Log(name, append([]byte(nil), buf[:n]...))
				}
				if err != nil {
					return
				}
			}
		}(ch.name, ch.id)
	}

	for {
		ev, err := stream.RecvEvent(ctx)
		if err != nil {
			cancel()
			wg.Wait()
			sink.Exit(1, 0, "sandbox control stream closed before exit")
			return
		}
		if ev.Type != "exec.exit" {
			continue
		}
		var ex control.ExecExitEvent
		if err := json.Unmarshal(ev.Data, &ex); err != nil {
			cancel()
			wg.Wait()
			sink.Exit(1, 0, "bad exit event: "+err.Error())
			return
		}
		cancel()
		wg.Wait()
		sink.Exit(ex.ExitCode, ex.Signal, "")
		return
	}
}

func (r *gvxRuntime) Signal(guestPID int32, signal string) error {
	if guestPID <= 0 {
		return fmt.Errorf("no guest pid")
	}
	if signal == "" {
		signal = "SIGTERM"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.client.Call(ctx, control.MethodProcSignal, control.ProcSignalRequest{
		Signal: signal,
		PID:    guestPID,
	}, nil)
}

func (r *gvxRuntime) Info() (string, string) { return r.sandbox, r.backend }

func (r *gvxRuntime) Close() error {
	var err error
	r.closeOne.Do(func() {
		if r.client != nil {
			_ = r.client.Close()
		}
		r.cancel()
		err = r.sb.Close()
	})
	return err
}

// hostRuntime runs processes directly on the host. It exists for development
// and for hosts where no sandbox backend works. It gives no isolation at all.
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
	outpipe, err := cmd.StdoutPipe()
	if err != nil {
		return 0, err
	}
	errpipe, err := cmd.StderrPipe()
	if err != nil {
		return 0, err
	}
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	pid := int32(cmd.Process.Pid)
	r.mu.Lock()
	r.cmds[pid] = cmd
	r.mu.Unlock()

	var wg sync.WaitGroup
	for _, s := range []struct {
		name string
		rd   io.ReadCloser
	}{{api.StreamStdout, outpipe}, {api.StreamStderr, errpipe}} {
		wg.Add(1)
		go func(name string, rd io.ReadCloser) {
			defer wg.Done()
			buf := make([]byte, 32<<10)
			for {
				n, err := rd.Read(buf)
				if n > 0 {
					sink.Log(name, append([]byte(nil), buf[:n]...))
				}
				if err != nil {
					return
				}
			}
		}(s.name, s.rd)
	}
	go func() {
		err := cmd.Wait()
		wg.Wait()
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
	return syscall.Kill(int(guestPID), sig)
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
	var n int
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
		return 0, err
	}
	if n <= 0 || n > 64 {
		return 0, fmt.Errorf("signal number out of range")
	}
	return syscall.Signal(n), nil
}
