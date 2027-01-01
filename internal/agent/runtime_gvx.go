// gvx supports guests on Linux (amd64, arm64) and on Apple Silicon macOS
// (arm64, with hvf). Other hosts get the stub in runtime_nogvx.go and can still
// use -runtime=host.
//go:build (linux && (amd64 || arm64)) || (darwin && arm64)

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
	"z.gfire.dev/gvx/pkg/gvx"
	"z.gfire.dev/gvx/pkg/gvx/control"
)

// gvxRuntime owns one long-lived sandbox and starts each distributed process as
// an exec session inside it.
type gvxRuntime struct {
	cfg      SandboxConfig
	sb       *gvx.Sandbox
	client   *control.Client
	cancel   context.CancelFunc
	sandbox  string
	backend  string
	stopped  chan struct{} // closed when sb.Run returns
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

	metaDirs := shareMetaDirs(cfg.MetaDir, cfg.Shares)
	mounts := make([]gvx.Mount, 0, len(cfg.Shares))
	for _, sh := range cfg.Shares {
		m := gvx.Mount{
			Kind:      gvx.MountBind,
			HostPath:  sh.Path,
			GuestPath: sh.Path,
			ReadOnly:  sh.Mode == "ro",
		}
		if !m.ReadOnly && cfg.MetaDir != "" {
			m.MetaDir = metaDirs[sh.Path]
			if err := os.MkdirAll(m.MetaDir, 0o755); err != nil {
				return nil, fmt.Errorf("metadata directory of share %s: %w", sh.Path, err)
			}
		}
		mounts = append(mounts, m)
	}

	gc := gvx.Config{
		NetworkMode: gvx.NetModeNAT,
		OCIImage:    cfg.Image,
		OCICacheDir: filepath.Join(cfg.StateDir, "layers"),
		Name:        cfg.Name,
		Hostname:    cfg.Name,
		Mounts:      mounts,
		Argv:        cfg.HelperArgv,
		WorkDir:     cfg.WorkDir,
		Stdin:       nil,
		Stdout:      io.Discard,
		Stderr:      io.Discard,
	}

	// The control endpoint, its token and the layer cache must exist before the
	// lockdown, because the lockdown is irreversible and process-wide. gvx
	// closes the listener when New fails, so each attempt opens a new one.
	startOnce := func() (*control.Endpoint, string, *gvx.Sandbox, string, error) {
		endpoint, err := control.Listen("tcp://127.0.0.1:0", control.ListenOptions{
			TokenFile: filepath.Join(cfg.StateDir, "control.token"),
		})
		if err != nil {
			return nil, "", nil, "", fmt.Errorf("control listener: %w", err)
		}
		rawToken, err := os.ReadFile(endpoint.TokenPath)
		if err != nil {
			_ = endpoint.Listener.Close()
			return nil, "", nil, "", fmt.Errorf("read control token: %w", err)
		}
		token := strings.TrimSpace(string(rawToken))
		gc.ControlListener = endpoint.Listener
		gc.ControlToken = token
		sb, backend, err := startSandbox(ctx, cfg, gc)
		return endpoint, token, sb, backend, err
	}

	endpoint, token, sb, backend, err := startOnce()
	if err != nil && runtime.GOOS == "darwin" && strings.Contains(err.Error(), "credential helper") {
		// A macOS Docker setup can name a credential helper that fails, for
		// example when the Docker app is not running. Anonymous pulls do not
		// need the helper, so retry with an empty Docker config directory.
		dir := filepath.Join(cfg.StateDir, "docker-config")
		if mkErr := os.MkdirAll(dir, 0o700); mkErr == nil {
			fmt.Fprintf(os.Stderr, "distgvx node: docker credential helper failed (%v); retrying without credentials\n", err)
			_ = os.Setenv("DOCKER_CONFIG", dir)
			endpoint, token, sb, backend, err = startOnce()
		}
	}
	if err != nil {
		return nil, fmt.Errorf("start sandbox: %w", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	r := &gvxRuntime{cfg: cfg, sb: sb, cancel: cancel, backend: backend, stopped: make(chan struct{})}

	go func() {
		if err := sb.ServeControl(runCtx); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "distgvx node: control server: %v\n", err)
		}
	}()
	go func() {
		defer close(r.stopped)
		code, err := sb.Run(runCtx)
		if runCtx.Err() != nil {
			return // Close stopped it
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "distgvx node: sandbox stopped: %v\n", err)
		} else if code >= 128 {
			// The guest init died from a signal. This is the usual sign of a
			// backend that cannot run the image on this host; name a fix.
			fmt.Fprintf(os.Stderr, "distgvx node: sandbox exited with %d (guest killed by signal %d; use -backend=kvm or another image if this repeats)\n", code, code-128)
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
		case <-r.stopped:
			cancel()
			_ = sb.Close()
			return nil, errors.New("the sandbox stopped at startup")
		case <-time.After(100 * time.Millisecond):
		}
	}
	r.client = client
	if id := client.SandboxID(); id != "" {
		r.sandbox = id
	}
	return r, nil
}

// startSandbox opens the sandbox with the first backend that works. gvx opens
// the backend before it applies the host lockdown, so a backend that is not
// available can be replaced without harm. Every other error is final.
func startSandbox(ctx context.Context, cfg SandboxConfig, gc gvx.Config) (*gvx.Sandbox, string, error) {
	order := backendOrder(cfg.Backend)
	var lastErr error
	for i, backend := range order {
		gc.Platform = gvx.PlatformType(backend)
		sb, err := gvx.New(ctx, gc)
		if err == nil {
			if i > 0 {
				fmt.Fprintf(os.Stderr, "distgvx node: backend %s unavailable (%v); using %s\n", order[0], lastErr, backend)
			}
			return sb, backend, nil
		}
		if !errors.Is(err, gvx.ErrPlatformUnavailable) || i == len(order)-1 {
			return nil, "", err
		}
		lastErr = err
	}
	return nil, "", lastErr
}

// execStartRequest adds the fields of the distgvx gvx patches to the gvx
// request. The embedded struct keeps the other fields in the same JSON. An
// unpatched gvx ignores the unknown fields, so distgvx also builds against
// upstream gvx; the PID projection and the output order then need the patch.
type execStartRequest struct {
	control.ExecStartRequest
	ProjectedPID int32 `json:"projected_pid,omitempty"`
	// SequencedOutput asks for a sequence number on every write, so the agent
	// can put stdout and stderr in one order (gvx patch 0002).
	SequencedOutput bool `json:"sequenced_output,omitempty"`
}

func (r *gvxRuntime) Start(ctx context.Context, spec ExecSpec, sink Sink) (int32, error) {
	req := execStartRequest{
		ExecStartRequest: control.ExecStartRequest{
			Argv:    spec.Argv,
			Env:     spec.Env,
			WorkDir: spec.Dir,
			User:    spec.User,
			Stdin:   len(spec.Stdin) > 0,
		},
		ProjectedPID:    spec.ProjectedPID,
		SequencedOutput: true,
	}
	stream, pid, err := r.openExec(ctx, req)
	if err != nil && req.ProjectedPID != 0 && strings.Contains(err.Error(), "projected pid") {
		// A fork in the guest already has this number. The process did not
		// start, and it is better to run it with a local PID than not at all.
		fmt.Fprintf(os.Stderr, "distgvx node: %v; using a local pid\n", err)
		req.ProjectedPID = 0
		stream, pid, err = r.openExec(ctx, req)
	}
	if err != nil {
		return 0, err
	}
	go r.pump(stream, sink)
	if len(spec.Stdin) > 0 {
		go feedStdin(stream, spec.Stdin)
	}
	return pid, nil
}

// openExec sends one exec request and waits until the process started.
func (r *gvxRuntime) openExec(ctx context.Context, req execStartRequest) (*control.Stream, int32, error) {
	stream, err := r.client.OpenStream(ctx, control.MethodExecStart, req)
	if err != nil {
		return nil, 0, err
	}
	var started control.ExecStartResponse
	if err := stream.WaitResponse(ctx, &started); err != nil {
		stream.Close()
		return nil, 0, err
	}
	return stream, started.PID, nil
}

// feedStdin writes the captured input and then closes the channel, so the
// guest reads EOF when the input ends.
func feedStdin(stream *control.Stream, data []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := stream.WriteData(ctx, control.ChannelStdin, data, false); err != nil {
		fmt.Fprintf(os.Stderr, "distgvx node: write stdin: %v\n", err)
		return
	}
	if err := stream.CloseChannel(control.ChannelStdin); err != nil {
		fmt.Fprintf(os.Stderr, "distgvx node: close stdin: %v\n", err)
	}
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
			out := newOutputStream(stream.ChannelReader(ctx, id))
			for {
				seq, data, err := out.next()
				if err != nil && len(data) == 0 {
					return
				}
				logRecord(sink, name, seq, data)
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

func (r *gvxRuntime) Done() <-chan struct{} { return r.stopped }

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
