package agent

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// Config describes one node agent. One agent is one container: one gvx
// sandbox with its own image, rootfs, PID namespace and network namespace.
// Several agents, with different Container names, may share one machine.
type Config struct {
	Coordinator string
	Token       string
	Name        string
	Container   string
	Runtime     string // "gvx" or "host"
	MaxProcs    int
	TLS         *tls.Config // for an https coordinator; nil uses the system roots
	Sandbox     SandboxConfig
}

// Agent registers with the coordinator and runs the jobs it receives.
type Agent struct {
	cfg      Config
	rt       Runtime
	http     *http.Client
	nodeID   string
	instance string
	sem      chan struct{}
	total    atomic.Int64

	mu    sync.Mutex
	procs map[int32]*agentProc // by cluster PID
}

// agentProc is one process that the coordinator gave to this agent. The agent
// holds it until the coordinator accepted its exit report.
type agentProc struct {
	info     api.Process // what a restarted coordinator needs; GuestPID is zero before the start
	starting bool        // it has a slot, so it can no longer be canceled
	ended    bool
	signals  []string            // signals that arrived while it was starting
	cancel   chan syscall.Signal // a fatal signal before it got a slot
}

// Run starts the node agent and blocks until ctx is canceled.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Name == "" {
		host, _ := os.Hostname()
		cfg.Name = host
	}
	if cfg.MaxProcs <= 0 {
		cfg.MaxProcs = 64
	}
	if cfg.Container == "" {
		cfg.Container = api.DefaultContainer
	}
	if cfg.Runtime == "" {
		cfg.Runtime = "gvx"
	}
	coordinator, err := url.Parse(cfg.Coordinator)
	if err != nil {
		return fmt.Errorf("coordinator url: %w", err)
	}

	// Resolve the coordinator before the sandbox lockdown. After lockdown the
	// agent cannot read the resolver configuration, so every request reuses the
	// resolved addresses.
	addrs, err := resolveAddrs(ctx, coordinator)
	if err != nil {
		return fmt.Errorf("resolve coordinator: %w", err)
	}
	client := newHTTPClient(addrs, coordinator, cfg.TLS)

	a := &Agent{
		cfg:      cfg,
		http:     client,
		instance: rand.Text(),
		sem:      make(chan struct{}, cfg.MaxProcs),
		procs:    make(map[int32]*agentProc),
	}
	switch cfg.Runtime {
	case "host":
		a.rt = NewHostRuntime()
	case "gvx":
		// The sandbox name must be unique on the machine, because two
		// containers of one node share it.
		a.cfg.Sandbox.Name = sandboxName(cfg.Name + "-" + cfg.Container)
		rt, err := NewGvxRuntime(ctx, a.cfg.Sandbox)
		if err != nil {
			return err
		}
		a.rt = rt
	default:
		return fmt.Errorf("unknown runtime %q (want gvx or host)", cfg.Runtime)
	}
	defer a.rt.Close()

	if a.nodeID, err = a.register(ctx); err != nil {
		return err
	}
	sandboxID, backend := a.rt.Info()
	fmt.Printf("distgvx node %s ready: container=%s backend=%s sandbox=%s coordinator=%s\n",
		a.nodeID, cfg.Container, backend, sandboxID, cfg.Coordinator)

	// Without its sandbox the agent can run nothing. Stop then, so that the
	// service manager starts a new one, instead of taking jobs that all fail.
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		select {
		case <-a.rt.Done():
			cancel(errSandboxStopped)
		case <-runCtx.Done():
		}
	}()
	go a.heartbeat(runCtx, cancel)
	err = a.poll(runCtx)
	if ctx.Err() == nil && runCtx.Err() != nil {
		err = context.Cause(runCtx)
	}
	if !errors.Is(err, errReplaced) {
		a.leave(err)
	}
	return err
}

var (
	errSandboxStopped = errors.New("the sandbox stopped")
	errReplaced       = errors.New("another agent took over this node and container name")
)

// leave tells the coordinator that this agent stops, so its processes fail at
// once. Without it the coordinator waits for the node to come back.
func (a *Agent) leave(cause error) {
	var req api.LeaveRequest
	if !errors.Is(cause, context.Canceled) {
		req.Reason = cause.Error()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := a.do(ctx, http.MethodPost, "/v1/nodes/leave?"+a.identity(), req, nil); err != nil {
		fmt.Fprintf(os.Stderr, "distgvx node: leave: %v\n", err)
	}
}

// identity is the query that names this agent.
func (a *Agent) identity() string {
	return url.Values{"node": {a.nodeID}, "instance": {a.instance}}.Encode()
}

// sandboxName turns name into a valid gvx container name and hostname: letters,
// digits, dots and hyphens, at most 64 characters, starting with a letter or a
// digit.
func sandboxName(name string) string {
	name = strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-':
			return r
		}
		return '-'
	}, name)
	name = strings.TrimLeft(name, ".-")
	if len(name) > 64 {
		name = name[:64]
	}
	return strings.TrimRight(name, ".-")
}

// register announces the container and returns its node ID, which depends only on
// the name and the container and so stays the same when the agent registers again.
func (a *Agent) register(ctx context.Context) (string, error) {
	info := api.Registration{Node: api.Node{
		Name:      a.cfg.Name,
		Container: a.cfg.Container,
		Instance:  a.instance,
		MaxProcs:  a.cfg.MaxProcs,
		Image:     a.cfg.Sandbox.Image,
		Shares:    a.cfg.Sandbox.Shares,
	}}
	sandboxID, backend := a.rt.Info()
	info.SandboxID = sandboxID
	info.Backend = backend
	var lastErr error
	for attempt := 0; attempt < 60; attempt++ {
		info.Processes = a.held()
		var out api.Node
		err := a.do(ctx, http.MethodPost, "/v1/nodes", info, &out)
		if err == nil {
			return out.ID, nil
		}
		if isStatus(err, http.StatusBadRequest) || isStatus(err, http.StatusUnauthorized) {
			return "", fmt.Errorf("register with coordinator: %w", err)
		}
		if ctx.Err() == nil && (lastErr == nil || lastErr.Error() != err.Error()) {
			fmt.Fprintf(os.Stderr, "distgvx node: register: %v; trying again\n", err)
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return "", fmt.Errorf("register with coordinator: %w", lastErr)
}

// held returns the processes that the coordinator must know about.
func (a *Agent) held() []api.Process {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]api.Process, 0, len(a.procs))
	for _, p := range a.procs {
		out = append(out, p.info)
	}
	return out
}

// heartbeatEvery is a variable for the tests.
var heartbeatEvery = 5 * time.Second

func (a *Agent) heartbeat(ctx context.Context, stop context.CancelCauseFunc) {
	tick := time.NewTicker(heartbeatEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		hb := api.Heartbeat{Total: int(a.total.Load())}
		for _, p := range a.held() {
			hb.Processes = append(hb.Processes, api.HeldProcess{PID: p.PID, GuestPID: p.GuestPID})
		}
		var reply api.HeartbeatReply
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := a.do(callCtx, http.MethodPost, "/v1/nodes/heartbeat?"+a.identity(), hb, &reply)
		cancel()
		switch {
		case isStatus(err, http.StatusConflict):
			stop(errReplaced)
			return
		case err != nil && ctx.Err() == nil:
			fmt.Fprintf(os.Stderr, "distgvx node: heartbeat: %v\n", err)
		}
		for _, pid := range reply.Kill {
			// An error only means that it just ended.
			if a.signal(pid, "SIGKILL") == nil {
				fmt.Fprintf(os.Stderr, "distgvx node: killed pid %d, which the coordinator gave up\n", pid)
			}
		}
	}
}

func (a *Agent) poll(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		waitCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
		var job api.Job
		err := a.do(waitCtx, http.MethodGet, "/v1/jobs?wait=25s&"+a.identity(), nil, &job)
		cancel()
		if err != nil {
			if errors.Is(err, errNoContent) {
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if isStatus(err, http.StatusConflict) {
				return errReplaced
			}
			fmt.Fprintf(os.Stderr, "distgvx node: poll: %v\n", err)
			if isStatus(err, http.StatusNotFound) {
				// The coordinator restarted. Registering gives it the live
				// processes back. A failure is not final: to stop here would
				// kill them.
				if _, err := a.register(ctx); err == nil {
					fmt.Fprintf(os.Stderr, "distgvx node: registered again as %s\n", a.nodeID)
					continue
				} else if ctx.Err() == nil {
					fmt.Fprintf(os.Stderr, "distgvx node: %v\n", err)
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
			continue
		}
		if job.Kind == api.JobSignal {
			if err := a.signal(job.PID, job.Signal); err != nil {
				fmt.Fprintf(os.Stderr, "distgvx node: signal pid %d: %v\n", job.PID, err)
			}
			continue
		}
		if len(job.Argv) == 0 {
			continue
		}
		// Add the process here and not in exec, so a signal job that follows
		// finds it.
		p := &agentProc{
			info: api.Process{
				PID: job.PID, Argv: job.Argv, Env: job.Env, Dir: job.Dir, User: job.User,
				Comm: job.Argv[0], StartedAt: time.Now(),
			},
			cancel: make(chan syscall.Signal, 1),
		}
		a.mu.Lock()
		_, dup := a.procs[job.PID]
		if !dup {
			a.procs[job.PID] = p
		}
		a.mu.Unlock()
		if !dup { // the coordinator repeats a job when it is not sure
			go a.exec(job, p)
		}
	}
}

// signal delivers a signal by cluster PID. The guest PID in the job can be
// missing, because a signal can reach the coordinator before the start report.
// Before the start, a signal that would end the process cancels it, and one
// that arrives during the start is delivered after it.
func (a *Agent) signal(pid int32, name string) error {
	a.mu.Lock()
	p, ok := a.procs[pid]
	if !ok || p.ended {
		a.mu.Unlock()
		return errors.New("the process is not running")
	}
	guestPID := p.info.GuestPID
	if guestPID != 0 {
		a.mu.Unlock()
		return a.rt.Signal(guestPID, name)
	}
	defer a.mu.Unlock()
	if p.starting {
		p.signals = append(p.signals, name)
		return nil
	}
	sig, ok := signalByName(name)
	if !ok {
		return fmt.Errorf("unknown signal %q", name)
	}
	switch sig {
	case syscall.SIGKILL, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGQUIT:
		select {
		case p.cancel <- sig:
		default: // already canceled
		}
	default:
		p.signals = append(p.signals, name)
	}
	return nil
}

// setStarted records the guest PID and delivers the signals that waited for it.
func (a *Agent) setStarted(pid, guestPID int32, p *agentProc) {
	a.mu.Lock()
	p.info.GuestPID = guestPID
	signals := p.signals
	p.signals = nil
	if p.ended {
		signals = nil
	}
	a.mu.Unlock()
	for _, sig := range signals {
		if err := a.rt.Signal(guestPID, sig); err != nil {
			fmt.Fprintf(os.Stderr, "distgvx node: signal pid %d: %v\n", pid, err)
		}
	}
}

// acquire waits for a slot: one per live process, so -max-procs caps what runs
// at once. A process over the limit stays pending, and a fatal signal ends it
// there. That signal is the result; zero means that the process may start.
func (a *Agent) acquire(p *agentProc) syscall.Signal {
	select {
	case a.sem <- struct{}{}:
	case sig := <-p.cancel:
		return sig
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	select {
	case sig := <-p.cancel:
		<-a.sem
		return sig
	default:
		p.starting = true
		return 0
	}
}

func (a *Agent) exec(job api.Job, p *agentProc) {
	if sig := a.acquire(p); sig != 0 {
		a.reportExit(job.PID, api.ExitReport{ExitCode: 128 + int(sig), Signal: int32(sig)})
		return
	}
	a.total.Add(1)
	sink := &logSink{a: a, pid: job.PID, done: make(chan struct{})}
	go sink.loop()

	env := append([]string(nil), job.Env...)
	env = append(env,
		fmt.Sprintf("DISTGVX_PID=%d", job.PID),
		"DISTGVX_NODE="+a.cfg.Name,
		"DISTGVX_CONTAINER="+a.cfg.Container,
		"DISTGVX_COORDINATOR="+a.cfg.Coordinator,
	)
	if !hasEnvKey(env, "PATH") {
		env = append(env, "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
	}
	spec := ExecSpec{
		Argv: job.Argv, Env: env, Dir: job.Dir, User: job.User, Stdin: job.Stdin,
		ProjectedPID: job.PID,
	}
	guestPID, err := a.rt.Start(context.Background(), spec, sink)
	if err != nil {
		sink.Exit(127, 0, err.Error())
		return
	}
	a.setStarted(job.PID, guestPID, p)
	// One try is enough: the next heartbeat carries the guest PID too.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := a.do(ctx, http.MethodPost, a.reportPath(job.PID, "started"),
		api.StartedReport{GuestPID: guestPID}, nil); err != nil {
		fmt.Fprintf(os.Stderr, "distgvx node: report start of pid %d: %v\n", job.PID, err)
	}
}

// release marks a process as ended and gives its slot back. The reports follow
// later, because they can take long.
func (a *Agent) release(pid int32) {
	a.mu.Lock()
	if p, ok := a.procs[pid]; ok {
		p.ended = true
	}
	a.mu.Unlock()
	<-a.sem
}

// reportExit sends the exit report until the coordinator takes it, and then
// forgets the process.
func (a *Agent) reportExit(pid int32, rep api.ExitReport) {
	d := delivery{a: a, pid: pid}
	for !d.try(a.reportPath(pid, "exit"), rep) {
		time.Sleep(retryPause)
	}
	a.mu.Lock()
	delete(a.procs, pid)
	a.mu.Unlock()
}

func (a *Agent) reportPath(pid int32, what string) string {
	return fmt.Sprintf("/v1/processes/%d/%s?node=%s", pid, what, url.QueryEscape(a.nodeID))
}

const (
	retryPause = time.Second
	// unknownWindow is how long the coordinator may not know a process. After
	// its restart that is normal until this agent has registered again.
	unknownWindow = 30 * time.Second
)

// delivery sends the reports of one process.
type delivery struct {
	a       *Agent
	pid     int32
	unknown time.Time // since when the coordinator does not know the process
	failing bool
}

// try sends one report and returns true when it is settled: taken, or refused
// for good. False means that the same report must be sent again.
func (d *delivery) try(path string, body any) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := d.a.do(ctx, http.MethodPost, path, body, nil)
	if err == nil {
		d.unknown, d.failing = time.Time{}, false
		return true
	}
	if !d.failing {
		d.failing = true
		fmt.Fprintf(os.Stderr, "distgvx node: report of pid %d: %v\n", d.pid, err)
	}
	var se *statusError
	switch {
	case !errors.As(err, &se) || se.code >= 500:
		return false
	case se.code == http.StatusNotFound:
		if d.unknown.IsZero() {
			d.unknown = time.Now()
		}
		return time.Since(d.unknown) > unknownWindow
	}
	return true
}

func hasEnvKey(env []string, key string) bool {
	for _, kv := range env {
		if strings.HasPrefix(kv, key+"=") {
			return true
		}
	}
	return false
}

// errNoContent is an empty answer where the caller wants one: no job came.
var errNoContent = errors.New("no content")

// statusError is an error answer of the coordinator.
type statusError struct {
	code int
	msg  string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("%d %s: %s", e.code, http.StatusText(e.code), e.msg)
}

func isStatus(err error, code int) bool {
	var se *statusError
	return errors.As(err, &se) && se.code == code
}

func (a *Agent) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(a.cfg.Coordinator, "/")+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(api.VersionHeader, strconv.Itoa(api.APIVersion))
	if a.cfg.Token != "" {
		req.Header.Set(api.TokenHeader, a.cfg.Token)
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	switch {
	case resp.StatusCode == http.StatusNoContent:
		if out != nil {
			return errNoContent
		}
		return nil
	case resp.StatusCode >= 300:
		var e api.Error
		if json.Unmarshal(raw, &e) == nil && e.Error != "" {
			return &statusError{resp.StatusCode, e.Error}
		}
		return &statusError{resp.StatusCode, strings.TrimSpace(string(raw))}
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// resolveAddrs resolves the coordinator host once and returns ip:port pairs.
func resolveAddrs(ctx context.Context, u *url.URL) ([]string, error) {
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	ips := []string{host}
	if net.ParseIP(host) == nil {
		var err error
		if ips, err = net.DefaultResolver.LookupHost(ctx, host); err != nil {
			return nil, err
		}
	}
	var addrs []string
	for _, ip := range ips {
		addrs = append(addrs, net.JoinHostPort(ip, port))
	}
	return addrs, nil
}

// newHTTPClient returns a client that only dials the addresses resolved before
// the lockdown, in order, until one answers.
func newHTTPClient(addrs []string, u *url.URL, conf *tls.Config) *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var errs []error
			for _, addr := range addrs {
				conn, err := dialer.DialContext(ctx, network, addr)
				if err == nil {
					return conn, nil
				}
				errs = append(errs, err)
			}
			return nil, errors.Join(errs...)
		},
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
		TLSClientConfig:     conf,
	}
	if u.Scheme == "https" && conf == nil {
		// Go reads the system roots at the first handshake. After the sandbox
		// lockdown that can fail, so load them now.
		if roots, err := x509.SystemCertPool(); err == nil {
			tr.TLSClientConfig = &tls.Config{RootCAs: roots}
		}
	}
	return &http.Client{Transport: tr}
}
