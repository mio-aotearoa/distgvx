package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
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
	Sandbox     SandboxConfig
}

// Agent registers with the coordinator and runs the jobs it receives.
type Agent struct {
	cfg     Config
	rt      Runtime
	http    *http.Client
	nodeID  string
	sem     chan struct{}
	running atomic.Int64
	total   atomic.Int64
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
	// resolved address.
	addr, err := resolveAddr(ctx, coordinator)
	if err != nil {
		return fmt.Errorf("resolve coordinator: %w", err)
	}
	client := newHTTPClient(addr, coordinator)

	a := &Agent{cfg: cfg, http: client, sem: make(chan struct{}, cfg.MaxProcs)}
	switch cfg.Runtime {
	case "host":
		a.rt = NewHostRuntime()
	case "gvx":
		// The sandbox name must be unique on the machine, because two
		// containers of one node share it.
		a.cfg.Sandbox.Name = cfg.Name + "-" + cfg.Container
		rt, err := NewGvxRuntime(ctx, cfg.Sandbox)
		if err != nil {
			return err
		}
		a.rt = rt
	default:
		return fmt.Errorf("unknown runtime %q (want gvx or host)", cfg.Runtime)
	}
	defer a.rt.Close()

	if err := a.register(ctx); err != nil {
		return err
	}
	sandboxID, backend := a.rt.Info()
	fmt.Printf("distgvx node %s ready: container=%s backend=%s sandbox=%s coordinator=%s\n",
		a.nodeID, cfg.Container, backend, sandboxID, cfg.Coordinator)

	go a.heartbeat(ctx, backend, sandboxID)
	return a.poll(ctx)
}

func (a *Agent) register(ctx context.Context) error {
	info := api.Node{
		Name:      a.cfg.Name,
		Container: a.cfg.Container,
		Backend:   a.cfg.Runtime,
		Image:     a.cfg.Sandbox.Image,
		Shares:    a.cfg.Sandbox.Shares,
	}
	sandboxID, backend := a.rt.Info()
	info.SandboxID = sandboxID
	info.Backend = backend
	var lastErr error
	for attempt := 0; attempt < 60; attempt++ {
		var out api.Node
		err := a.do(ctx, http.MethodPost, "/v1/nodes", info, &out)
		if err == nil {
			a.nodeID = out.ID
			return nil
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("register with coordinator: %w", lastErr)
}

func (a *Agent) heartbeat(ctx context.Context, backend, sandboxID string) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			hb := api.Heartbeat{Running: int(a.running.Load()), Total: int(a.total.Load())}
			callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := a.do(callCtx, http.MethodPost, "/v1/nodes/heartbeat?node="+url.QueryEscape(a.nodeID), hb, nil)
			cancel()
			if err != nil && !errors.Is(err, errNoContent) && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "distgvx node: heartbeat: %v\n", err)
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
		err := a.do(waitCtx, http.MethodGet, "/v1/jobs?node="+url.QueryEscape(a.nodeID)+"&wait=25s", nil, &job)
		cancel()
		if err != nil {
			if errors.Is(err, errNoContent) {
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			fmt.Fprintf(os.Stderr, "distgvx node: poll: %v\n", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
			continue
		}
		if job.Kind == api.JobSignal {
			if err := a.rt.Signal(job.GuestPID, job.Signal); err != nil {
				fmt.Fprintf(os.Stderr, "distgvx node: signal pid %d: %v\n", job.PID, err)
			}
			continue
		}
		if len(job.Argv) == 0 {
			continue
		}
		go a.exec(job)
	}
}

func (a *Agent) exec(job api.Job) {
	// One slot per live process: blocks the poll loop until a process exits, so
	// -max-procs caps what runs at once. postExit gives the slot back.
	a.sem <- struct{}{}

	a.total.Add(1)
	a.running.Add(1)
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
	spec := ExecSpec{Argv: job.Argv, Env: env, Dir: job.Dir, User: job.User, Stdin: job.Stdin, ProjectedPID: job.PID}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guestPID, err := a.rt.Start(ctx, spec, sink)
	if err != nil {
		sink.Exit(127, 0, err.Error())
		return
	}
	if err := a.do(context.Background(), http.MethodPost,
		fmt.Sprintf("/v1/processes/%d/started", job.PID),
		api.StartedReport{GuestPID: guestPID}, nil); err != nil && !errors.Is(err, errNoContent) {
		fmt.Fprintf(os.Stderr, "distgvx node: report start of pid %d: %v\n", job.PID, err)
	}
}

func (a *Agent) postExit(pid int32, code int, sig int32, errText string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := a.do(ctx, http.MethodPost, fmt.Sprintf("/v1/processes/%d/exit", pid),
		api.ExitReport{ExitCode: code, Signal: sig, Error: errText}, nil)
	if err != nil && !errors.Is(err, errNoContent) {
		fmt.Fprintf(os.Stderr, "distgvx node: report exit of pid %d: %v\n", pid, err)
	}
	a.running.Add(-1)
	<-a.sem
}

// seqSink is a Sink that can use the write order of a sequenced output stream.
type seqSink interface {
	LogSeq(stream string, seq uint32, data []byte)
}

// logRecord passes one output record to a sink. A record with a sequence
// number goes to LogSeq when the sink keeps order; every other sink gets the
// plain stream call.
func logRecord(sink Sink, stream string, seq uint32, data []byte) {
	if seq != 0 {
		if ss, ok := sink.(seqSink); ok {
			ss.LogSeq(stream, seq, data)
			return
		}
	}
	sink.Log(stream, data)
}

const (
	// reorderWait is how long a recorded gap in the output sequence waits for
	// the missing records before the sink sends past it.
	reorderWait = 250 * time.Millisecond
	// maxReorderRecords bounds the records that wait for a missing one.
	maxReorderRecords = 512
)

// logSink batches output and sends it to the coordinator.
//
// stdout and stderr are two streams, so their records can reach the agent out
// of order. When gvx numbers the writes (patch 0002), LogSeq puts the records
// back in write order before they are sent.
type logSink struct {
	a    *Agent
	pid  int32
	mu   sync.Mutex
	buf  []api.LogRecord
	once sync.Once
	done chan struct{}

	// seq is true once a numbered record arrived. pending holds records that
	// wait for the numbers below them; next is the number to send next.
	seq      bool
	pending  map[uint32]api.LogRecord
	next     uint32
	gapSince time.Time
}

func (s *logSink) loop() {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-tick.C:
			s.flush()
		}
	}
}

func (s *logSink) Log(stream string, data []byte) {
	if len(data) == 0 {
		return
	}
	s.mu.Lock()
	s.buf = append(s.buf, api.LogRecord{Stream: stream, Data: data})
	n := len(s.buf) + len(s.pending)
	s.mu.Unlock()
	if n >= 64 {
		s.flush()
	}
}

// LogSeq takes one numbered record. Records wait in map order until the
// numbers below them arrive, so the coordinator sees the guest write order.
func (s *logSink) LogSeq(stream string, seq uint32, data []byte) {
	s.mu.Lock()
	if !s.seq {
		// Numbering starts at 1 for every process, so the sink starts
		// there too, even when a later record arrives first.
		s.seq = true
		s.next = 1
	}
	if seq < s.next {
		// A duplicate or a record from an earlier reordered batch.
		s.mu.Unlock()
		return
	}
	if s.pending == nil {
		s.pending = make(map[uint32]api.LogRecord)
	}
	s.pending[seq] = api.LogRecord{Stream: stream, Data: data}
	n := len(s.buf) + len(s.pending)
	s.mu.Unlock()
	if n >= 64 {
		s.flush()
	}
}

// collectOrderedLocked moves the records that can be sent now from pending to
// buf, in sequence order. A missing number is skipped after reorderWait, so one
// lost record cannot hold the rest for ever. force sends what is left.
func (s *logSink) collectOrderedLocked(force bool) {
	for {
		if rec, ok := s.pending[s.next]; ok {
			if len(rec.Data) > 0 {
				s.buf = append(s.buf, rec)
			}
			delete(s.pending, s.next)
			s.next++
			s.gapSince = time.Time{}
			continue
		}
		if len(s.pending) == 0 {
			s.gapSince = time.Time{}
			return
		}
		oldest := s.next
		for seq := range s.pending {
			if seq < oldest {
				oldest = seq
			}
		}
		if force || len(s.pending) >= maxReorderRecords ||
			(!s.gapSince.IsZero() && time.Since(s.gapSince) >= reorderWait) {
			rec := s.pending[oldest]
			if len(rec.Data) > 0 {
				s.buf = append(s.buf, rec)
			}
			delete(s.pending, oldest)
			s.next = oldest + 1
			s.gapSince = time.Time{}
			continue
		}
		if s.gapSince.IsZero() {
			s.gapSince = time.Now()
		}
		return
	}
}

func (s *logSink) flush() {
	s.flushWith(false)
}

func (s *logSink) flushWith(force bool) {
	s.mu.Lock()
	if s.seq {
		s.collectOrderedLocked(force)
	}
	if len(s.buf) == 0 {
		s.mu.Unlock()
		return
	}
	recs := s.buf
	s.buf = nil
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.a.do(ctx, http.MethodPost, fmt.Sprintf("/v1/processes/%d/logs", s.pid), recs, nil); err != nil && !errors.Is(err, errNoContent) {
		fmt.Fprintf(os.Stderr, "distgvx node: send logs of pid %d: %v\n", s.pid, err)
	}
}

// Exit sends the remaining output and the terminal status, then stops the flush
// loop. It is safe to call from the runtime goroutine.
func (s *logSink) Exit(code int, sig int32, errText string) {
	s.once.Do(func() {
		s.flushWith(true)
		close(s.done)
		s.a.postExit(s.pid, code, sig, errText)
	})
}

func hasEnvKey(env []string, key string) bool {
	for _, kv := range env {
		if strings.HasPrefix(kv, key+"=") {
			return true
		}
	}
	return false
}

var errNoContent = errors.New("no content")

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
		return errNoContent
	case resp.StatusCode >= 300:
		var e api.Error
		if json.Unmarshal(raw, &e) == nil && e.Error != "" {
			return fmt.Errorf("%s: %s", resp.Status, e.Error)
		}
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// resolveAddr resolves the coordinator host once and returns ip:port.
func resolveAddr(ctx context.Context, u *url.URL) (string, error) {
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	if ip := net.ParseIP(host); ip != nil {
		return net.JoinHostPort(host, port), nil
	}
	addrs, err := net.DefaultResolver.LookupHost(ctx, host)
	if err != nil {
		return "", err
	}
	if len(addrs) == 0 {
		return "", fmt.Errorf("no address for %s", host)
	}
	return net.JoinHostPort(addrs[0], port), nil
}

// newHTTPClient returns a client that always dials the pre-resolved address.
func newHTTPClient(addr string, u *url.URL) *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, addr)
		},
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
	}
	return &http.Client{Transport: tr, Timeout: 0}
}
