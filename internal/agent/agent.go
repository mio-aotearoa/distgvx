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
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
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
	cfg      Config
	rt       Runtime
	http     *http.Client
	nodeID   string
	instance string
	sem      chan struct{}
	running  atomic.Int64
	total    atomic.Int64
	lastPID  atomic.Int32

	mu    sync.Mutex
	procs map[int32]*agentProc // by cluster PID
}

// agentProc is one process that the coordinator gave to this agent and that
// has not ended.
type agentProc struct {
	guestPID int32    // zero until the process started
	signals  []string // signals that arrived before the start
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
	go a.heartbeat(runCtx)
	err = a.poll(runCtx)
	if errors.Is(context.Cause(runCtx), errSandboxStopped) {
		return errSandboxStopped
	}
	return err
}

var errSandboxStopped = errors.New("the sandbox stopped")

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
	info := api.Node{
		Name:      a.cfg.Name,
		Container: a.cfg.Container,
		Instance:  a.instance,
		LastPID:   a.lastPID.Load(),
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
			return out.ID, nil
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

func (a *Agent) heartbeat(ctx context.Context) {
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
			if isStatus(err, http.StatusNotFound) {
				// The coordinator restarted and lost its node table. A failure
				// is not final: to stop here would kill the live processes.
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
		a.mu.Lock()
		a.procs[job.PID] = &agentProc{}
		a.mu.Unlock()
		a.lastPID.Store(max(a.lastPID.Load(), job.PID))
		go a.exec(job)
	}
}

// signal delivers a signal by cluster PID. The guest PID in the job can be
// missing, because a signal can reach the coordinator before the start report.
// A signal for a process that waits for its start is delivered after it.
func (a *Agent) signal(pid int32, sig string) error {
	a.mu.Lock()
	p, ok := a.procs[pid]
	if !ok {
		a.mu.Unlock()
		return errors.New("the process is not running")
	}
	if p.guestPID == 0 {
		p.signals = append(p.signals, sig)
		a.mu.Unlock()
		return nil
	}
	guestPID := p.guestPID
	a.mu.Unlock()
	return a.rt.Signal(guestPID, sig)
}

// setStarted records the guest PID and delivers the signals that waited for it.
func (a *Agent) setStarted(pid, guestPID int32) {
	a.mu.Lock()
	p, ok := a.procs[pid]
	if !ok { // it already ended
		a.mu.Unlock()
		return
	}
	p.guestPID = guestPID
	signals := p.signals
	p.signals = nil
	a.mu.Unlock()
	for _, sig := range signals {
		if err := a.rt.Signal(guestPID, sig); err != nil {
			fmt.Fprintf(os.Stderr, "distgvx node: signal pid %d: %v\n", pid, err)
		}
	}
}

func (a *Agent) exec(job api.Job) {
	// One slot per live process, so -max-procs caps what runs at once. A process
	// over the limit waits here and stays pending; the poll loop goes on, so
	// signals still arrive. postExit gives the slot back.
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
	spec := ExecSpec{Argv: job.Argv, Env: env, Dir: job.Dir, User: job.User, Stdin: job.Stdin}
	if job.PID <= maxProjectedPID {
		spec.ProjectedPID = job.PID
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guestPID, err := a.rt.Start(ctx, spec, sink)
	if err != nil {
		sink.Exit(127, 0, err.Error())
		return
	}
	a.setStarted(job.PID, guestPID)
	reportCtx, reportCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer reportCancel()
	if err := a.do(reportCtx, http.MethodPost,
		fmt.Sprintf("/v1/processes/%d/started", job.PID),
		api.StartedReport{GuestPID: guestPID}, nil); err != nil && !errors.Is(err, errNoContent) {
		fmt.Fprintf(os.Stderr, "distgvx node: report start of pid %d: %v\n", job.PID, err)
	}
}

// exitReportTries is how often postExit sends one exit report. With the pauses
// between the tries this covers a coordinator outage of about a minute.
const exitReportTries = 10

func (a *Agent) postExit(pid int32, code int, sig int32, errText string) {
	// The process is gone, so free its slot before the report, which can take
	// long.
	a.mu.Lock()
	delete(a.procs, pid)
	a.mu.Unlock()
	a.running.Add(-1)
	<-a.sem

	// Without this report the process stays "running" for ever, so try again
	// when the coordinator cannot be reached. An answer that refuses the report
	// is final: after a restart the coordinator does not know the PID.
	rep := api.ExitReport{ExitCode: code, Signal: sig, Error: errText}
	for try := 1; ; try++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := a.do(ctx, http.MethodPost, fmt.Sprintf("/v1/processes/%d/exit", pid), rep, nil)
		cancel()
		if err == nil || errors.Is(err, errNoContent) {
			return
		}
		fmt.Fprintf(os.Stderr, "distgvx node: report exit of pid %d: %v\n", pid, err)
		var se *statusError
		if try == exitReportTries || (errors.As(err, &se) && se.code < 500) {
			return
		}
		time.Sleep(time.Duration(min(try, 8)) * time.Second)
	}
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
	// maxLogPost bounds the output bytes of one request. The coordinator takes
	// bodies up to 4 MiB, and base64 adds a third.
	maxLogPost = 2 << 20
	// maxProjectedPID is the highest PID that gvx can give a process
	// (TasksLimit). A process above it keeps a local PID in its sandbox.
	maxProjectedPID = 1 << 16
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
	// sendMu is held from taking records out of buf until they are sent, so
	// two flushes cannot overtake each other.
	sendMu sync.Mutex

	// seq is true once a numbered record arrived. pending holds records that
	// wait for the numbers below them; next is the number to send next.
	seq      bool
	pending  map[uint32]api.LogRecord
	next     uint32
	gapSince time.Time
	// skipped holds the numbers that were given up as missing.
	skipped map[uint32]bool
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
		// Either a duplicate, or a record that came after its number was given
		// up. The second is real output: send it late and not never.
		if s.skipped[seq] {
			delete(s.skipped, seq)
			s.buf = append(s.buf, api.LogRecord{Stream: stream, Data: data})
		}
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
		oldest := slices.Min(slices.Collect(maps.Keys(s.pending)))
		if force || len(s.pending) >= maxReorderRecords ||
			(!s.gapSince.IsZero() && time.Since(s.gapSince) >= reorderWait) {
			if s.skipped == nil {
				s.skipped = make(map[uint32]bool)
			}
			for seq := s.next; seq < oldest && len(s.skipped) < maxReorderRecords; seq++ {
				s.skipped[seq] = true
			}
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
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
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
	for _, batch := range splitRecords(recs, maxLogPost) {
		s.send(batch)
	}
}

// splitRecords cuts records into batches of at most limit data bytes each. A
// record above the limit is cut into several records.
func splitRecords(recs []api.LogRecord, limit int) [][]api.LogRecord {
	var out [][]api.LogRecord
	var batch []api.LogRecord
	size := 0
	for _, rec := range recs {
		for part := range slices.Chunk(rec.Data, limit) {
			if size+len(part) > limit {
				out = append(out, batch)
				batch, size = nil, 0
			}
			batch = append(batch, api.LogRecord{Stream: rec.Stream, Data: part})
			size += len(part)
		}
	}
	if len(batch) > 0 {
		out = append(out, batch)
	}
	return out
}

func (s *logSink) send(recs []api.LogRecord) {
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
			return &statusError{resp.StatusCode, e.Error}
		}
		return &statusError{resp.StatusCode, strings.TrimSpace(string(raw))}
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
	if u.Scheme == "https" {
		// Go reads the system roots at the first handshake. After the sandbox
		// lockdown that can fail, so load them now.
		if roots, err := x509.SystemCertPool(); err == nil {
			tr.TLSClientConfig = &tls.Config{RootCAs: roots}
		}
	}
	return &http.Client{Transport: tr, Timeout: 0}
}
