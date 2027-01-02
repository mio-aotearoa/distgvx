package coord

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

func node(name, container string) api.Node {
	return api.Node{Name: name, Container: container, Backend: "gvx", Image: "alpine:3.20"}
}

// aged sets the last heartbeat of a container into the past.
func aged(st *Store, id string, age time.Duration) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.nodes[id].node.LastSeen = time.Now().Add(-age)
}

func mustRegister(t *testing.T, st *Store, n api.Node) api.Node {
	t.Helper()
	out, err := st.Register(n, nil)
	if err != nil {
		t.Fatalf("register %q: %v", n.Name, err)
	}
	if out.ID == "" {
		t.Fatalf("register %q: empty id", n.Name)
	}
	return out
}

func TestNodeID(t *testing.T) {
	cases := []struct {
		name, container, want string
	}{
		{"n1", "default", "n1/default"},
		{"n1", "extra", "n1/extra"},
		{"n1", "", "n1/default"},
	}
	for _, c := range cases {
		if got := NodeID(c.name, c.container); got != c.want {
			t.Errorf("NodeID(%q, %q) = %q, want %q", c.name, c.container, got, c.want)
		}
	}
}

func TestRegisterKeyAndDefaults(t *testing.T) {
	st := New("tok")
	a := mustRegister(t, st, api.Node{Name: "n1"})
	if a.ID != "n1/default" || a.Container != "default" {
		t.Fatalf("got id %q container %q", a.ID, a.Container)
	}
	b := mustRegister(t, st, node("n1", "extra"))
	if b.ID != "n1/extra" {
		t.Fatalf("second container got id %q", b.ID)
	}
	if got := len(st.Nodes()); got != 2 {
		t.Fatalf("registered containers = %d, want 2", got)
	}
}

func TestRegisterKeepsStartedAtAndRefreshes(t *testing.T) {
	st := New("tok")
	first := mustRegister(t, st, node("n1", "default"))
	time.Sleep(2 * time.Millisecond)
	again := mustRegister(t, st, node("n1", "default"))
	if !again.StartedAt.Equal(first.StartedAt) {
		t.Fatalf("started at changed: %v -> %v", first.StartedAt, again.StartedAt)
	}
	if len(st.Nodes()) != 1 {
		t.Fatalf("re-register created a new container entry")
	}
}

func TestNodesHealthWindow(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	mustRegister(t, st, node("n2", "default"))
	aged(st, "n2/default", healthyWindow+time.Second)

	nodes := st.Nodes()
	if len(nodes) != 2 {
		t.Fatalf("nodes = %d", len(nodes))
	}
	for _, n := range nodes {
		if n.Healthy != (n.Name == "n1") {
			t.Errorf("%s healthy = %v", n.Name, n.Healthy)
		}
	}
	if nodes[0].Name != "n1" || nodes[1].Name != "n2" {
		t.Errorf("nodes are not sorted by name: %v", nodes)
	}
}

func beat(t *testing.T, st *Store, id string, held ...api.HeldProcess) []int32 {
	t.Helper()
	reply, err := st.Heartbeat(id, "", api.Heartbeat{Total: 7, Processes: held})
	if err != nil {
		t.Fatal(err)
	}
	return reply.Kill
}

func TestHeartbeat(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	startOne(t, st)
	aged(st, id, healthyWindow+time.Second)
	beat(t, st, id)
	for _, n := range st.Nodes() {
		if !n.Healthy || n.Running != 1 || n.Total != 7 {
			t.Fatalf("node after heartbeat = %+v", n)
		}
	}
	if _, err := st.Heartbeat("nope/default", "", api.Heartbeat{}); !errors.Is(err, errUnknownNode) {
		t.Fatalf("heartbeat for unknown node = %v", err)
	}
	if _, err := st.Heartbeat(id, "other", api.Heartbeat{}); !errors.Is(err, errInstance) {
		t.Fatalf("heartbeat of another agent = %v", err)
	}
}

func TestSharesMostRestrictive(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, api.Node{Name: "n1", Shares: []api.Share{
		{Path: "/nix", Mode: "ro"},
		{Path: "/home", Mode: "rw"},
	}})
	mustRegister(t, st, api.Node{Name: "n2", Shares: []api.Share{
		{Path: "/nix", Mode: "rw"},
		{Path: "/workspace", Mode: "rw"},
	}})
	got := st.Shares()
	want := []api.Share{
		{Path: "/home", Mode: "rw"},
		{Path: "/nix", Mode: "ro"},
		{Path: "/workspace", Mode: "rw"},
	}
	if len(got) != len(want) {
		t.Fatalf("shares = %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("share %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestStartAllocatesPIDsAndQueuesJob(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID

	first, err := st.Start(api.StartRequest{Argv: []string{"/bin/echo", "hi"}, Env: []string{"A=1"}})
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	second, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if second.PID != first.PID+1 {
		t.Errorf("pids %d then %d are not consecutive", first.PID, second.PID)
	}
	if first.Node != "n1" || first.Container != "default" || first.NodeID != id {
		t.Errorf("placement = %+v", first)
	}
	if first.State != api.StatePending {
		t.Errorf("initial state = %q", first.State)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	job, err := st.WaitJob(ctx, id, "")
	if err != nil {
		t.Fatalf("wait job: %v", err)
	}
	if job.Kind != api.JobExec || job.PID != first.PID || job.Argv[0] != "/bin/echo" {
		t.Fatalf("job = %+v", job)
	}
	next, err := st.WaitJob(ctx, id, "")
	if err != nil {
		t.Fatalf("wait job: %v", err)
	}
	if next.PID != second.PID || next.ID == job.ID {
		t.Fatalf("second job = %+v", next)
	}
}

func TestStartForwardsStdin(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	input := []byte("hello stdin\n")
	p, err := st.Start(api.StartRequest{Argv: []string{"/bin/cat"}, Stdin: input})
	if err != nil {
		t.Fatal(err)
	}
	input[0] = 'X'
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	job, err := st.WaitJob(ctx, id, "")
	if err != nil {
		t.Fatal(err)
	}
	if job.PID != p.PID || string(job.Stdin) != "hello stdin\n" {
		t.Fatalf("job stdin = %q, want the original bytes", job.Stdin)
	}
}

func TestStartRejectsEmptyArgv(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	if _, err := st.Start(api.StartRequest{}); err == nil {
		t.Fatal("empty argv was accepted")
	}
}

func TestStartCopiesArgvAndEnv(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	argv := []string{"/bin/echo", "hi"}
	env := []string{"A=1"}
	p, err := st.Start(api.StartRequest{Argv: argv, Env: env})
	if err != nil {
		t.Fatal(err)
	}
	argv[0] = "changed"
	env[0] = "changed"
	got, _ := st.Process(p.PID)
	if got.Argv[0] != "/bin/echo" || got.Env[0] != "A=1" {
		t.Fatalf("store kept references to the caller slices: %+v", got)
	}
}

func TestPlacementFewestRunning(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	idle := mustRegister(t, st, node("n2", "default")).ID
	for range 5 {
		if _, err := st.Start(api.StartRequest{Argv: []string{"x"}, Node: "n1"}); err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < 3; i++ {
		p, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		if p.NodeID != idle {
			t.Fatalf("placed on %s, want the idle node", p.NodeID)
		}
	}
}

func TestPlacementRoundRobinOnTies(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	mustRegister(t, st, node("n2", "default"))

	seen := map[string]int{}
	for i := 0; i < 4; i++ {
		p, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		seen[p.NodeID]++
	}
	if seen["n1/default"] != 2 || seen["n2/default"] != 2 {
		t.Fatalf("tie distribution = %v, want 2 and 2", seen)
	}
}

func TestPlacementNodeOverride(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	mustRegister(t, st, node("n2", "default"))

	byName, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "n2"})
	if err != nil {
		t.Fatalf("start by name: %v", err)
	}
	if byName.NodeID != "n2/default" {
		t.Errorf("by name placed on %q", byName.NodeID)
	}
	byID, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "n1/default"})
	if err != nil {
		t.Fatalf("start by id: %v", err)
	}
	if byID.NodeID != "n1/default" {
		t.Errorf("by id placed on %q", byID.NodeID)
	}
	if _, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "nope"}); err == nil {
		t.Error("unknown node was accepted")
	}
}

func TestPlacementContainerFilter(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	extra := mustRegister(t, st, node("n1", "extra")).ID
	mustRegister(t, st, node("n2", "default"))

	p, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Container: "extra"})
	if err != nil {
		t.Fatalf("start in container: %v", err)
	}
	if p.NodeID != extra || p.Container != "extra" {
		t.Fatalf("placed on %q container %q", p.NodeID, p.Container)
	}
	if _, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Container: "missing"}); err == nil {
		t.Fatal("unknown container was accepted")
	}
}

func TestPlacementDownNode(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	aged(st, "n1/default", healthyWindow+time.Second)

	if _, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}}); err == nil {
		t.Fatal("placed on a down node")
	}
	if _, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "n1"}); err == nil {
		t.Fatal("explicit placement on a down node was accepted")
	}
}

func TestQueueFullFailsProcess(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID

	var last api.Process
	for i := 0; i < 129; i++ {
		p, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		last = p
	}
	if last.State != api.StateFailed || !strings.Contains(last.Error, "queue is full") {
		t.Fatalf("last process = %+v, want failed with a full queue", last)
	}
	if len(st.nodes[id].jobs) != 128 {
		t.Errorf("queue length = %d, want the 128 buffered jobs", len(st.nodes[id].jobs))
	}
}

func TestReapFailsProcessesOfDownNode(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	alive := mustRegister(t, st, node("n2", "default")).ID

	pending, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "n1"})
	if err != nil {
		t.Fatal(err)
	}
	running, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "n1"})
	if err != nil {
		t.Fatal(err)
	}
	takeJob(t, st, id)
	if job := takeJob(t, st, id); job.PID != running.PID {
		t.Fatalf("job = %+v", job)
	}
	pending, err = st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "n1"})
	if err != nil {
		t.Fatal(err)
	}
	st.Started(running.PID, 9)
	other, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}, Node: "n2"})
	if err != nil {
		t.Fatal(err)
	}
	st.Started(other.PID, 9)

	aged(st, id, lostWindow+time.Second)
	if len(st.nodes[id].jobs) == 0 {
		t.Fatal("expected queued jobs before reap")
	}
	st.Reap()

	for _, pid := range []int32{pending.PID, running.PID} {
		p, _ := st.Process(pid)
		if p.State != api.StateFailed || p.Error == "" || p.EndedAt == nil {
			t.Errorf("pid %d after reap = %+v, want failed", pid, p)
		}
	}
	if got, _ := st.Process(other.PID); got.State != api.StateRunning {
		t.Errorf("process on the live node changed to %q", got.State)
	}
	if n := len(st.nodes[id].jobs); n != 0 {
		t.Errorf("queued jobs after reap = %d, want 0", n)
	}
	if _, ok := st.nodes[alive]; !ok {
		t.Error("live node disappeared")
	}

	// A second reap must not change anything.
	st.Reap()
	if p, _ := st.Process(pending.PID); p.State != api.StateFailed {
		t.Errorf("reap is not idempotent: %+v", p)
	}
}

func TestSignal(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	p, err := st.Start(api.StartRequest{Argv: []string{"/bin/sleep", "10"}})
	if err != nil {
		t.Fatal(err)
	}
	// Drain the exec job.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := st.WaitJob(ctx, id, ""); err != nil {
		t.Fatal(err)
	}

	if err := st.Signal(p.PID, ""); err != nil {
		t.Fatalf("signal: %v", err)
	}
	job, err := st.WaitJob(ctx, id, "")
	if err != nil {
		t.Fatal(err)
	}
	if job.Kind != api.JobSignal || job.PID != p.PID || job.Signal != "SIGTERM" {
		t.Fatalf("signal job = %+v", job)
	}

	st.Exit(p.PID, api.ExitReport{ExitCode: 0})
	if err := st.Signal(p.PID, "SIGKILL"); err == nil {
		t.Fatal("signal to a finished process was accepted")
	}
	if err := st.Signal(99999, "SIGKILL"); err == nil {
		t.Fatal("signal to an unknown pid was accepted")
	}
}

func TestStartedAndExitStates(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))

	cases := []struct {
		pid  int32
		rep  api.ExitReport
		want string
	}{
		{1, api.ExitReport{ExitCode: 0}, api.StateExited},
		{2, api.ExitReport{ExitCode: 3}, api.StateExited},
		{3, api.ExitReport{Signal: 15}, api.StateKilled},
		{4, api.ExitReport{ExitCode: 127, Error: "boom"}, api.StateFailed},
	}
	for _, c := range cases {
		p, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})
		if err != nil {
			t.Fatal(err)
		}
		if !st.Started(p.PID, 42) {
			t.Fatalf("started pid %d", p.PID)
		}
		got, _ := st.Process(p.PID)
		if got.State != api.StateRunning || got.GuestPID != 42 {
			t.Fatalf("after started = %+v", got)
		}
		if !st.Exit(p.PID, c.rep) {
			t.Fatalf("exit pid %d", p.PID)
		}
		got, _ = st.Process(p.PID)
		if got.State != c.want {
			t.Errorf("rep %+v gave state %q, want %q", c.rep, got.State, c.want)
		}
		if got.EndedAt == nil || !got.Done() {
			t.Errorf("process not marked done: %+v", got)
		}
	}
	if st.Started(99999, 1) || st.Exit(99999, api.ExitReport{}) {
		t.Error("unknown pid was accepted")
	}
}

func TestAppendLogAndLogBytes(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	p, _ := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})

	st.AppendLog(p.PID, 0, []api.LogRecord{
		{Stream: api.StreamStdout, Data: []byte("hello")},
		{Stream: api.StreamStderr, Data: []byte("oops")},
	})
	got, _ := st.Process(p.PID)
	if got.LogBytes != 9 {
		t.Errorf("log bytes = %d, want 9", got.LogBytes)
	}

	page, err := st.Logs(context.Background(), p.PID, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Records) != 2 || page.Next != 2 || page.From != 0 {
		t.Fatalf("page = %+v", page)
	}
	if string(page.Records[1].Data) != "oops" || page.Records[1].Stream != api.StreamStderr {
		t.Errorf("second record = %+v", page.Records[1])
	}

	// Reading from the end returns nothing and does not move Next back.
	empty, _ := st.Logs(context.Background(), p.PID, page.Next, false)
	if len(empty.Records) != 0 || empty.Next != 2 {
		t.Fatalf("empty page = %+v", empty)
	}
	if _, err := st.Logs(context.Background(), p.PID, 9999, false); err != nil {
		t.Errorf("from past the end: %v", err)
	}
	if _, err := st.Logs(context.Background(), 99999, 0, false); err == nil {
		t.Error("logs of an unknown pid were accepted")
	}
}

func TestLogsWaitWakesOnAppend(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	p, _ := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})

	done := make(chan api.LogPage, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		page, err := st.Logs(ctx, p.PID, 0, true)
		if err != nil {
			t.Error(err)
		}
		done <- page
	}()

	time.Sleep(50 * time.Millisecond)
	st.AppendLog(p.PID, 0, []api.LogRecord{{Stream: api.StreamStdout, Data: []byte("late")}})

	select {
	case page := <-done:
		if len(page.Records) != 1 || string(page.Records[0].Data) != "late" {
			t.Fatalf("woken page = %+v", page)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("waiting log read did not wake up")
	}
}

func TestLogsWaitTimesOut(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	p, _ := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	page, err := st.Logs(ctx, p.PID, 0, true)
	if err != nil {
		t.Fatalf("logs: %v", err)
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Error("waiting read returned early")
	}
	if len(page.Records) != 0 || page.Next != 0 {
		t.Fatalf("page after timeout = %+v", page)
	}
}

func TestLogRingIsBounded(t *testing.T) {
	b := newLogBuf(2*recordOverhead + 10)
	b.add([]api.LogRecord{{Data: []byte("aaaa")}, {Data: []byte("bbbb")}})
	if b.base != 0 {
		t.Fatalf("base = %d, want 0", b.base)
	}
	b.add([]api.LogRecord{{Data: []byte("cccc")}})
	recs, _, next := b.page(0)
	if b.base != 1 || len(recs) != 2 || next != 3 {
		t.Fatalf("after trim base=%d recs=%d next=%d", b.base, len(recs), next)
	}
	if string(recs[0].Data) != "bbbb" {
		t.Errorf("oldest record = %q, want bbbb", recs[0].Data)
	}
	// A reader that fell behind starts at the oldest kept record.
	recs, _, next = b.page(0)
	if len(recs) != 2 || next != 3 {
		t.Fatalf("page from a stale index = %+v", recs)
	}
	// One record larger than the ring is still kept.
	b.add([]api.LogRecord{{Data: make([]byte, 500)}})
	recs, _, _ = b.page(0)
	if len(recs) != 1 {
		t.Fatalf("ring kept %d records, want the single oversized one", len(recs))
	}
}

func TestProcessesSorted(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	var want []int32
	for i := 0; i < 5; i++ {
		p, _ := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})
		want = append(want, p.PID)
	}
	got := st.Processes()
	if len(got) != len(want) {
		t.Fatalf("processes = %d", len(got))
	}
	for i := range got {
		if got[i].PID != want[i] {
			t.Fatalf("process %d = %d, want %d", i, got[i].PID, want[i])
		}
	}
	if _, ok := st.Process(1); ok {
		t.Error("unknown pid was found")
	}
}

func TestClusterInfo(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, api.Node{Name: "n1", Container: "default", Shares: []api.Share{{Path: "/nix", Mode: "ro"}}})
	info := st.Cluster("http://127.0.0.1:7777")
	if info.Coordinator != "http://127.0.0.1:7777" || info.APIVersion != api.APIVersion {
		t.Fatalf("cluster info = %+v", info)
	}
	if len(info.Nodes) != 1 || len(info.Shares) != 1 {
		t.Fatalf("cluster info = %+v", info)
	}
}

func TestWaitJobContext(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := st.WaitJob(ctx, id, ""); err == nil {
		t.Fatal("wait job without any job returned")
	}
	if _, err := st.WaitJob(context.Background(), "nope/default", ""); err == nil {
		t.Fatal("wait job on an unknown node returned")
	}
}

func startOne(t *testing.T, st *Store) api.Process {
	t.Helper()
	p, err := st.Start(api.StartRequest{Argv: []string{"/bin/true"}})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func takeJob(t *testing.T, st *Store, id string) api.Job {
	t.Helper()
	return takeJobAs(t, st, id, "")
}

func takeJobAs(t *testing.T, st *Store, id, instance string) api.Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	job, err := st.WaitJob(ctx, id, instance)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestLateReportsKeepTheTerminalState(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	p := startOne(t, st)
	st.Exit(p.PID, api.ExitReport{ExitCode: 3})
	st.Started(p.PID, 42)
	st.Exit(p.PID, api.ExitReport{ExitCode: 9})
	got, _ := st.Process(p.PID)
	if got.State != api.StateExited || got.ExitCode != 3 || got.GuestPID != 42 {
		t.Fatalf("after late reports = %+v, want exited with 3", got)
	}
}

func TestLogsWaitWakesOnExit(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	p := startOne(t, st)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	time.AfterFunc(20*time.Millisecond, func() { st.Exit(p.PID, api.ExitReport{ExitCode: 3}) })
	// The first read wakes on the exit, the second one does not wait at all.
	for range 2 {
		page, err := st.Logs(ctx, p.PID, 0, true)
		if err != nil || ctx.Err() != nil {
			t.Fatalf("the read waited for its timeout (%v)", err)
		}
		if !page.Done || page.ExitCode != 3 {
			t.Fatalf("page = %+v, want done with 3", page)
		}
	}
}

func TestNewInstanceFailsDeliveredProcesses(t *testing.T) {
	st := New("tok")
	n := node("n1", "default")
	n.Instance = "a"
	id := mustRegister(t, st, n).ID
	delivered, queued := startOne(t, st), startOne(t, st)
	takeJobAs(t, st, id, "a")

	mustRegister(t, st, n)
	if p, _ := st.Process(delivered.PID); p.Done() {
		t.Fatalf("the same agent registered again and its process failed: %+v", p)
	}
	n.Instance = "b"
	if _, err := st.Register(n, nil); !errors.Is(err, errInstance) {
		t.Fatalf("a second agent took the name of a live one: %v", err)
	}
	aged(st, id, healthyWindow+time.Second)
	mustRegister(t, st, n)
	if _, err := st.WaitJob(context.Background(), id, "a"); !errors.Is(err, errInstance) {
		t.Errorf("the old agent still polls: %v", err)
	}
	if p, _ := st.Process(delivered.PID); p.State != api.StateFailed {
		t.Errorf("process of the old agent = %+v, want failed", p)
	}
	if p, _ := st.Process(queued.PID); p.State != api.StatePending {
		t.Errorf("queued process = %+v, want pending", p)
	}
	if job := takeJobAs(t, st, id, "b"); job.PID != queued.PID {
		t.Errorf("new agent got pid %d, want %d", job.PID, queued.PID)
	}
}

func TestRestartedCoordinatorTakesProcessesBack(t *testing.T) {
	st := New("tok")
	n, err := st.Register(node("n1", "default"), []api.Process{
		{PID: 5000, GuestPID: 5000, Argv: []string{"/bin/sleep", "9"}},
		{PID: 4000, Argv: []string{"/bin/true"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if p, _ := st.Process(5000); p.State != api.StateRunning || p.NodeID != n.ID || p.Argv[0] != "/bin/sleep" {
		t.Errorf("running process = %+v", p)
	}
	if p, _ := st.Process(4000); p.State != api.StatePending {
		t.Errorf("waiting process = %+v", p)
	}
	if err := st.Signal(5000, ""); err != nil {
		t.Error(err)
	}
	if p := startOne(t, st); p.PID != 5001 {
		t.Errorf("new pid = %d, want 5001", p.PID)
	}
	st.Exit(5000, api.ExitReport{ExitCode: 4})
	if p, _ := st.Process(5000); p.State != api.StateExited || p.ExitCode != 4 {
		t.Errorf("after the exit = %+v", p)
	}
}

func TestSilentNodeIsLostAndComesBack(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	p := startOne(t, st)
	takeJob(t, st, id)
	st.Started(p.PID, 9)
	state := func(want string) {
		t.Helper()
		if got, _ := st.Process(p.PID); got.State != want {
			t.Fatalf("state = %q, want %q", got.State, want)
		}
	}
	aged(st, id, healthyWindow+time.Second)
	st.Reap()
	state(api.StateLost)
	if err := st.Signal(p.PID, ""); err == nil {
		t.Error("a signal to a lost process was accepted")
	}
	if kill := beat(t, st, id, api.HeldProcess{PID: p.PID, GuestPID: 9}); len(kill) != 0 {
		t.Errorf("kill = %v", kill)
	}
	state(api.StateRunning)

	// Too long away: the process failed, so the node must kill it.
	aged(st, id, lostWindow+time.Second)
	st.Reap()
	state(api.StateFailed)
	if kill := beat(t, st, id, api.HeldProcess{PID: p.PID, GuestPID: 9}); len(kill) != 1 || kill[0] != p.PID {
		t.Errorf("kill = %v, want the abandoned process", kill)
	}
	state(api.StateFailed)
}

func TestHeartbeatFindsMissingProcesses(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	started, lostJob, queued := startOne(t, st), startOne(t, st), startOne(t, st)
	takeJob(t, st, id)
	takeJob(t, st, id)
	st.Started(started.PID, 9)
	for range maxMissed {
		beat(t, st, id)
	}
	if p, _ := st.Process(started.PID); p.State != api.StateFailed {
		t.Errorf("a process that the node no longer has = %+v", p)
	}
	// The job that got lost on the way comes again, after the queued one.
	for _, want := range []int32{queued.PID, lostJob.PID} {
		if job := takeJob(t, st, id); job.PID != want || len(job.Argv) == 0 {
			t.Errorf("job = %+v, want pid %d", job, want)
		}
	}
}

func TestLeaveFailsProcessesAtOnce(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	p := startOne(t, st)
	if err := st.Leave(id, "other", ""); !errors.Is(err, errInstance) {
		t.Errorf("leave of another agent = %v", err)
	}
	if err := st.Leave(id, "", "the sandbox stopped"); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Process(p.PID); got.State != api.StateFailed || !strings.Contains(got.Error, "sandbox stopped") {
		t.Errorf("process = %+v", got)
	}
	if len(st.Nodes()) != 0 {
		t.Error("the node is still registered")
	}
}

func TestRepeatedLogBatchIsDropped(t *testing.T) {
	st := New("tok")
	mustRegister(t, st, node("n1", "default"))
	p := startOne(t, st)
	for _, batch := range []int64{1, 1, 2, 1} {
		if !st.AppendLog(p.PID, batch, []api.LogRecord{{Stream: api.StreamStdout, Data: []byte("x")}}) {
			t.Fatal("batch refused")
		}
	}
	if got, _ := st.Process(p.PID); got.LogBytes != 2 {
		t.Errorf("log bytes = %d, want 2", got.LogBytes)
	}
}

func TestPIDsWrapAndSkipTheOnesInUse(t *testing.T) {
	a := pidAllocator{next: maxPID}
	used := func(pid int32) bool { return pid == minPID }
	for _, want := range []int32{maxPID, minPID + 1, minPID + 2} {
		if pid, err := a.alloc(used); err != nil || pid != want {
			t.Errorf("pid = %d, %v, want %d", pid, err, want)
		}
	}
	if _, err := a.alloc(func(int32) bool { return true }); err == nil {
		t.Error("got a pid although all are in use")
	}
}

func TestPIDFileKeepsTheCounter(t *testing.T) {
	file := filepath.Join(t.TempDir(), "sub", "pid")
	var last int32
	for range 3 {
		st := New("tok")
		if err := st.PersistPIDs(file); err != nil {
			t.Fatal(err)
		}
		mustRegister(t, st, node("n1", "default"))
		for range pidBlock + 1 {
			p := startOne(t, st)
			if p.PID <= last {
				t.Fatalf("pid %d after %d", p.PID, last)
			}
			last = p.PID
		}
	}
	if err := os.WriteFile(file, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := New("tok").PersistPIDs(file); err == nil {
		t.Error("a broken pid file was accepted")
	}
}

func TestPlacementUsesTheShareOfTheSlots(t *testing.T) {
	st := New("tok")
	small, big := node("small", ""), node("big", "")
	small.MaxProcs, big.MaxProcs = 2, 8
	mustRegister(t, st, small)
	mustRegister(t, st, big)
	seen := map[string]int{}
	for range 10 {
		seen[startOne(t, st).Node]++
	}
	if seen["small"] != 2 || seen["big"] != 8 {
		t.Errorf("placement = %v, want both nodes full", seen)
	}
}

func TestPlacementErrorNamesADownNode(t *testing.T) {
	st := New("tok")
	aged(st, mustRegister(t, st, node("n1", "default")).ID, time.Hour)
	for _, want := range []string{"n1", "n1/default"} {
		_, err := st.Start(api.StartRequest{Argv: []string{"x"}, Node: want})
		if err == nil || !strings.Contains(err.Error(), "is down") {
			t.Errorf("placement on %q = %v, want a down error", want, err)
		}
	}
}

func TestRequeueKeepsTheJob(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	p := startOne(t, st)
	st.Requeue(id, takeJob(t, st, id))
	if job := takeJob(t, st, id); job.PID != p.PID || job.Kind != api.JobExec {
		t.Fatalf("job = %+v, want the one that was put back", job)
	}
}

func TestRequeueDropsAFailedProcess(t *testing.T) {
	st := New("tok")
	n := node("n1", "default")
	n.Instance = "old"
	id := mustRegister(t, st, n).ID
	p := startOne(t, st)
	job := takeJobAs(t, st, id, "old")
	n.Instance = "new"
	aged(st, id, healthyWindow+time.Second)
	mustRegister(t, st, n) // fails the delivered process
	st.Requeue(id, job)
	if next := startOne(t, st); takeJobAs(t, st, id, "new").PID != next.PID {
		t.Fatalf("the new agent got the job of pid %d, which already failed", p.PID)
	}
}

func TestReapForgetsTheOldestFinished(t *testing.T) {
	st := New("tok")
	id := mustRegister(t, st, node("n1", "default")).ID
	running := startOne(t, st)
	takeJob(t, st, id)
	first := startOne(t, st)
	takeJob(t, st, id)
	st.Exit(first.PID, api.ExitReport{})
	for range maxFinished {
		p := startOne(t, st)
		takeJob(t, st, id)
		st.Exit(p.PID, api.ExitReport{})
	}
	st.Reap()
	if _, ok := st.Process(first.PID); ok {
		t.Error("the oldest finished process is still in the table")
	}
	if _, ok := st.Process(running.PID); !ok {
		t.Error("a live process was forgotten")
	}
	if got := len(st.Processes()); got != maxFinished+1 {
		t.Errorf("table has %d processes, want %d", got, maxFinished+1)
	}
}
