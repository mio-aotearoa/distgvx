package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
	"github.com/gfire-sigs/distgvx/internal/coord"
)

// cluster is a coordinator with one host-runtime agent. The store can be
// replaced, which looks like a coordinator restart to the agent.
type cluster struct {
	t      *testing.T
	store  atomic.Pointer[coord.Store]
	goFile string       // does not exist until a test creates it; $GO in the processes
	kill   atomic.Int32 // the next heartbeat answer has this PID in its kill list
	down   atomic.Bool  // the coordinator answers nothing
	stop   func()       // stops the agent
}

func newCluster(t *testing.T, maxProcs int) *cluster {
	t.Helper()
	c := &cluster{t: t, goFile: filepath.Join(t.TempDir(), "go")}
	c.store.Store(coord.New("tok"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.down.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if r.URL.Path == "/v1/nodes/heartbeat" {
			if pid := c.kill.Swap(0); pid != 0 {
				_ = json.NewEncoder(w).Encode(api.HeartbeatReply{Kill: []int32{pid}})
				return
			}
		}
		coord.Handler(c.store.Load(), "").ServeHTTP(w, r)
	}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = Run(ctx, Config{Coordinator: srv.URL, Token: "tok", Name: "n1", Runtime: "host", MaxProcs: maxProcs})
	}()
	c.stop = func() {
		cancel()
		<-done
	}
	t.Cleanup(func() {
		c.stop()
		srv.CloseClientConnections()
		srv.Close()
	})
	c.waitNode()
	return c
}

func (c *cluster) eventually(what string, ok func() bool) {
	c.t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	c.t.Fatalf("timeout: %s", what)
}

func (c *cluster) waitNode() {
	c.t.Helper()
	c.eventually("the node registers", func() bool { return len(c.store.Load().Nodes()) == 1 })
}

func (c *cluster) start(script string) int32 {
	c.t.Helper()
	p, err := c.store.Load().Start(api.StartRequest{Argv: []string{"/bin/sh", "-c", script}, Env: []string{"GO=" + c.goFile}})
	if err != nil {
		c.t.Fatal(err)
	}
	return p.PID
}

func (c *cluster) waitState(pid int32, state string) api.Process {
	c.t.Helper()
	var p api.Process
	c.eventually("process is "+state, func() bool {
		p, _ = c.store.Load().Process(pid)
		return p.State == state
	})
	return p
}

func TestMain(m *testing.M) {
	heartbeatEvery = 50 * time.Millisecond
	os.Exit(m.Run())
}

const spin = "while :; do :; done"

func TestClusterKeepsAllOutputOfShortProcesses(t *testing.T) {
	c := newCluster(t, 8)
	var pids []int32
	for range 30 {
		pids = append(pids, c.start(`i=0; while [ $i -lt 300 ]; do echo "line $i"; i=$((i+1)); done; exit 3`))
	}
	for _, pid := range pids {
		if p := c.waitState(pid, api.StateExited); p.ExitCode != 3 {
			t.Errorf("pid %d exit code = %d, want 3", pid, p.ExitCode)
		}
		page, err := c.store.Load().Logs(context.Background(), pid, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		var out strings.Builder
		for _, r := range page.Records {
			out.Write(r.Data)
		}
		if n := strings.Count(out.String(), "\n"); n != 300 || !strings.HasSuffix(out.String(), "line 299\n") {
			t.Errorf("pid %d has %d lines of output, want 300", pid, n)
		}
	}
}

func TestClusterSignalsAProcessThatWaitsForASlot(t *testing.T) {
	c := newCluster(t, 1)
	first := c.start(spin)
	c.waitState(first, api.StateRunning)
	second := c.start(spin)
	for _, pid := range []int32{second, first} {
		if err := c.store.Load().Signal(pid, "SIGTERM"); err != nil {
			t.Fatal(err)
		}
	}
	c.waitState(first, api.StateKilled)
	c.waitState(second, api.StateKilled)
}

func (c *cluster) output(pid int32) string {
	c.t.Helper()
	page, err := c.store.Load().Logs(context.Background(), pid, 0, false)
	if err != nil {
		c.t.Fatal(err)
	}
	var out strings.Builder
	for _, r := range page.Records {
		if r.Stream != api.StreamSystem {
			out.Write(r.Data)
		}
	}
	return out.String()
}

// restart replaces the coordinator and ends the long poll on the old one.
func (c *cluster) restart(live int32) {
	c.t.Helper()
	before := c.store.Load()
	c.store.Store(coord.New("tok"))
	if err := before.Signal(live, "SIGCONT"); err != nil {
		c.t.Fatal(err)
	}
	c.waitNode()
}

func TestClusterSurvivesACoordinatorRestart(t *testing.T) {
	c := newCluster(t, 4)
	old := c.start(`trap 'echo bye; exit 5' TERM; echo ready; ` + spin)
	c.eventually("the trap is set", func() bool { return c.output(old) == "ready\n" })
	c.restart(old)

	c.waitState(old, api.StateRunning)
	pid := c.start("exit 0")
	if pid <= old {
		t.Errorf("new pid %d is not above the live pid %d", pid, old)
	}
	c.waitState(pid, api.StateExited)
	// The process from before the restart still takes signals and reports.
	if err := c.store.Load().Signal(old, "SIGTERM"); err != nil {
		t.Fatal(err)
	}
	if p := c.waitState(old, api.StateExited); p.ExitCode != 5 {
		t.Errorf("exit code = %d, want 5", p.ExitCode)
	}
	if out := c.output(old); out != "bye\n" {
		t.Errorf("output = %q, want bye", out)
	}
}

func TestClusterKeepsOutputAndExitOfAnOutage(t *testing.T) {
	c := newCluster(t, 1)
	pid := c.start(`while [ ! -e "$GO" ]; do :; done; echo during; exit 6`)
	next := c.start("exit 0") // waits for the only slot
	c.waitState(pid, api.StateRunning)
	c.down.Store(true)
	if err := os.WriteFile(c.goFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	c.down.Store(false)
	if p := c.waitState(pid, api.StateExited); p.ExitCode != 6 {
		t.Errorf("exit code = %d, want 6", p.ExitCode)
	}
	if out := c.output(pid); out != "during\n" {
		t.Errorf("output = %q", out)
	}
	c.waitState(next, api.StateExited)
}

func TestClusterKillsAWaitingProcessWithoutStartingIt(t *testing.T) {
	c := newCluster(t, 1)
	first := c.start(spin)
	c.waitState(first, api.StateRunning)
	second := c.start("echo started")
	if err := c.store.Load().Signal(second, "SIGTERM"); err != nil {
		t.Fatal(err)
	}
	if p := c.waitState(second, api.StateKilled); p.Signal != 15 || p.GuestPID != 0 {
		t.Errorf("process = %+v, want it killed before the start", p)
	}
	if p, _ := c.store.Load().Process(first); p.State != api.StateRunning {
		t.Errorf("first process = %+v", p)
	}
}

func TestClusterStoppedNodeLeaves(t *testing.T) {
	c := newCluster(t, 1)
	pid := c.start(spin)
	c.waitState(pid, api.StateRunning)
	c.stop()
	if p, _ := c.store.Load().Process(pid); p.State != api.StateFailed || !strings.Contains(p.Error, "stopped") {
		t.Errorf("process = %+v, want failed at once", p)
	}
	if n := len(c.store.Load().Nodes()); n != 0 {
		t.Errorf("%d nodes left", n)
	}
}

func TestClusterKillsAnAbandonedProcess(t *testing.T) {
	c := newCluster(t, 1)
	pid := c.start(spin)
	c.waitState(pid, api.StateRunning)
	c.kill.Store(pid)
	if p := c.waitState(pid, api.StateKilled); p.Signal != 9 {
		t.Errorf("process = %+v, want SIGKILL", p)
	}
}
