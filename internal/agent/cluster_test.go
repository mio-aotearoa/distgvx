package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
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
	t     *testing.T
	store atomic.Pointer[coord.Store]
}

func newCluster(t *testing.T, maxProcs int) *cluster {
	t.Helper()
	c := &cluster{t: t}
	c.store.Store(coord.New("tok"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		coord.Handler(c.store.Load(), "").ServeHTTP(w, r)
	}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = Run(ctx, Config{Coordinator: srv.URL, Token: "tok", Name: "n1", Runtime: "host", MaxProcs: maxProcs})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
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
	p, err := c.store.Load().Start(api.StartRequest{Argv: []string{"/bin/sh", "-c", script}})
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

func TestClusterNodeSurvivesACoordinatorRestart(t *testing.T) {
	c := newCluster(t, 4)
	old := c.start(spin)
	c.waitState(old, api.StateRunning)
	before := c.store.Load()
	c.store.Store(coord.New("tok"))
	// End the long poll that still waits on the old store.
	if err := before.Signal(old, "SIGCONT"); err != nil {
		t.Fatal(err)
	}
	c.waitNode()
	pid := c.start("exit 0")
	if pid <= old {
		t.Errorf("new pid %d is not above the live pid %d", pid, old)
	}
	c.waitState(pid, api.StateExited)
}
