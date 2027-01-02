package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

func testServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func TestNewAddsSchemeAndTrimsSlash(t *testing.T) {
	c := New("127.0.0.1:7777/", "tok", nil)
	if c.Base != "http://127.0.0.1:7777" {
		t.Fatalf("base = %q", c.Base)
	}
	if New("https://example.test", "", nil).Base != "https://example.test" {
		t.Fatal("an explicit scheme was changed")
	}
}

func TestStartSendsTokenAndDecodes(t *testing.T) {
	var gotPath, gotToken string
	var got api.StartRequest
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.Method + " " + r.URL.Path
		gotToken = r.Header.Get(api.TokenHeader)
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(api.Process{PID: 1001, Node: "n1", Container: "extra", State: api.StatePending})
	})
	c := New(srv.URL, "secret", nil)
	p, err := c.Start(context.Background(), api.StartRequest{Argv: []string{"/bin/true"}, Container: "extra"})
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "POST /v1/processes" || gotToken != "secret" {
		t.Fatalf("request = %q token %q", gotPath, gotToken)
	}
	if got.Container != "extra" {
		t.Fatalf("request body = %+v", got)
	}
	if p.PID != 1001 || p.Container != "extra" {
		t.Fatalf("process = %+v", p)
	}
}

func TestErrorAnswer(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(api.Error{Error: "no healthy node"})
	})
	c := New(srv.URL, "", nil)
	_, err := c.Start(context.Background(), api.StartRequest{Argv: []string{"/bin/true"}})
	if err == nil || err.Error() != "no healthy node" {
		t.Fatalf("err = %v, want the server message", err)
	}
}

func TestNonJSONErrorAnswer(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("proxy down"))
	})
	c := New(srv.URL, "", nil)
	if _, err := c.Processes(context.Background()); err == nil || err.Error() != "proxy down" {
		t.Fatalf("err = %v", err)
	}
}

func TestLogsAndSignalPaths(t *testing.T) {
	var paths []string
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.Method+" "+r.URL.RequestURI())
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(api.LogPage{Records: []api.LogRecord{{Stream: api.StreamStdout, Data: []byte("x")}}, Next: 1})
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	c := New(srv.URL, "t", nil)
	page, err := c.Logs(context.Background(), 42, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Records) != 1 || page.Next != 1 {
		t.Fatalf("page = %+v", page)
	}
	if err := c.Signal(context.Background(), 42, "SIGKILL"); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"GET /v1/processes/42/logs?from=3&wait=1",
		"POST /v1/processes/42/signal",
	}
	if len(paths) != len(want) {
		t.Fatalf("paths = %v", paths)
	}
	for i := range want {
		if paths[i] != want[i] {
			t.Errorf("path %d = %q, want %q", i, paths[i], want[i])
		}
	}
}

func TestClusterHealthAndProcess(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			_ = json.NewEncoder(w).Encode(api.Health{OK: true, Role: "coordinator"})
		case "/v1/cluster":
			_ = json.NewEncoder(w).Encode(api.ClusterInfo{Coordinator: "http://x", Nodes: []api.Node{{Name: "n1"}}})
		case "/v1/processes":
			_ = json.NewEncoder(w).Encode([]api.Process{{PID: 1000}})
		default:
			_ = json.NewEncoder(w).Encode(api.Process{PID: 7, Node: "n1"})
		}
	})
	c := New(srv.URL, "t", nil)
	if h, err := c.Health(context.Background()); err != nil || !h.OK {
		t.Fatalf("health = %+v, err %v", h, err)
	}
	if info, err := c.Cluster(context.Background()); err != nil || len(info.Nodes) != 1 {
		t.Fatalf("cluster = %+v, err %v", info, err)
	}
	if procs, err := c.Processes(context.Background()); err != nil || len(procs) != 1 {
		t.Fatalf("processes = %+v, err %v", procs, err)
	}
	if p, err := c.Process(context.Background(), 7); err != nil || p.PID != 7 {
		t.Fatalf("process = %+v, err %v", p, err)
	}
}

func TestFollowSurvivesACoordinatorRestart(t *testing.T) {
	rec := func(s string) []api.LogRecord { return []api.LogRecord{{Stream: api.StreamStdout, Data: []byte(s)}} }
	n := 0
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		n++
		from := r.URL.Query().Get("from")
		answer := func(page api.LogPage) { _ = json.NewEncoder(w).Encode(page) }
		switch {
		case n == 1:
			answer(api.LogPage{Epoch: "a", Records: rec("one "), Next: 1})
		case n == 2: // the new coordinator does not know the process yet
			w.WriteHeader(http.StatusNotFound)
		case from == "1":
			answer(api.LogPage{Epoch: "b", From: 1, Next: 1})
		case from == "0":
			answer(api.LogPage{Epoch: "b", Records: rec("two"), Next: 1, Done: true, ExitCode: 3})
		}
	})
	var out string
	page, err := New(srv.URL, "", nil).Follow(context.Background(), 1001, func(recs []api.LogRecord) {
		for _, r := range recs {
			out += string(r.Data)
		}
	})
	if err != nil || page.ExitCode != 3 || out != "one two" {
		t.Errorf("follow = %+v, %v, output %q", page, err, out)
	}
}

func TestFollowStopsAtAnUnknownPID(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) })
	if _, err := New(srv.URL, "", nil).Follow(context.Background(), 1, func([]api.LogRecord) {}); err == nil {
		t.Error("an unknown pid was followed")
	}
}

func TestFollowGivesUpOnADeadConnection(t *testing.T) {
	old := followCall
	followCall = 50 * time.Millisecond
	defer func() { followCall = old }()
	n := 0
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		n++
		if n == 2 {
			<-r.Context().Done() // no answer
			return
		}
		_ = json.NewEncoder(w).Encode(api.LogPage{Epoch: "a", Done: n == 3, ExitCode: 4})
	})
	page, err := New(srv.URL, "", nil).Follow(context.Background(), 1001, func([]api.LogRecord) {})
	if err != nil || page.ExitCode != 4 {
		t.Errorf("follow = %+v, %v", page, err)
	}
}
