package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gfire-sigs/distgvx/internal/api"
)

func testServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func TestNewAddsSchemeAndTrimsSlash(t *testing.T) {
	c := New("127.0.0.1:7777/", "tok")
	if c.Base != "http://127.0.0.1:7777" {
		t.Fatalf("base = %q", c.Base)
	}
	if New("https://example.test", "").Base != "https://example.test" {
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
	c := New(srv.URL, "secret")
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
	c := New(srv.URL, "")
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
	c := New(srv.URL, "")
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
	c := New(srv.URL, "t")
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
	c := New(srv.URL, "t")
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
