package coord

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

func newServer(t *testing.T) (*Store, *httptest.Server) {
	t.Helper()
	st := New("secret")
	srv := httptest.NewServer(Handler(st, "http://127.0.0.1:7777"))
	t.Cleanup(srv.Close)
	return st, srv
}

func request(t *testing.T, srv *httptest.Server, method, path, token string, body any) (*http.Response, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, srv.URL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(api.VersionHeader, strconv.Itoa(api.APIVersion))
	if token != "" {
		req.Header.Set(api.TokenHeader, token)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, raw
}

func TestHealthzIsOpen(t *testing.T) {
	_, srv := newServer(t)
	resp, raw := request(t, srv, "GET", "/healthz", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var h api.Health
	if err := json.Unmarshal(raw, &h); err != nil {
		t.Fatal(err)
	}
	if !h.OK || h.Role != "coordinator" || h.APIVersion != api.APIVersion {
		t.Fatalf("health = %+v", h)
	}
}

func TestAuth(t *testing.T) {
	_, srv := newServer(t)
	for _, tok := range []string{"", "wrong"} {
		resp, _ := request(t, srv, "GET", "/v1/cluster", tok, nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("token %q gave %d, want 401", tok, resp.StatusCode)
		}
	}
	resp, _ := request(t, srv, "GET", "/v1/cluster", "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("good token gave %d", resp.StatusCode)
	}
}

func TestAnotherAPIVersionIsRefused(t *testing.T) {
	_, srv := newServer(t)
	for _, v := range []string{"", "1"} {
		req, err := http.NewRequest("GET", srv.URL+"/v1/cluster", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set(api.TokenHeader, "secret")
		if v != "" {
			req.Header.Set(api.VersionHeader, v)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(raw, []byte("API version")) {
			t.Errorf("version %q gave %d %s", v, resp.StatusCode, raw)
		}
	}
}

func TestHealthzSkipsAuth(t *testing.T) {
	_, srv := newServer(t)
	resp, _ := request(t, srv, "GET", "/healthz", "wrong", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestRegisterNeedsName(t *testing.T) {
	_, srv := newServer(t)
	resp, _ := request(t, srv, "POST", "/v1/nodes", "secret", api.Node{})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	resp, raw := request(t, srv, "POST", "/v1/nodes", "secret", api.Node{Name: "n1", Container: "extra"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var n api.Node
	if err := json.Unmarshal(raw, &n); err != nil {
		t.Fatal(err)
	}
	if n.ID != "n1/extra" || !n.Healthy {
		t.Fatalf("registered node = %+v", n)
	}
}

func TestBadJSON(t *testing.T) {
	_, srv := newServer(t)
	req, _ := http.NewRequest("POST", srv.URL+"/v1/nodes", strings.NewReader("{"))
	req.Header.Set(api.TokenHeader, "secret")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}

	resp, _ = request(t, srv, "POST", "/v1/nodes", "secret", nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty body gave %d, want 400", resp.StatusCode)
	}
}

func TestStartAndInspect(t *testing.T) {
	_, srv := newServer(t)
	registerNode(t, srv)

	resp, raw := request(t, srv, "POST", "/v1/processes", "secret",
		api.StartRequest{Argv: []string{"/bin/echo", "hi"}})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d body %s", resp.StatusCode, raw)
	}
	var p api.Process
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}

	resp, raw = request(t, srv, "GET", "/v1/processes/"+strconv.Itoa(int(p.PID)), "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var got api.Process
	json.Unmarshal(raw, &got)
	if got.PID != p.PID || got.Argv[1] != "hi" {
		t.Fatalf("inspect = %+v", got)
	}

	if resp, _ = request(t, srv, "GET", "/v1/processes/404404", "secret", nil); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown pid gave %d", resp.StatusCode)
	}
	if resp, _ = request(t, srv, "GET", "/v1/processes/abc", "secret", nil); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("bad pid gave %d", resp.StatusCode)
	}

	if resp, _ = request(t, srv, "POST", "/v1/processes", "secret", api.StartRequest{}); resp.StatusCode != http.StatusConflict {
		t.Errorf("empty argv gave %d, want 409", resp.StatusCode)
	}
	if resp, _ = request(t, srv, "POST", "/v1/processes", "secret",
		api.StartRequest{Argv: []string{"/bin/true"}, Node: "nope"}); resp.StatusCode != http.StatusConflict {
		t.Errorf("unknown node gave %d, want 409", resp.StatusCode)
	}
}

func TestListProcesses(t *testing.T) {
	_, srv := newServer(t)
	registerNode(t, srv)
	request(t, srv, "POST", "/v1/processes", "secret", api.StartRequest{Argv: []string{"/bin/true"}})
	request(t, srv, "POST", "/v1/processes", "secret", api.StartRequest{Argv: []string{"/bin/true"}})
	resp, raw := request(t, srv, "GET", "/v1/processes", "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var procs []api.Process
	if err := json.Unmarshal(raw, &procs); err != nil {
		t.Fatal(err)
	}
	if len(procs) != 2 || procs[0].PID >= procs[1].PID {
		t.Fatalf("processes = %+v", procs)
	}
}

func TestJobsLongPoll(t *testing.T) {
	_, srv := newServer(t)
	registerNode(t, srv)

	if resp, _ := request(t, srv, "GET", "/v1/jobs", "secret", nil); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("missing node gave %d, want 400", resp.StatusCode)
	}
	if resp, _ := request(t, srv, "GET", "/v1/jobs?node=nope", "secret", nil); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown node gave %d, want 404", resp.StatusCode)
	}

	start := time.Now()
	resp, _ := request(t, srv, "GET", "/v1/jobs?node=n1/default&wait=100ms", "secret", nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("empty poll gave %d, want 204", resp.StatusCode)
	}
	if time.Since(start) < 90*time.Millisecond {
		t.Error("poll did not wait for the timeout")
	}

	request(t, srv, "POST", "/v1/processes", "secret", api.StartRequest{Argv: []string{"/bin/echo", "x"}})
	resp, raw := request(t, srv, "GET", "/v1/jobs?node=n1/default&wait=1s", "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("poll gave %d", resp.StatusCode)
	}
	var job api.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	if job.Kind != api.JobExec || len(job.Argv) == 0 {
		t.Fatalf("job = %+v", job)
	}
}

func TestLifecycleEndpoints(t *testing.T) {
	st, srv := newServer(t)
	registerNode(t, srv)
	_, raw := request(t, srv, "POST", "/v1/processes", "secret", api.StartRequest{Argv: []string{"/bin/sleep", "1"}})
	var p api.Process
	json.Unmarshal(raw, &p)
	base := "/v1/processes/" + strconv.Itoa(int(p.PID))

	// Drain the exec job, so the next poll can only return the signal job.
	if resp, _ := request(t, srv, "GET", "/v1/jobs?node=n1/default&wait=1s", "secret", nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("exec job poll gave %d", resp.StatusCode)
	}

	if resp, _ := request(t, srv, "POST", base+"/exit?node=n2/default", "secret", api.ExitReport{}); resp.StatusCode != http.StatusConflict {
		t.Errorf("exit report of another node gave %d, want 409", resp.StatusCode)
	}
	if resp, _ := request(t, srv, "POST", base+"/started?node=n1/default", "secret", api.StartedReport{GuestPID: 7}); resp.StatusCode != http.StatusNoContent {
		t.Errorf("started gave %d", resp.StatusCode)
	}
	if got, _ := st.Process(p.PID); got.GuestPID != 7 || got.State != api.StateRunning {
		t.Errorf("after started = %+v", got)
	}

	if resp, _ := request(t, srv, "POST", base+"/signal", "secret", api.SignalRequest{Signal: "SIGTERM"}); resp.StatusCode != http.StatusAccepted {
		t.Errorf("signal gave %d", resp.StatusCode)
	}
	resp, raw := request(t, srv, "GET", "/v1/jobs?node=n1/default&wait=1s", "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("signal job poll gave %d", resp.StatusCode)
	}
	var job api.Job
	json.Unmarshal(raw, &job)
	if job.Kind != api.JobSignal || job.GuestPID != 7 || job.Signal != "SIGTERM" {
		t.Fatalf("signal job = %+v", job)
	}

	if resp, _ := request(t, srv, "POST", base+"/exit", "secret", api.ExitReport{Signal: 15}); resp.StatusCode != http.StatusNoContent {
		t.Errorf("exit gave %d", resp.StatusCode)
	}
	if got, _ := st.Process(p.PID); got.State != api.StateKilled || got.Signal != 15 {
		t.Errorf("after exit = %+v", got)
	}

	if resp, _ := request(t, srv, "POST", "/v1/processes/99999/started", "secret", api.StartedReport{}); resp.StatusCode != http.StatusNotFound {
		t.Errorf("started unknown gave %d", resp.StatusCode)
	}
	if resp, _ := request(t, srv, "POST", "/v1/processes/99999/exit", "secret", api.ExitReport{}); resp.StatusCode != http.StatusNotFound {
		t.Errorf("exit unknown gave %d", resp.StatusCode)
	}
	if resp, _ := request(t, srv, "POST", "/v1/processes/99999/logs", "secret", []api.LogRecord{}); resp.StatusCode != http.StatusNotFound {
		t.Errorf("logs of unknown gave %d, want 404", resp.StatusCode)
	}
}

func TestLogEndpoints(t *testing.T) {
	_, srv := newServer(t)
	registerNode(t, srv)
	_, raw := request(t, srv, "POST", "/v1/processes", "secret", api.StartRequest{Argv: []string{"/bin/true"}})
	var p api.Process
	json.Unmarshal(raw, &p)
	base := "/v1/processes/" + strconv.Itoa(int(p.PID)) + "/logs"

	recs := []api.LogRecord{{Stream: api.StreamStdout, Data: []byte("one")}, {Stream: api.StreamStderr, Data: []byte("two")}}
	if resp, _ := request(t, srv, "POST", base, "secret", recs); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("post logs gave %d", resp.StatusCode)
	}
	resp, raw := request(t, srv, "GET", base+"?from=0", "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get logs gave %d", resp.StatusCode)
	}
	var page api.LogPage
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Records) != 2 || page.Next != 2 || string(page.Records[0].Data) != "one" {
		t.Fatalf("page = %+v", page)
	}

	// A follow request returns at once when records exist.
	resp, _ = request(t, srv, "GET", base+"?from=0&wait=1", "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("follow gave %d", resp.StatusCode)
	}
	if resp, _ = request(t, srv, "GET", base+"?from=abc", "secret", nil); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("bad from gave %d", resp.StatusCode)
	}
	if resp, _ = request(t, srv, "GET", "/v1/processes/99999/logs", "secret", nil); resp.StatusCode != http.StatusNotFound {
		t.Errorf("logs of unknown gave %d", resp.StatusCode)
	}
}

func TestHeartbeatEndpoint(t *testing.T) {
	_, srv := newServer(t)
	registerNode(t, srv)
	if resp, _ := request(t, srv, "POST", "/v1/nodes/heartbeat?node=n1%2Fdefault", "secret", api.Heartbeat{}); resp.StatusCode != http.StatusOK {
		t.Errorf("heartbeat gave %d", resp.StatusCode)
	}
	if resp, _ := request(t, srv, "POST", "/v1/nodes/heartbeat", "secret", api.Heartbeat{}); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("heartbeat without a node gave %d, want 400", resp.StatusCode)
	}
	if resp, _ := request(t, srv, "POST", "/v1/nodes/heartbeat?node=nope", "secret", api.Heartbeat{}); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown heartbeat gave %d", resp.StatusCode)
	}
}

func TestClusterEndpoint(t *testing.T) {
	_, srv := newServer(t)
	registerNode(t, srv)
	resp, raw := request(t, srv, "GET", "/v1/cluster", "secret", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var info api.ClusterInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	if info.Coordinator != "http://127.0.0.1:7777" || len(info.Nodes) != 1 {
		t.Fatalf("cluster = %+v", info)
	}
}

func registerNode(t *testing.T, srv *httptest.Server) {
	t.Helper()
	resp, raw := request(t, srv, "POST", "/v1/nodes", "secret", api.Node{Name: "n1", Container: "default"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register gave %d: %s", resp.StatusCode, raw)
	}
}
