package api

import (
	"encoding/json"
	"testing"
)

func TestProcessDone(t *testing.T) {
	for _, state := range []string{StateExited, StateKilled, StateFailed} {
		if !(Process{State: state}).Done() {
			t.Errorf("state %q is not done", state)
		}
	}
	for _, state := range []string{StatePending, StateRunning, ""} {
		if (Process{State: state}).Done() {
			t.Errorf("state %q is done", state)
		}
	}
}

func TestDefaultContainer(t *testing.T) {
	if DefaultContainer == "" {
		t.Fatal("the default container name is empty")
	}
}

func TestProcessJSONRoundTrip(t *testing.T) {
	sig := int32(15)
	raw, err := json.Marshal(Process{PID: 1012, Node: "n1", Container: "extra", State: StateKilled, Signal: sig})
	if err != nil {
		t.Fatal(err)
	}
	var got Process
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.PID != 1012 || got.Container != "extra" || got.Signal != sig || got.State != StateKilled {
		t.Fatalf("round trip = %+v", got)
	}
}

func TestStartRequestContainer(t *testing.T) {
	var req StartRequest
	if err := json.Unmarshal([]byte(`{"argv":["/bin/true"],"container":"extra","node":"n1"}`), &req); err != nil {
		t.Fatal(err)
	}
	if req.Container != "extra" || req.Node != "n1" {
		t.Fatalf("request = %+v", req)
	}
}

func TestLogRecordDataIsBase64(t *testing.T) {
	raw, err := json.Marshal(LogRecord{Stream: StreamStdout, Data: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `{"stream":"stdout","data":"aGk="}` {
		t.Fatalf("json = %s", raw)
	}
}

func TestTokenHeaderName(t *testing.T) {
	if TokenHeader != "X-Distgvx-Token" {
		t.Fatalf("token header = %q", TokenHeader)
	}
}
