package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

type recordingSink struct {
	mu     sync.Mutex
	stream string
	data   []byte
	exit   chan exitInfo
}

type exitInfo struct {
	code int
	sig  int32
	err  string
}

func newRecordingSink() *recordingSink {
	return &recordingSink{exit: make(chan exitInfo, 1)}
}

func (s *recordingSink) Log(stream string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream != "" && s.stream != stream {
		s.stream = "mixed"
	} else {
		s.stream = stream
	}
	s.data = append(s.data, data...)
}

func (s *recordingSink) Exit(code int, sig int32, errText string) {
	select {
	case s.exit <- exitInfo{code: code, sig: sig, err: errText}:
	default:
	}
}

func (s *recordingSink) output() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(s.data)
}

func (s *recordingSink) waitExit(t *testing.T) exitInfo {
	t.Helper()
	select {
	case e := <-s.exit:
		return e
	case <-time.After(10 * time.Second):
		t.Fatal("the process did not report an exit")
		return exitInfo{}
	}
}

func TestHostRuntimeOutputAndExitCode(t *testing.T) {
	rt := NewHostRuntime()
	defer rt.Close()
	sink := newRecordingSink()
	pid, err := rt.Start(context.Background(), ExecSpec{
		Argv: []string{"/bin/sh", "-c", "echo out; echo err >&2; exit 3"},
		Env:  []string{"PATH=/usr/bin:/bin"},
	}, sink)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if pid <= 0 {
		t.Fatalf("pid = %d", pid)
	}
	ex := sink.waitExit(t)
	if ex.code != 3 || ex.sig != 0 {
		t.Fatalf("exit = %+v, want code 3", ex)
	}
	out := sink.output()
	if !strings.Contains(out, "out") || !strings.Contains(out, "err") {
		t.Errorf("output = %q, want both streams", out)
	}
	if id, backend := rt.Info(); id != "" || backend != "host" {
		t.Errorf("info = %q %q", id, backend)
	}
}

func TestHostRuntimeSignal(t *testing.T) {
	rt := NewHostRuntime()
	defer rt.Close()
	sink := newRecordingSink()
	pid, err := rt.Start(context.Background(), ExecSpec{
		Argv: []string{"/bin/sh", "-c", "while :; do :; done"},
		Env:  []string{"PATH=/usr/bin:/bin"},
	}, sink)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := rt.Signal(pid, "SIGTERM"); err != nil {
		t.Fatalf("signal: %v", err)
	}
	ex := sink.waitExit(t)
	if ex.sig != int32(syscall.SIGTERM) || ex.code != 128+int(syscall.SIGTERM) {
		t.Fatalf("exit = %+v, want SIGTERM", ex)
	}
}

func TestHostRuntimeStdin(t *testing.T) {
	rt := NewHostRuntime()
	defer rt.Close()
	sink := newRecordingSink()
	if _, err := rt.Start(context.Background(), ExecSpec{
		Argv:  []string{"/bin/sh", "-c", `while IFS= read -r line; do echo "$line"; done`},
		Env:   []string{"PATH=/usr/bin:/bin"},
		Stdin: []byte("piped input\n"),
	}, sink); err != nil {
		t.Fatalf("start: %v", err)
	}
	if ex := sink.waitExit(t); ex.code != 0 {
		t.Fatalf("exit = %+v", ex)
	}
	if got := sink.output(); got != "piped input\n" {
		t.Fatalf("output = %q, want the piped input echoed back", got)
	}
}

func TestHostRuntimeRejectsBadInput(t *testing.T) {
	rt := NewHostRuntime()
	defer rt.Close()
	if _, err := rt.Start(context.Background(), ExecSpec{}, newRecordingSink()); err == nil {
		t.Error("empty argv was accepted")
	}
	if _, err := rt.Start(context.Background(), ExecSpec{Argv: []string{"/no/such/program"}},
		newRecordingSink()); err == nil {
		t.Error("a missing program was accepted")
	}
	if err := rt.Signal(1, "SIGNOPE"); err == nil {
		t.Error("an unknown signal was accepted")
	}
}

func TestCloseKillsRunningProcesses(t *testing.T) {
	rt := NewHostRuntime()
	sink := newRecordingSink()
	if _, err := rt.Start(context.Background(), ExecSpec{
		Argv: []string{"/bin/sh", "-c", "while :; do :; done"},
		Env:  []string{"PATH=/usr/bin:/bin"},
	}, sink); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := rt.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if ex := sink.waitExit(t); ex.sig == 0 {
		t.Fatalf("process exited without a signal: %+v", ex)
	}
}

func TestHasEnvKey(t *testing.T) {
	env := []string{"PATH=/bin", "DISTGVX_PID=1001"}
	if !hasEnvKey(env, "PATH") {
		t.Error("PATH not found")
	}
	if hasEnvKey(env, "HOME") {
		t.Error("HOME found")
	}
	if hasEnvKey(env, "PAT") {
		t.Error("a prefix matched as a full key")
	}
}

func TestSignalByName(t *testing.T) {
	cases := map[string]syscall.Signal{
		"SIGTERM":   syscall.SIGTERM,
		"TERM":      syscall.SIGTERM,
		"term":      syscall.SIGTERM,
		" sigkill ": syscall.SIGKILL,
		"9":         syscall.SIGKILL,
		"15":        syscall.SIGTERM,
	}
	for name, want := range cases {
		got, ok := signalByName(name)
		if !ok || got != want {
			t.Errorf("signalByName(%q) = %v %v, want %v", name, got, ok, want)
		}
	}
	for _, name := range []string{"", "SIGNOPE", "0", "65", "-1"} {
		if _, ok := signalByName(name); ok {
			t.Errorf("signalByName(%q) was accepted", name)
		}
	}
}

func TestDefaultContainerNameUsed(t *testing.T) {
	if api.DefaultContainer != "default" {
		t.Fatalf("default container = %q", api.DefaultContainer)
	}
}

func TestHostRuntimeSignalsOnlyItsChildren(t *testing.T) {
	rt := NewHostRuntime()
	defer rt.Close()
	// kill(0) would signal the process group of the agent.
	for _, pid := range []int32{0, -1, 1} {
		if err := rt.Signal(pid, "SIGCONT"); err == nil {
			t.Errorf("signal to pid %d was accepted", pid)
		}
	}
}

func TestSignalNumberMustBeANumber(t *testing.T) {
	if _, ok := signalByName("9abc"); ok {
		t.Error("9abc was accepted as a signal")
	}
}

func TestShareMetaDirs(t *testing.T) {
	base := t.TempDir()
	// An older version kept the metadata of a single share in base.
	if err := os.WriteFile(filepath.Join(base, ".gvx_meta"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	one, err := shareMetaDirs(base, []api.Share{{Path: "/nix", Mode: "ro"}, {Path: "/home", Mode: "rw"}})
	if err != nil || len(one) != 1 {
		t.Fatalf("one share = %v, %v", one, err)
	}
	if raw, err := os.ReadFile(filepath.Join(one["/home"], ".gvx_meta")); err != nil || string(raw) != "old" {
		t.Errorf("old metadata = %q, %v", raw, err)
	}
	two, err := shareMetaDirs(base, []api.Share{{Path: "/home", Mode: "rw"}, {Path: "/a/b", Mode: "rw"}, {Path: "/a-b", Mode: "rw"}})
	if err != nil || two["/home"] != one["/home"] || two["/a/b"] == two["/a-b"] {
		t.Errorf("three shares = %v, %v", two, err)
	}
	for _, dir := range two {
		if fi, err := os.Stat(dir); err != nil || !fi.IsDir() || filepath.Dir(dir) != base {
			t.Errorf("directory %q: %v", dir, err)
		}
	}
}

func TestSandboxName(t *testing.T) {
	for in, want := range map[string]string{
		"n1-default":            "n1-default",
		"my_box.lan-a b":        "my-box.lan-a-b",
		"-x-y":                  "x-y",
		strings.Repeat("a", 99): strings.Repeat("a", 64),
	} {
		if got := sandboxName(in); got != want {
			t.Errorf("sandboxName(%q) = %q, want %q", in, got, want)
		}
	}
}
