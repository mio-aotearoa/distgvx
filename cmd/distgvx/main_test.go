package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestServeToken(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	first, err := serveToken("", file)
	if err != nil || len(first) != 48 {
		t.Fatalf("generated token = %q, %v", first, err)
	}
	if fi, err := os.Stat(file); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("token file = %v, %v", fi, err)
	}
	if again, err := serveToken("", file); err != nil || again != first {
		t.Errorf("token after a restart = %q, %v, want the same", again, err)
	}
	if given, err := serveToken("mine", file); err != nil || given != "mine" {
		t.Errorf("given token = %q, %v", given, err)
	}
	if raw, _ := os.ReadFile(file); string(raw) != "mine\n" {
		t.Errorf("file = %q, want the given token", raw)
	}
}

func TestParseShare(t *testing.T) {
	if sh, err := parseShare("/home/"); err != nil || sh.Path != "/home" || sh.Mode != "rw" {
		t.Errorf("got %+v, %v", sh, err)
	}
	for _, bad := range []string{"home:rw", "/home:rx", ""} {
		if _, err := parseShare(bad); err == nil {
			t.Errorf("share %q was accepted", bad)
		}
	}
}
