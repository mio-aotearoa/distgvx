package agent

import (
	"runtime"
	"testing"
)

func TestBackendOrder(t *testing.T) {
	auto := []string{"kvm", "systrap"}
	if runtime.GOOS == "darwin" {
		auto = []string{"hvf"}
	}
	cases := []struct {
		name string
		want []string
	}{
		{"", auto},
		{"auto", auto},
		{"hvf", []string{"hvf"}},
		{"kvm", []string{"kvm"}},
		{"systrap", []string{"systrap"}},
	}
	for _, c := range cases {
		got := backendOrder(c.name)
		if len(got) != len(c.want) {
			t.Fatalf("backendOrder(%q) = %v, want %v", c.name, got, c.want)
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Fatalf("backendOrder(%q) = %v, want %v", c.name, got, c.want)
			}
		}
	}
}
