package agent

import "testing"

func TestBackendOrder(t *testing.T) {
	cases := []struct {
		name string
		want []string
	}{
		{"", []string{"kvm", "systrap"}},
		{"auto", []string{"kvm", "systrap"}},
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
