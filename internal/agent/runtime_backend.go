package agent

import "runtime"

// backendOrder lists the sandbox backends to try for a -backend value. "auto"
// uses the platform defaults: on Linux KVM first and then systrap (KVM is
// faster and needs /dev/kvm, while systrap needs no device); on macOS only hvf
// (Apple Hypervisor.framework). A named backend is the only choice.
func backendOrder(name string) []string {
	switch name {
	case "", "auto":
		if runtime.GOOS == "darwin" {
			return []string{"hvf"}
		}
		return []string{"kvm", "systrap"}
	}
	return []string{name}
}
