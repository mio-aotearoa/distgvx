//go:build !((linux && (amd64 || arm64)) || (darwin && arm64))

package agent

import (
	"context"
	"fmt"
	"runtime"
)

// NewGvxRuntime reports that gvx has no sandbox backend for this host. The
// coordinator, the CLI and the host runtime still work.
func NewGvxRuntime(ctx context.Context, cfg SandboxConfig) (Runtime, error) {
	return nil, fmt.Errorf("no gvx sandbox backend for %s/%s; use -runtime=host (no isolation)", runtime.GOOS, runtime.GOARCH)
}
