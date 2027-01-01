package agent

import (
	"net/url"
	"path/filepath"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// shareMetaDirs gives every read-write share its gvx metadata directory. gvx
// refuses two host directories with one metadata directory, so several shares
// each get a subdirectory of base. A single share uses base itself.
func shareMetaDirs(base string, shares []api.Share) map[string]string {
	dirs := make(map[string]string)
	for _, sh := range shares {
		if sh.Mode != "ro" {
			// The escaped path is one unique file name.
			dirs[sh.Path] = filepath.Join(base, url.PathEscape(sh.Path))
		}
	}
	if len(dirs) == 1 {
		for path := range dirs {
			dirs[path] = base
		}
	}
	return dirs
}
