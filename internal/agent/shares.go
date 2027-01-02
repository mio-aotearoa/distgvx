package agent

import (
	"net/url"
	"os"
	"path/filepath"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// gvxMetaNames are the files that gvx hostfs keeps in a metadata directory.
var gvxMetaNames = []string{".gvx_meta", ".gvx_meta.lock"}

// shareMetaDirs creates the gvx metadata directory of every read-write share.
// gvx refuses two host directories with one metadata directory, so each share
// has a subdirectory of base. Its name is the escaped path, which is unique.
func shareMetaDirs(base string, shares []api.Share) (map[string]string, error) {
	dirs := make(map[string]string)
	for _, sh := range shares {
		if sh.Mode == "ro" {
			continue
		}
		dir := filepath.Join(base, url.PathEscape(sh.Path))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		dirs[sh.Path] = dir
	}
	if len(dirs) != 1 {
		return dirs, nil
	}
	// Older versions kept the metadata of a single share in base itself.
	for _, dir := range dirs {
		for _, name := range gvxMetaNames {
			old, moved := filepath.Join(base, name), filepath.Join(dir, name)
			if _, err := os.Lstat(moved); err == nil {
				continue
			}
			if err := os.Rename(old, moved); err != nil && !os.IsNotExist(err) {
				return nil, err
			}
		}
	}
	return dirs, nil
}
