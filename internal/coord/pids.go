package coord

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Cluster PIDs go around in this range, as PIDs do on one machine. The low end
// keeps clear of the sandbox's own first processes. The high end is the gVisor
// limit (TasksLimit): a higher number could not be the PID in the sandbox.
const (
	minPID = 1001
	maxPID = 1<<16 - 1
	// pidBlock is how many PIDs one write of the PID file covers.
	pidBlock = 256
)

// pidAllocator hands out cluster PIDs. With a file it goes on after a restart
// where it stopped, so a new process does not get the PID of one that still
// runs on a node that has not registered again yet.
type pidAllocator struct {
	next int32
	file string
	left int // numbers that the file already covers
}

// PersistPIDs keeps the PID counter in file.
func (s *Store) PersistPIDs(file string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(file)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return err
	default:
		n, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 32)
		if err != nil || n < minPID || n > maxPID {
			return fmt.Errorf("%s does not hold a pid", file)
		}
		s.pids.next = int32(n)
	}
	s.pids.file = file
	return s.pids.reserve()
}

// alloc returns the next PID that is not used.
func (a *pidAllocator) alloc(used func(int32) bool) (int32, error) {
	for range maxPID - minPID + 1 {
		if a.file != "" && a.left == 0 {
			if err := a.reserve(); err != nil {
				return 0, fmt.Errorf("save the pid counter: %w", err)
			}
		}
		pid := a.next
		a.next = advance(pid, 1)
		a.left--
		if !used(pid) {
			return pid, nil
		}
	}
	return 0, errors.New("no free pid")
}

// skipTo continues above pid. Without a file this is how a restarted
// coordinator stays clear of the processes of the old one.
func (a *pidAllocator) skipTo(pid int32) {
	if a.file == "" && pid >= a.next && pid <= maxPID {
		a.next = advance(pid, 1)
	}
}

// reserve writes the number after the next block. A restart can skip up to one
// block, but never repeats a number.
func (a *pidAllocator) reserve() error {
	tmp := a.file + ".tmp"
	if err := os.MkdirAll(filepath.Dir(a.file), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(tmp, fmt.Appendln(nil, advance(a.next, pidBlock)), 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, a.file); err != nil {
		return err
	}
	a.left = pidBlock
	return nil
}

func advance(pid, n int32) int32 {
	return minPID + (pid-minPID+n)%(maxPID-minPID+1)
}
