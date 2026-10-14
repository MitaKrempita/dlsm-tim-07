//go:build unix

// Owner: Fića.

package harness

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

// lockHeld reports whether another open file holds an exclusive flock on
// path. A missing LOCK file is not held. The file is opened read-only and
// never created, so the probe changes nothing on disk.
func lockHeld(path string) (bool, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	fd := int(f.Fd())
	err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return false, syscall.Flock(fd, syscall.LOCK_UN)
}
