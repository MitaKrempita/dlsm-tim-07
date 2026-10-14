// Owner: Fića.
//
// busy.go answers "does a database process hold this directory?" before a
// clone or an offline byte edit (spec File 01 §25.2, spec §29: change bytes
// only after the process is stopped). Two independent checks:
//
//   - the harness's own registry: a directory is busy from the start of a
//     child process until the harness has reaped it;
//   - a probe of <dir>/LOCK: if another process holds the flock that every
//     dlsm start takes (spec §14.1), the directory is busy even if this
//     harness did not start that process.
//
// The probe takes the lock for an instant and releases it. It must not run
// while a dlsm start over the same directory is expected to succeed.

package harness

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
)

// ErrDirBusy is returned when a database process holds the directory.
var ErrDirBusy = errors.New("harness: a database process holds the directory")

var busyDirs = struct {
	sync.Mutex
	count map[string]int
}{count: map[string]int{}}

// markBusy registers dir as held by a process and returns its release.
// Two processes over one directory (MDL-002) are counted separately.
func markBusy(dir string) (release func()) {
	dir = filepath.Clean(dir)
	busyDirs.Lock()
	busyDirs.count[dir]++
	busyDirs.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			busyDirs.Lock()
			defer busyDirs.Unlock()
			if busyDirs.count[dir]--; busyDirs.count[dir] <= 0 {
				delete(busyDirs.count, dir)
			}
		})
	}
}

// checkIdle fails with ErrDirBusy if a process holds dir, a directory
// inside it, or a directory that contains it.
func checkIdle(dir string) error {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	busyDirs.Lock()
	for held := range busyDirs.count {
		if within(abs, held) || within(held, abs) {
			busyDirs.Unlock()
			return fmt.Errorf("%w: %s", ErrDirBusy, held)
		}
	}
	busyDirs.Unlock()
	held, err := lockHeld(filepath.Join(abs, "LOCK"))
	if err != nil {
		return fmt.Errorf("harness: probe LOCK: %w", err)
	}
	if held {
		return fmt.Errorf("%w: LOCK of %s is held", ErrDirBusy, abs)
	}
	return nil
}

// within reports whether path is dir or inside it.
func within(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// freePorts returns two distinct free TCP ports on the loopback interface.
// Another process could take a port before dlsm binds it; dlsm then exits
// and the wait reports that exit instead of timing out.
func freePorts() (public, admin int, err error) {
	l1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, 0, err
	}
	defer l1.Close()
	l2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, 0, err
	}
	defer l2.Close()
	return l1.Addr().(*net.TCPAddr).Port, l2.Addr().(*net.TCPAddr).Port, nil
}
