//go:build unix

package harness

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestLockProbeSeesForeignHolder(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir)
	if err := checkIdle(dir); err != nil {
		t.Fatalf("no LOCK file: %v", err)
	}
	lock, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := checkIdle(dir); err != nil {
		t.Fatalf("unlocked LOCK file: %v", err)
	}
	// A separate open file description conflicts like another process.
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if _, err := PatchByte(dir, "node.json", 0, 'x'); !errors.Is(err, ErrDirBusy) {
		t.Fatalf("patch under a held LOCK = %v", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err := checkIdle(dir); err != nil {
		t.Fatalf("after unlock: %v", err)
	}
}
