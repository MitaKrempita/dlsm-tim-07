// Owner: Paja.
//
// fsio.go is the only place in the project that changes files on disk:
// create, write, sync, directory sync, mkdir, rename with and without
// replace, truncate and remove. The one exception is opening LOCK at
// every start (see DESIGN.md): LOCK outlives the process, so it is never
// opened with CreateExclusive (spec §14.1).
//
// Each guarded operation takes the name of the failpoint that sits
// immediately before it ("" for none). The hook runs first; if it
// returns an error (IO_ERROR), the real operation is skipped and the
// caller gets a *fs.PathError wrapping ErrInjected (a real rename
// failure is an *os.LinkError). Callers of an operation with an IO_ERROR
// mapping (spec §26.1) therefore branch only on err != nil, never on the
// error type, so IO_ERROR takes the same branch as a real disk failure
// (spec §26.4); DESIGN.md lists the fs.ErrNotExist and fs.ErrExist
// checks allowed for other calls. PAUSE and CRASH happen inside the
// hook. Counters are kept by callers, which know what a write means;
// fsio returns exact byte counts so they can.
//
// Errors contain absolute paths. They belong in logs, never in an HTTP
// response.

package fsio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sync/atomic"
)

// ErrInjected marks a failure injected by a failpoint. It exists for logs
// and tests only; production code must not branch on it (spec §26.4).
var ErrInjected = errors.New("fsio: injected failure")

// Hook is called before a guarded storage operation with the name of its
// failpoint. A non-nil error becomes that operation's failure and the
// operation is not performed. PAUSE and CRASH happen inside the hook.
type Hook func(ctx context.Context, failpoint string) error

var hook atomic.Pointer[Hook]

// SetHook installs the failpoint hook, normally failpoint.Hit, once at
// startup before any storage operation. A nil hook disables injection.
func SetHook(h Hook) {
	if h == nil {
		hook.Store(nil)
		return
	}
	hook.Store(&h)
}

// hit runs the hook for failpoint fp, if any, and returns an injected
// failure as a *fs.PathError for op on path that wraps ErrInjected.
func hit(ctx context.Context, op, path, fp string) error {
	if fp == "" {
		return nil
	}
	h := hook.Load()
	if h == nil {
		return nil
	}
	if err := (*h)(ctx, fp); err != nil {
		return &fs.PathError{Op: op, Path: path, Err: fmt.Errorf("%w at %s: %w", ErrInjected, fp, err)}
	}
	return nil
}

// CreateExclusive creates a new file for reading and writing. It fails if
// path already exists, so a leftover temporary file is never reused.
func CreateExclusive(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
}

// WriteFull writes all of b to f in one call. n is the number of bytes
// the file actually accepted, also when err != nil, so callers can count
// partial writes (spec §24, walBytesWritten). os.File.Write already
// retries until every byte is written or an error occurs.
func WriteFull(ctx context.Context, f *os.File, b []byte, fp string) (n int, err error) {
	if err := hit(ctx, "write", f.Name(), fp); err != nil {
		return 0, err
	}
	n, err = f.Write(b)
	if err == nil && n != len(b) {
		err = &fs.PathError{Op: "write", Path: f.Name(), Err: io.ErrShortWrite}
	}
	return n, err
}

// Sync forces the contents of f to stable storage. A failed Sync is final
// for the caller: what reached the disk is unknown, and a retry can
// report success falsely (CLAUDE.md §10-A7).
func Sync(ctx context.Context, f *os.File, fp string) error {
	if err := hit(ctx, "sync", f.Name(), fp); err != nil {
		return err
	}
	return f.Sync()
}

// SyncDir forces the directory dir to stable storage. A create, rename or
// remove inside dir is durable only after this returns nil.
func SyncDir(ctx context.Context, dir, fp string) error {
	if err := hit(ctx, "syncdir", dir, fp); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return err
	}
	return d.Close()
}

// Mkdir creates the single directory path. It never creates parents
// (unlike os.MkdirAll): after node.json is published a missing directory
// is FAILED, never silently recreated (spec §14.2, CLAUDE.md §10-G9). An
// existing path fails with an error matching fs.ErrExist, which first
// initialization may accept when it resumes. The caller syncs the parent
// directory afterwards.
func Mkdir(ctx context.Context, path, fp string) error {
	if err := hit(ctx, "mkdir", path, fp); err != nil {
		return err
	}
	return os.Mkdir(path, 0o755)
}

// RenameNoReplace renames oldpath to newpath and fails if newpath already
// exists. It is for SSTables and WAL segments, whose final name must never
// be overwritten (spec §16.1). The check and the rename are two steps;
// that is safe because the LOCK file guarantees one owning process and
// maintenance is serialized (see DESIGN.md).
func RenameNoReplace(ctx context.Context, oldpath, newpath, fp string) error {
	if err := hit(ctx, "rename", newpath, fp); err != nil {
		return err
	}
	if _, err := os.Lstat(newpath); err == nil {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Rename(oldpath, newpath)
}

// RenameReplace atomically renames oldpath to newpath, replacing newpath
// if it exists. Only MANIFEST.json is published this way.
func RenameReplace(ctx context.Context, oldpath, newpath, fp string) error {
	if err := hit(ctx, "rename", newpath, fp); err != nil {
		return err
	}
	return os.Rename(oldpath, newpath)
}

// Truncate cuts f to size bytes. The caller syncs f afterwards.
func Truncate(ctx context.Context, f *os.File, size int64, fp string) error {
	if err := hit(ctx, "truncate", f.Name(), fp); err != nil {
		return err
	}
	return f.Truncate(size)
}

// Remove deletes the file at path. The caller syncs the parent directory
// afterwards.
func Remove(ctx context.Context, path, fp string) error {
	if err := hit(ctx, "remove", path, fp); err != nil {
		return err
	}
	return os.Remove(path)
}
