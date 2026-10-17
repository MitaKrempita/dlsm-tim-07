package fsio

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// These tests share the package-level hook, so none of them is parallel.

func writeFile(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// setHook installs h for one test and removes it afterwards.
func setHook(t *testing.T, h Hook) {
	t.Helper()
	SetHook(h)
	t.Cleanup(func() { SetHook(nil) })
}

func TestWriteSyncReadBack(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "f")
	f, err := CreateExclusive(path)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte{0x00, 0xff, 'a', '\n', 0x80}
	n, err := WriteFull(ctx, f, data, "")
	if err != nil || n != len(data) {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if err := Sync(ctx, f, ""); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, path); !bytes.Equal(got, data) {
		t.Fatalf("read back %x, want %x", got, data)
	}
}

func TestCreateExclusiveRefusesExisting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	writeFile(t, path, []byte("old"))
	if _, err := CreateExclusive(path); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("err = %v, want fs.ErrExist", err)
	}
	if got := readFile(t, path); string(got) != "old" {
		t.Fatalf("existing file changed: %q", got)
	}
}

func TestSyncDir(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "f"), []byte("x"))
	if err := SyncDir(context.Background(), dir, ""); err != nil {
		t.Fatal(err)
	}
	if err := SyncDir(context.Background(), filepath.Join(dir, "missing"), ""); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing dir: err = %v", err)
	}
}

func TestRenameNoReplace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tmp, final := filepath.Join(dir, "tmp"), filepath.Join(dir, "final")
	writeFile(t, tmp, []byte("new"))

	if err := RenameNoReplace(ctx, tmp, final, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(tmp); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("source still exists: %v", err)
	}
	if got := readFile(t, final); string(got) != "new" {
		t.Fatalf("final = %q", got)
	}
}

func TestRenameNoReplaceRefusesExistingTarget(t *testing.T) {
	dir := t.TempDir()
	tmp, final := filepath.Join(dir, "tmp"), filepath.Join(dir, "final")
	writeFile(t, tmp, []byte("new"))
	writeFile(t, final, []byte("old"))

	err := RenameNoReplace(context.Background(), tmp, final, "")
	if !errors.Is(err, fs.ErrExist) {
		t.Fatalf("err = %v, want fs.ErrExist", err)
	}
	if got := readFile(t, final); string(got) != "old" {
		t.Fatalf("target overwritten: %q", got)
	}
	if got := readFile(t, tmp); string(got) != "new" {
		t.Fatalf("source changed: %q", got)
	}
}

func TestRenameReplaceOverwrites(t *testing.T) {
	dir := t.TempDir()
	tmp, final := filepath.Join(dir, "MANIFEST.tmp"), filepath.Join(dir, "MANIFEST.json")
	writeFile(t, tmp, []byte("new"))
	writeFile(t, final, []byte("old"))
	if err := RenameReplace(context.Background(), tmp, final, ""); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, final); string(got) != "new" {
		t.Fatalf("final = %q", got)
	}
}

func TestTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	writeFile(t, path, []byte("0123456789"))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := Truncate(context.Background(), f, 4, ""); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, path); string(got) != "0123" {
		t.Fatalf("after truncate = %q", got)
	}
}

func TestRemove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	writeFile(t, path, []byte("x"))
	if err := Remove(context.Background(), path, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("file still exists: %v", err)
	}
}

// TestMkdir checks that Mkdir creates exactly one level: an existing
// directory is fs.ErrExist (first initialization may resume after it,
// spec §14.2) and a missing parent is fs.ErrNotExist, never created the
// way os.MkdirAll would (CLAUDE.md §10-G9).
func TestMkdir(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "lsm")
	if err := Mkdir(ctx, dir, ""); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Lstat(dir); err != nil || !st.IsDir() {
		t.Fatalf("not a directory: %v", err)
	}
	if err := Mkdir(ctx, dir, ""); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("existing: err = %v, want fs.ErrExist", err)
	}
	deep := filepath.Join(t.TempDir(), "missing", "wal")
	if err := Mkdir(ctx, deep, ""); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing parent: err = %v, want fs.ErrNotExist", err)
	}
	if _, err := os.Lstat(filepath.Dir(deep)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("parent was created: %v", err)
	}
}

// guardedOp runs one guarded operation with failpoint fp on fresh files
// in dir. It returns the operation's error and a check that reports
// whether the operation's real effect is visible on disk; the check is
// nil for Sync and SyncDir, which have no visible effect.
type guardedOp struct {
	name string
	run  func(t *testing.T, dir, fp string) (happened func() bool, err error)
}

var guardedOps = []guardedOp{
	{"WriteFull", func(t *testing.T, dir, fp string) (func() bool, error) {
		path := filepath.Join(dir, "w")
		f, err := CreateExclusive(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		n, err := WriteFull(context.Background(), f, []byte("data"), fp)
		if err != nil && n != 0 {
			t.Fatalf("injected write reported n=%d", n)
		}
		return func() bool { return len(readFile(t, path)) > 0 }, err
	}},
	{"Sync", func(t *testing.T, dir, fp string) (func() bool, error) {
		f, err := CreateExclusive(filepath.Join(dir, "s"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		// A sync has no visible effect; the hook error is the evidence.
		return nil, Sync(context.Background(), f, fp)
	}},
	{"SyncDir", func(t *testing.T, dir, fp string) (func() bool, error) {
		return nil, SyncDir(context.Background(), dir, fp)
	}},
	{"RenameNoReplace", func(t *testing.T, dir, fp string) (func() bool, error) {
		tmp, final := filepath.Join(dir, "a.tmp"), filepath.Join(dir, "a")
		writeFile(t, tmp, []byte("x"))
		err := RenameNoReplace(context.Background(), tmp, final, fp)
		return func() bool { _, e := os.Lstat(final); return e == nil }, err
	}},
	{"RenameReplace", func(t *testing.T, dir, fp string) (func() bool, error) {
		tmp, final := filepath.Join(dir, "m.tmp"), filepath.Join(dir, "m")
		writeFile(t, tmp, []byte("new"))
		writeFile(t, final, []byte("old"))
		err := RenameReplace(context.Background(), tmp, final, fp)
		return func() bool { return string(readFile(t, final)) == "new" }, err
	}},
	{"Truncate", func(t *testing.T, dir, fp string) (func() bool, error) {
		path := filepath.Join(dir, "t")
		writeFile(t, path, []byte("0123"))
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		err = Truncate(context.Background(), f, 1, fp)
		return func() bool { return len(readFile(t, path)) == 1 }, err
	}},
	{"Mkdir", func(t *testing.T, dir, fp string) (func() bool, error) {
		path := filepath.Join(dir, "d")
		err := Mkdir(context.Background(), path, fp)
		return func() bool { _, e := os.Lstat(path); return e == nil }, err
	}},
	{"Remove", func(t *testing.T, dir, fp string) (func() bool, error) {
		path := filepath.Join(dir, "r")
		writeFile(t, path, []byte("x"))
		err := Remove(context.Background(), path, fp)
		return func() bool { _, e := os.Lstat(path); return errors.Is(e, fs.ErrNotExist) }, err
	}},
}

// TestInjectedFailureSkipsOperation checks the IO_ERROR contract: the
// hook's error is returned as a *fs.PathError, it is recognizable as
// injected, and the real operation did not run.
func TestInjectedFailureSkipsOperation(t *testing.T) {
	cause := errors.New("armed IO_ERROR")
	setHook(t, func(context.Context, string) error { return cause })
	for _, op := range guardedOps {
		t.Run(op.name, func(t *testing.T) {
			happened, err := op.run(t, t.TempDir(), "test.failpoint")
			if !errors.Is(err, ErrInjected) || !errors.Is(err, cause) {
				t.Fatalf("err = %v, want injected failure wrapping the hook error", err)
			}
			var pe *fs.PathError
			if !errors.As(err, &pe) {
				t.Fatalf("err %T is not a *fs.PathError", err)
			}
			if happened != nil && happened() {
				t.Fatal("operation ran despite injected failure")
			}
		})
	}
}

// TestHookReceivesFailpointName checks that each operation reports
// exactly the failpoint it was given, and that "" skips the hook.
func TestHookReceivesFailpointName(t *testing.T) {
	var seen []string
	setHook(t, func(_ context.Context, fp string) error {
		seen = append(seen, fp)
		return nil
	})
	for _, op := range guardedOps {
		t.Run(op.name, func(t *testing.T) {
			seen = nil
			if _, err := op.run(t, t.TempDir(), "x."+op.name); err != nil {
				t.Fatal(err)
			}
			if len(seen) != 1 || seen[0] != "x."+op.name {
				t.Fatalf("hook saw %q", seen)
			}
			seen = nil
			if _, err := op.run(t, t.TempDir(), ""); err != nil {
				t.Fatal(err)
			}
			if len(seen) != 0 {
				t.Fatalf("empty failpoint called hook with %q", seen)
			}
		})
	}
}

// TestNoHookRunsOperation checks that without a hook every operation
// does its real work even when a failpoint name is given.
func TestNoHookRunsOperation(t *testing.T) {
	SetHook(nil)
	for _, op := range guardedOps {
		t.Run(op.name, func(t *testing.T) {
			happened, err := op.run(t, t.TempDir(), "named.but.unarmed")
			if err != nil {
				t.Fatal(err)
			}
			if happened != nil && !happened() {
				t.Fatal("operation had no effect")
			}
		})
	}
}
