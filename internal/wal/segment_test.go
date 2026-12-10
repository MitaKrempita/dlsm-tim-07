package wal

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestTempSegmentFileName(t *testing.T) {
	if got := TempSegmentFileName(7); got != "wal-00000000000000000007.log.tmp" {
		t.Fatalf("got %s", got)
	}
	for _, walSegmentID := range []int64{1, 7, math.MaxInt64} {
		got, ok := ParseTempSegmentFileName(TempSegmentFileName(walSegmentID))
		if !ok || got != walSegmentID {
			t.Fatalf("round trip %d: got %d, ok=%v", walSegmentID, got, ok)
		}
	}
	for _, bad := range []string{
		"wal-00000000000000000007.log", // final name
		"wal-00000000000000000000.log.tmp",
		"wal-0000000000000000007.log.tmp",
		"wal-99999999999999999999.log.tmp",
		"wal-00000000000000000007.tmp",
		"sst-00000000000000000007.sst.tmp",
	} {
		if _, ok := ParseTempSegmentFileName(bad); ok {
			t.Errorf("%s accepted", bad)
		}
	}
}

// lsmDirs returns a fresh lsm/ with empty wal/ and tmp/.
func lsmDirs(t *testing.T) (lsmDir, walDir, tmpDir string) {
	t.Helper()
	lsmDir = t.TempDir()
	walDir, tmpDir = filepath.Join(lsmDir, "wal"), filepath.Join(lsmDir, "tmp")
	for _, d := range []string{walDir, tmpDir} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return lsmDir, walDir, tmpDir
}

func touch(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestNextSegmentID is the allocator start of spec §16.1:
// max(1, 1 + greatest syntactically valid WAL ID in wal/ or tmp/),
// computed before recovery cleans tmp/.
func TestNextSegmentID(t *testing.T) {
	_, walDir, tmpDir := lsmDirs(t)
	if walSegmentID, err := NextSegmentID(walDir, tmpDir); err != nil || walSegmentID != 1 {
		t.Fatalf("empty: walSegmentID=%d err=%v, want 1", walSegmentID, err)
	}

	touch(t, walDir, SegmentFileName(3))
	touch(t, walDir, SegmentFileName(7))
	if walSegmentID, _ := NextSegmentID(walDir, tmpDir); walSegmentID != 8 {
		t.Fatalf("final names only: walSegmentID=%d, want 8", walSegmentID)
	}

	// A temporary segment left by a crash before its rename still
	// reserves its ID, so the next segment never reuses it.
	touch(t, tmpDir, TempSegmentFileName(9))
	if walSegmentID, _ := NextSegmentID(walDir, tmpDir); walSegmentID != 10 {
		t.Fatalf("with temporary: walSegmentID=%d, want 10", walSegmentID)
	}

	// Names that are not WAL segment names do not count.
	touch(t, walDir, "wal-99.log")
	touch(t, walDir, "sst-00000000000000000050.sst")
	touch(t, tmpDir, "sst-00000000000000000050.sst.tmp")
	touch(t, tmpDir, "MANIFEST-00000000000000000050.tmp")
	if err := os.Mkdir(filepath.Join(walDir, "wal-00000000000000000040.log.d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if walSegmentID, _ := NextSegmentID(walDir, tmpDir); walSegmentID != 10 {
		t.Fatalf("with other names: walSegmentID=%d, want 10", walSegmentID)
	}
}

func TestNextSegmentIDExhausted(t *testing.T) {
	_, walDir, tmpDir := lsmDirs(t)
	touch(t, walDir, SegmentFileName(math.MaxInt64))
	if _, err := NextSegmentID(walDir, tmpDir); !errors.Is(err, ErrSegmentIDExhausted) {
		t.Fatalf("err = %v, want ErrSegmentIDExhausted", err)
	}
}

func TestNextSegmentIDMissingDir(t *testing.T) {
	_, walDir, tmpDir := lsmDirs(t)
	if _, err := NextSegmentID(filepath.Join(walDir, "missing"), tmpDir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want fs.ErrNotExist", err)
	}
}

// TestCreateSegment checks the publication protocol of spec §16.1: the
// final segment holds exactly the header, scans VALID and empty, nothing
// is left in tmp/, and the returned file appends after the header.
func TestCreateSegment(t *testing.T) {
	lsmDir, walDir, tmpDir := lsmDirs(t)
	f, err := CreateSegment(context.Background(), lsmDir, 4)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(walDir, SegmentFileName(4))
	if got, _ := os.ReadFile(path); !bytes.Equal(got, EncodeHeader(4)) {
		t.Fatalf("segment = %x, want only the header", got)
	}
	if left, _ := os.ReadDir(tmpDir); len(left) != 0 {
		t.Fatalf("tmp/ not empty: %v", left)
	}

	frame, _ := EncodeFrame(Frame{KindPut, 1, []byte("k"), []byte("v"), nil})
	if _, err := f.Write(frame); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	res, err := ScanSegment(path, nil)
	if err != nil || res.Status != StatusValid || res.Records != 1 {
		t.Fatalf("scan after append: %+v, err=%v", res, err)
	}
}

// TestCreateSegmentRefusesExisting: an existing final segment is never
// overwritten (spec §16.1, CLAUDE.md §10-A4).
func TestCreateSegmentRefusesExisting(t *testing.T) {
	lsmDir, walDir, _ := lsmDirs(t)
	path := filepath.Join(walDir, SegmentFileName(4))
	old := append(EncodeHeader(4), 0xAA)
	if err := os.WriteFile(path, old, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateSegment(context.Background(), lsmDir, 4); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("err = %v, want fs.ErrExist", err)
	}
	if got, _ := os.ReadFile(path); !bytes.Equal(got, old) {
		t.Fatal("existing segment was changed")
	}
}

// TestCreateSegmentRefusesLeftoverTemp: a temporary file with the same ID
// is never reused. NextSegmentID counts temporary names, so this only
// happens if a caller passes an ID the allocator did not hand out.
func TestCreateSegmentRefusesLeftoverTemp(t *testing.T) {
	lsmDir, walDir, tmpDir := lsmDirs(t)
	touch(t, tmpDir, TempSegmentFileName(4))
	if _, err := CreateSegment(context.Background(), lsmDir, 4); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("err = %v, want fs.ErrExist", err)
	}
	if _, err := os.Lstat(filepath.Join(walDir, SegmentFileName(4))); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("final segment exists: %v", err)
	}
}

func TestCreateSegmentRejectsBadID(t *testing.T) {
	lsmDir, _, _ := lsmDirs(t)
	for _, walSegmentID := range []int64{0, -1} {
		if _, err := CreateSegment(context.Background(), lsmDir, walSegmentID); err == nil {
			t.Fatalf("walSegmentID %d accepted", walSegmentID)
		}
	}
}
