package harness

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// newIdleCase builds a case that never starts a process.
func newIdleCase(t *testing.T, limit int64) *Case {
	t.Helper()
	root := t.TempDir()
	c, err := NewCase(CaseConfig{
		CaseID:           "CP1-TEST-SNAP",
		Seed:             12345,
		RunID:            "run-test",
		WorkRoot:         filepath.Join(root, "work"),
		ArtifactsRoot:    filepath.Join(root, "artifacts"),
		MaxSnapshotBytes: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func readSnapshot(t *testing.T, c *Case) SnapshotIndex {
	t.Helper()
	data, err := os.ReadFile(c.SnapshotIndexPath())
	if err != nil {
		t.Fatal(err)
	}
	var idx SnapshotIndex
	if err := json.Unmarshal(data, &idx); err != nil {
		t.Fatal(err)
	}
	return idx
}

func TestCleanupSavesDataOfFailedCase(t *testing.T) {
	c := newIdleCase(t, 0)
	sub, err := c.Subcase("main")
	if err != nil {
		t.Fatal(err)
	}
	writeTree(t, sub.DataDir)
	c.MarkFailed()
	if err := c.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.WorkDir()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("work dir after cleanup: %v", err)
	}
	paths := c.ArtifactPaths()
	if !slices.Contains(paths, c.SnapshotIndexPath()) || !slices.Contains(paths, c.SnapshotDir()) {
		t.Fatalf("artifact paths = %v", paths)
	}
	idx := readSnapshot(t, c)
	if idx.CaseID != "CP1-TEST-SNAP" || idx.Seed != "12345" || idx.RunID != "run-test" || idx.LimitBytes != DefaultMaxSnapshotBytes {
		t.Fatalf("index header = %+v", idx)
	}
	want := []string{
		"main/data/lsm/sst/sst-00000000000000000001.sst",
		"main/data/lsm/wal/wal-00000000000000000001.log",
		"main/data/node.json",
	}
	var got []string
	for _, f := range idx.Files {
		got = append(got, f.Path)
		orig, err := os.ReadFile(filepath.Join(c.SnapshotDir(), filepath.FromSlash(f.Path)))
		if err != nil || !f.Copied {
			t.Fatalf("%s: copied %v, %v", f.Path, f.Copied, err)
		}
		sum := sha256.Sum256(orig)
		if f.Size != int64(len(orig)) || f.SHA256 != hex.EncodeToString(sum[:]) {
			t.Fatalf("%s: entry %+v", f.Path, f)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("files = %v, want %v", got, want)
	}
	if fi, err := os.Stat(filepath.Join(c.SnapshotDir(), "main", "data", "lsm", "tmp")); err != nil || !fi.IsDir() {
		t.Fatalf("empty directory not kept: %v", err)
	}
	if err := c.Cleanup(context.Background()); err != nil {
		t.Fatalf("second cleanup: %v", err)
	}
}

func TestSnapshotRespectsLimit(t *testing.T) {
	c := newIdleCase(t, 50)
	sub, _ := c.Subcase("main")
	writeTree(t, sub.DataDir) // node.json 23 B, wal 8 B, sst 100 B
	c.MarkFailed()
	if err := c.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	idx := readSnapshot(t, c)
	for _, f := range idx.Files {
		_, err := os.Stat(filepath.Join(c.SnapshotDir(), filepath.FromSlash(f.Path)))
		big := f.Size == 100
		if f.Copied == big || (err == nil) == big || f.SHA256 == "" {
			t.Fatalf("%+v: stat %v", f, err)
		}
	}
	if idx.CopiedBytes != 31 || idx.SkippedFiles != 1 {
		t.Fatalf("index = %+v", idx)
	}
}

func TestCleanupOfPassedCaseSavesNothing(t *testing.T) {
	c := newIdleCase(t, 0)
	sub, _ := c.Subcase("main")
	writeTree(t, sub.DataDir)
	if err := c.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.SnapshotIndexPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("snapshot of a passed case: %v", err)
	}
	if paths := c.ArtifactPaths(); len(paths) != 1 {
		t.Fatalf("artifact paths = %v", paths)
	}
}

func TestSnapshotRecordedInTrace(t *testing.T) {
	c := newIdleCase(t, 0)
	sub, _ := c.Subcase("main")
	writeTree(t, sub.DataDir)
	c.MarkFailed()
	if err := c.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(c.TracePath())
	if err != nil || !bytes.Contains(data, []byte("data saved")) {
		t.Fatalf("trace %s, %v", data, err)
	}
}
