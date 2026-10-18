package manifest

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func TestFileNamesAndParsing(t *testing.T) {
	for _, tableID := range []int64{1, 19, math.MaxInt64} {
		name := TableFileName(tableID)
		got, ok := ParseTableFileName(name)
		if !ok || got != tableID || len(name) != 28 {
			t.Fatalf("filename %s => %d %v", name, got, ok)
		}
	}
	for _, bad := range []string{
		"sst-1.sst", "sst-00000000000000000000.sst", "sst-09223372036854775808.sst",
		"sst-0000000000000000000x.sst", "sst-+0000000000000000001.sst", "../sst-00000000000000000001.sst",
		"sst-00000000000000000001.sst.tmp", "wal-00000000000000000001.log",
	} {
		if _, ok := ParseTableFileName(bad); ok {
			t.Fatalf("accepted %q", bad)
		}
	}
	if got := TempManifestFileName(0); got != "MANIFEST-00000000000000000000.tmp" {
		t.Fatalf("initial temp filename: %s", got)
	}
}

func TestAllocatorConcurrentAndIndependent(t *testing.T) {
	a, err := NewAllocator(1)
	if err != nil {
		t.Fatal(err)
	}
	const count = 200
	results := make(chan int64, count)
	var wg sync.WaitGroup
	for range count {
		wg.Go(func() {
			tableID, err := a.Reserve()
			if err != nil {
				t.Error(err)
				return
			}
			results <- tableID
		})
	}
	wg.Wait()
	close(results)
	seen := make(map[int64]bool)
	for tableID := range results {
		if tableID < 1 || tableID > count || seen[tableID] {
			t.Fatalf("duplicate/out of range ID %d", tableID)
		}
		seen[tableID] = true
	}
	if len(seen) != count || a.Next() != count+1 {
		t.Fatalf("reserved %d IDs, next %d", len(seen), a.Next())
	}
	b, _ := NewAllocator(1)
	if tableID, err := b.Reserve(); err != nil || tableID != 1 {
		t.Fatalf("independent allocator: %d %v", tableID, err)
	}
}

func TestAllocatorBoundaries(t *testing.T) {
	var uninitialized Allocator
	if tableID, err := uninitialized.Reserve(); tableID != 0 || err == nil || uninitialized.Next() != 0 {
		t.Fatalf("zero-value allocator assigned an ID: %d %v", tableID, err)
	}
	for _, next := range []int64{0, -1} {
		if _, err := NewAllocator(next); err == nil {
			t.Fatalf("accepted nextTableId %d", next)
		}
	}
	a, err := NewAllocator(math.MaxInt64 - 1)
	if err != nil {
		t.Fatal(err)
	}
	if tableID, err := a.Reserve(); err != nil || tableID != math.MaxInt64-1 {
		t.Fatalf("last publishable ID: %d %v", tableID, err)
	}
	for range 2 {
		if tableID, err := a.Reserve(); tableID != 0 || !errors.Is(err, ErrTableIDExhausted) || a.Next() != math.MaxInt64 {
			t.Fatalf("exhaustion reused/wrapped ID: %d %v next %d", tableID, err, a.Next())
		}
	}
}

func TestClassifyBeforeCleanupAndSeparateNamespaces(t *testing.T) {
	dir := dataDir(t)
	m := testManifest()
	files := []string{
		"lsm/sst/" + TableFileName(7), "lsm/sst/" + TableFileName(12),
		"lsm/tmp/" + TableFileName(19) + ".tmp", "lsm/tmp/" + TempManifestFileName(990),
		"lsm/tmp/wal-00000000000000000999.log.tmp", "lsm/tmp/node.json.tmp",
		"lsm/tmp/do-not-delete", "lsm/sst/sst-1000.sst",
	}
	for _, rel := range files {
		putFile(t, filepath.Join(dir, filepath.FromSlash(rel)), []byte("unvalidated contents"))
	}
	got, err := Classify(dir, m)
	if err != nil {
		t.Fatal(err)
	}
	want := Files{
		Referenced: []string{"lsm/sst/" + TableFileName(7)}, Orphan: []string{"lsm/sst/" + TableFileName(12)},
		Temporary:    []string{"lsm/tmp/" + TempManifestFileName(990), "lsm/tmp/node.json.tmp", "lsm/tmp/" + TableFileName(19) + ".tmp", "lsm/tmp/wal-00000000000000000999.log.tmp"},
		Unrecognized: []string{"lsm/sst/sst-1000.sst", "lsm/tmp/do-not-delete"}, NextTableID: 20,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("classification %+v, want %+v", got, want)
	}
	for _, rel := range files {
		if string(readFile(t, filepath.Join(dir, filepath.FromSlash(rel)))) != "unvalidated contents" {
			t.Fatalf("classification changed %s", rel)
		}
	}
	m.NextTableID = 30
	if got, err := Classify(dir, m); err != nil || got.NextTableID != 30 {
		t.Fatalf("manifest next lost: %+v %v", got, err)
	}
}

func TestClassifyEmptyOverflowAndUnexpectedObjects(t *testing.T) {
	dir := dataDir(t)
	got, err := Classify(dir, emptyManifest())
	if err != nil || got.NextTableID != 1 {
		t.Fatalf("empty disk: %+v %v", got, err)
	}
	odd := filepath.Join(dir, "lsm", "sst", TableFileName(12))
	if err := os.Mkdir(odd, 0o755); err != nil {
		t.Fatal(err)
	}
	got, err = Classify(dir, emptyManifest())
	if err != nil || got.NextTableID != 13 || len(got.Unrecognized) != 1 || len(got.Orphan) != 0 {
		t.Fatalf("unexpected object scheduled for deletion: %+v %v", got, err)
	}
	for _, suffix := range []string{"", ".tmp"} {
		t.Run(fmt.Sprintf("overflow%s", suffix), func(t *testing.T) {
			dir := dataDir(t)
			path := filepath.Join(dir, "lsm", "tmp", TableFileName(math.MaxInt64)+suffix)
			putFile(t, path, []byte("preserve evidence"))
			if _, err := Classify(dir, emptyManifest()); !errors.Is(err, ErrTableIDExhausted) {
				t.Fatalf("ID overflow: %v", err)
			}
			if string(readFile(t, path)) != "preserve evidence" {
				t.Fatal("overflow removed evidence")
			}
		})
	}
}

func TestStorageDirectoriesAreNotFollowedThroughSymlinks(t *testing.T) {
	dir := dataDir(t)
	if err := os.Remove(filepath.Join(dir, "lsm", "sst")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "lsm", "sst")); err != nil {
		t.Fatal(err)
	}
	if _, err := Classify(dir, emptyManifest()); err == nil {
		t.Fatal("followed SST directory symlink")
	}
}
