package engine

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"dlsm/internal/manifest"
	"dlsm/internal/memtable"
	"dlsm/internal/record"
	"dlsm/internal/wal"
)

func TestMaintenanceUsesWALReplayAndMemtableIterator(t *testing.T) {
	f := newFixture(t, [][]record.Record{{put("alpha", "old", 1)}}, nil)
	ctx := testContext(t)
	walPath := filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1))
	if err := os.Remove(walPath); err != nil {
		t.Fatal(err)
	}
	file, err := wal.CreateSegment(ctx, filepath.Join(f.dir, "lsm"), 1)
	if err != nil {
		t.Fatal(err)
	}
	w, err := wal.NewWriter(file, 1, f.counters)
	if err != nil {
		file.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	mutations := []record.Record{put("alpha", "new", 2), put("empty", "", 3), del("ghost", 5)}
	for _, r := range mutations {
		if err := w.Append(ctx, wal.Frame{Kind: wal.Kind(r.Kind), MutationSequence: r.MutationSequence, Key: r.Key, Value: r.Value}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	mt := memtable.New(1)
	scan, err := wal.ScanSegment(walPath, func(fr wal.Frame) error {
		mt.Apply(record.Record{Kind: record.Kind(fr.Kind), MutationSequence: fr.MutationSequence, Key: fr.Key, Value: fr.Value})
		return nil
	})
	if err != nil || scan.Status != wal.StatusValid || scan.Records != len(mutations) {
		t.Fatalf("WAL scan: %+v, %v", scan, err)
	}
	mt.Freeze()
	active, err := wal.CreateSegment(ctx, filepath.Join(f.dir, "lsm"), 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := active.Close(); err != nil {
		t.Fatal(err)
	}
	f.h.mu.Lock()
	f.h.view.ActiveWALSegmentID, f.h.view.MaxSequence = 2, scan.LastSequence
	f.h.view.Immutable = &FlushInput{
		MemtableGeneration: mt.MemtableGeneration(), EntryCount: mt.EntryCount(), MaxSequence: scan.LastSequence,
		WALSegments: []WALInput{{WALSegmentID: 1, MaxSequence: scan.LastSequence}},
		OpenRecords: func() (record.Iterator, error) { return mt.Iterator(nil, nil), nil },
	}
	f.h.mu.Unlock()
	if _, err := f.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	assertExists(t, walPath, false)
	assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(2)), true)
	r, err := f.m.Compact(ctx)
	if err != nil || r.OutputTableID == nil {
		t.Fatalf("compact: %+v, %v", r, err)
	}
	f.tables.mu.Lock()
	got := cloneRecords(f.tables.records[*r.OutputTableID])
	f.tables.mu.Unlock()
	if !slices.EqualFunc(got, mutations, func(a, b record.Record) bool {
		return a.Kind == b.Kind && a.MutationSequence == b.MutationSequence && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
	}) {
		t.Fatalf("WAL/MemTable/maintenance changed records: got %+v, want %+v", got, mutations)
	}
	if diskManifest(t, f).FlushedThroughSequence != 5 {
		t.Fatal("compaction changed the published prefix")
	}
	if c := f.counters.Snapshot(); c.WALAppendsCompleted != 3 || c.WALForcesSucceeded != 3 || c.FlushPublications != 1 || c.CompactionPublications != 1 {
		t.Fatalf("integration counters: %+v", c)
	}
}

func TestManifestErrorsSatisfyEngineCategoryContract(t *testing.T) {
	_, err := manifest.Decode([]byte(`{}`))
	var category categorized
	if !errors.As(fmt.Errorf("recovery: %w", err), &category) || category.Category() != CategoryManifestInvalid {
		t.Fatalf("manifest category is not visible to recovery: %v", err)
	}
}
