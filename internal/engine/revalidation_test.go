package engine

import (
	"context"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	"dlsm/internal/manifest"
	"dlsm/internal/record"
)

func TestCompactionRebasesOnLatestManifestAndKeepsUnselectedTable(t *testing.T) {
	f := newFixture(t, [][]record.Record{{put("a", "A", 1)}, {put("b", "B", 2)}}, nil)
	newID, err := f.m.cfg.Allocator.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	extra, err := (&testBuilder{tables: f.tables, tableID: newID, records: []record.Record{put("c", "C", 3)}}).Finalize(context.Background(), func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	f.tables.beforeFinalize = func() {
		f.h.mu.Lock()
		defer f.h.mu.Unlock()
		next := f.h.view.Manifest
		next.SSTables = append(slices.Clone(next.SSTables), extra)
		next.ManifestGeneration++
		next.NextTableID = f.m.cfg.Allocator.Next()
		next.FlushedThroughSequence = 3
		if err := manifest.Publish(context.Background(), f.dir, next, f.counters); err != nil {
			panic(err)
		}
		f.h.view.Manifest, f.h.view.MaxSequence = next, 3
	}
	r, err := f.m.Compact(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	got := diskManifest(t, f)
	if got.FlushedThroughSequence != 3 || got.ManifestGeneration != 2 || len(got.SSTables) != 2 || !reflect.DeepEqual(r.InputTableIDs, []int64{1, 2}) {
		t.Fatalf("lost latest manifest: %+v %+v", got, r)
	}
	if !slices.ContainsFunc(got.SSTables, func(table manifest.Table) bool { return table.TableID == newID }) {
		t.Fatal("unselected table lost")
	}
	assertExists(t, filepath.Join(f.dir, "lsm", "sst", extra.File), true)
}

func TestAutomaticRevalidationFailureWaitsForAnotherTrigger(t *testing.T) {
	f := newFixture(t, [][]record.Record{{put("a", "A", 1)}, {put("b", "B", 2)}, {put("c", "C", 3)}, {put("d", "D", 4)}}, nil)
	replacementID, err := f.m.cfg.Allocator.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := (&testBuilder{tables: f.tables, tableID: replacementID, records: []record.Record{put("a", "A2", 5)}}).Finalize(context.Background(), func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	f.tables.beforeFinalize = func() {
		once.Do(func() {
			f.h.mu.Lock()
			defer f.h.mu.Unlock()
			next := f.h.view.Manifest
			next.SSTables = append(slices.Clone(next.SSTables[1:]), replacement)
			next.ManifestGeneration++
			next.NextTableID = f.m.cfg.Allocator.Next()
			next.FlushedThroughSequence = 5
			if err := manifest.Publish(context.Background(), f.dir, next, f.counters); err != nil {
				panic(err)
			}
			f.h.view.Manifest, f.h.view.MaxSequence = next, 5
		})
	}
	f.m.AfterRecovery()
	waitStatus(t, f, func(st MaintenanceStatus) bool { return st.Operation == MaintenanceOperationNone && st.LastError != "" })
	f.m.mu.Lock()
	pending := f.m.autoPending
	f.m.mu.Unlock()
	if pending || f.counters.Snapshot().CompactionAttempts != 1 || f.counters.Snapshot().CompactionPublications != 0 {
		t.Fatal("stale selection immediately retried or published")
	}
	if got := diskManifest(t, f); got.ManifestGeneration != 1 {
		t.Fatalf("stale output published: %+v", got)
	}
	f.m.AfterRecovery()
	waitStatus(t, f, func(st MaintenanceStatus) bool {
		return st.Operation == MaintenanceOperationNone && f.counters.Snapshot().CompactionPublications == 1
	})
	if got := diskManifest(t, f); got.ManifestGeneration != 2 || len(got.SSTables) != 1 || got.FlushedThroughSequence != 5 {
		t.Fatalf("later retry failed: %+v", got)
	}
}
