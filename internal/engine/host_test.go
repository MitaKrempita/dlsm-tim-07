// Owner: Boki.
//
// host_test.go checks *Engine as Mita's MaintenanceHost (maintenance.go):
// the view handed to flush and compaction, the atomic view swap after a
// durable manifest, the retirement of the flushed immutable MemTable and of
// compaction inputs (closed only after the swap, CLAUDE.md §10-D14, F5),
// and one real flush through Maintenance. fakeTable exists only here: the
// production openTable never returns a table until sstable.Open exists.

package engine

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"dlsm/internal/manifest"
	"dlsm/internal/memtable"
	"dlsm/internal/record"
	"dlsm/internal/wal"
)

var errFakeTableRead = errors.New("fake table: not readable")

// fakeTable is a published table that only knows its manifest entry and
// counts Close.
type fakeTable struct {
	meta   manifest.Table
	closes atomic.Int64
}

func (t *fakeTable) TableID() int64     { return t.meta.TableID }
func (t *fakeTable) File() string       { return t.meta.File }
func (t *fakeTable) MinKey() []byte     { return []byte(t.meta.MinKey) }
func (t *fakeTable) MaxKey() []byte     { return []byte(t.meta.MaxKey) }
func (t *fakeTable) MinSequence() int64 { return t.meta.MinSequence }
func (t *fakeTable) MaxSequence() int64 { return t.meta.MaxSequence }
func (t *fakeTable) EntryCount() int64  { return t.meta.EntryCount }
func (t *fakeTable) SizeBytes() int64   { return t.meta.SizeBytes }
func (t *fakeTable) Get([]byte) (record.Record, bool, error) {
	return record.Record{}, false, errFakeTableRead
}
func (t *fakeTable) Scan(_, _ []byte) (record.Iterator, error) { return nil, errFakeTableRead }
func (t *fakeTable) All() (record.Iterator, error)             { return nil, errFakeTableRead }
func (t *fakeTable) Close() error {
	t.closes.Add(1)
	return nil
}

// hostFixture is an engine in SERVING without recovery: lsm/ on disk with
// the initial manifest, immutable generation 1 (alpha=A @1, beta deleted
// @2) bound to WAL segment 1, an empty active generation 2 on a real
// writer for segment 2.
type hostFixture struct {
	e      *Engine
	dir    string
	writer *wal.Writer

	mu     sync.Mutex
	opened map[int64][]*fakeTable // every table openTable returned, by tableId
	failOn map[int64]bool
}

func (f *hostFixture) open(entry manifest.Table) (Table, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failOn[entry.TableID] {
		return nil, errors.New("fake open failure")
	}
	t := &fakeTable{meta: entry}
	f.opened[entry.TableID] = append(f.opened[entry.TableID], t)
	return t, nil
}

func (f *hostFixture) openedTables(tableID int64) []*fakeTable {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.opened[tableID])
}

func newHostFixture(t *testing.T) *hostFixture {
	t.Helper()
	cfg := testConfig(t)
	lsmDir := filepath.Join(cfg.DataDir, "lsm")
	for _, name := range []string{"wal", "sst", "tmp"} {
		if err := os.MkdirAll(filepath.Join(lsmDir, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	initial := manifest.Manifest{FormatVersion: 1, NextTableID: 1, SSTables: []manifest.Table{}}
	ctx := testContext(t)
	if err := manifest.Publish(ctx, cfg.DataDir, initial, cfg.Stats); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lsmDir, "wal", wal.SegmentFileName(1)), wal.EncodeHeader(1), 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := wal.CreateSegment(ctx, lsmDir, 2)
	if err != nil {
		t.Fatal(err)
	}
	w, err := wal.NewWriter(file, 2, cfg.Stats)
	if err != nil {
		file.Close()
		t.Fatal(err)
	}
	e, err := New(cfg)
	if err != nil {
		w.Close()
		t.Fatal(err)
	}
	f := &hostFixture{e: e, dir: cfg.DataDir, writer: w, opened: map[int64][]*fakeTable{}, failOn: map[int64]bool{}}
	t.Cleanup(func() { e.Close() })
	e.openTable = f.open

	immutable := memtable.New(1)
	immutable.Apply(put("alpha", "A", 1))
	immutable.Apply(del("beta", 2))
	immutable.Freeze()
	e.LockEngine()
	e.wal = w
	e.walSegments = []walSegment{
		{walSegmentID: 1, role: WALRoleImmutable, minSequence: 1, maxSequence: 2, sizeBytes: 100},
		{walSegmentID: 2, role: WALRoleActive},
	}
	e.nextSequence, e.nextWALSegmentID, e.lastDurableSequence = 3, 3, 2
	e.setViewLocked(&view{active: memtable.New(2), immutable: immutable, tables: []Table{}, manifest: initial})
	e.publishStatusLocked()
	e.UnlockEngine()
	if !e.transition(EngineModeServing, nil) {
		t.Fatal("RECOVERING→SERVING refused")
	}
	return f
}

func tableEntry(tableID int64, minKey, maxKey string, minSequence, maxSequence, entries int64) manifest.Table {
	return manifest.Table{TableID: tableID, File: manifest.TableFileName(tableID), MinKey: minKey, MaxKey: maxKey,
		MinSequence: minSequence, MaxSequence: maxSequence, EntryCount: entries, SizeBytes: 100 * tableID}
}

// publish runs PublishMaintenanceLocked under engineLock like Mita's
// controller.
func (f *hostFixture) publish(next manifest.Manifest, flushedGeneration int64) error {
	f.e.LockEngine()
	defer f.e.UnlockEngine()
	return f.e.PublishMaintenanceLocked(next, flushedGeneration)
}

func (f *hostFixture) currentView() *view {
	f.e.engineLock.RLock()
	defer f.e.engineLock.RUnlock()
	return f.e.viewLocked()
}

// flushManifest is the manifest a flush of generation 1 publishes.
func flushManifest() manifest.Manifest {
	return manifest.Manifest{FormatVersion: 1, ManifestGeneration: 1, NextTableID: 2, FlushedThroughSequence: 2,
		SSTables: []manifest.Table{tableEntry(1, "alpha", "beta", 1, 2, 2)}}
}

func TestEngineMaintenanceViewLocked(t *testing.T) {
	f := newHostFixture(t)
	f.e.LockEngine()
	v := f.e.MaintenanceViewLocked()
	f.e.UnlockEngine()
	if v.Lifecycle != LifecycleReady || v.MaxSequence != 2 || v.ActiveWALSegmentID != 2 || v.Manifest.ManifestGeneration != 0 {
		t.Fatalf("view %+v", v)
	}
	in := v.Immutable
	if in == nil || in.MemtableGeneration != 1 || in.EntryCount != 2 || in.MaxSequence != 2 ||
		!reflect.DeepEqual(in.WALSegments, []WALInput{{WALSegmentID: 1, MaxSequence: 2}}) {
		t.Fatalf("immutable input %+v", in)
	}
	it, err := in.OpenRecords()
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for it.Next() {
		keys = append(keys, string(it.Record().Key))
	}
	if err := errors.Join(it.Err(), it.Close()); err != nil || !slices.Equal(keys, []string{"alpha", "beta"}) {
		t.Fatalf("immutable records %v, %v", keys, err)
	}
}

// TestPublishFlushRetiresImmutable: a flush publication swaps the view,
// retires the immutable generation, marks its WAL covered, leaves
// backpressure and wakes writers (§19.1 step 11, §22).
func TestPublishFlushRetiresImmutable(t *testing.T) {
	f := newHostFixture(t)
	if !f.e.transition(EngineModeBackpressured, nil) {
		t.Fatal("SERVING→BACKPRESSURED refused")
	}
	f.e.LockEngine()
	wake, _ := f.e.writerWakeLocked()
	f.e.UnlockEngine()

	if err := f.publish(flushManifest(), 1); err != nil {
		t.Fatal(err)
	}
	v := f.currentView()
	if v.immutable != nil || len(v.tables) != 1 || v.tables[0].TableID() != 1 || v.manifest.ManifestGeneration != 1 {
		t.Fatalf("view after flush: immutable %v, tables %d, generation %d", v.immutable, len(v.tables), v.manifest.ManifestGeneration)
	}
	select {
	case <-wake:
	default:
		t.Fatal("writers not woken by the flush publication")
	}
	st := f.e.Status()
	if st.EngineMode != EngineModeServing || st.WriteBackpressure || st.ImmutableMemtable != nil {
		t.Fatalf("status mode %s backpressure %v immutable %+v", st.EngineMode, st.WriteBackpressure, st.ImmutableMemtable)
	}
	wantManifest := ManifestStatus{ManifestGeneration: 1, NextTableID: 2, FlushedThroughSequence: 2, SSTableCount: 1}
	if st.Manifest != wantManifest || len(st.SSTables) != 1 || st.SSTables[0].TableID != 1 || st.SSTables[0].File != manifest.TableFileName(1) {
		t.Fatalf("status manifest %+v sstables %+v", st.Manifest, st.SSTables)
	}
	if st.LastAcceptedSequence != 2 || st.LastDurableSequence != 2 || st.NextSequence == nil || *st.NextSequence != 3 {
		t.Fatalf("sequences accepted %d durable %d next %v", st.LastAcceptedSequence, st.LastDurableSequence, st.NextSequence)
	}
	data, err := json.Marshal(st.WALSegments)
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"segmentId":1,"role":"COVERED_PENDING_DELETE","minSequence":1,"maxSequence":2,"sizeBytes":100},` +
		`{"segmentId":2,"role":"ACTIVE","minSequence":null,"maxSequence":null,"sizeBytes":24}]`
	if string(data) != want {
		t.Fatalf("walSegments\n got %s\nwant %s", data, want)
	}
}

// TestPublishRefusalsLeaveView: a wrong generation, a failed open and a
// FAILED engine leave the old view (same pointer) and return an error; a
// table opened by the refused call is closed again (maintenance.go
// contract: a failed view publication leaves the old view intact).
func TestPublishRefusalsLeaveView(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(*hostFixture) (manifest.Manifest, int64)
	}{
		{"wrong generation", func(*hostFixture) (manifest.Manifest, int64) { return flushManifest(), 7 }},
		{"negative generation", func(*hostFixture) (manifest.Manifest, int64) { return flushManifest(), -1 }},
		{"open failure", func(f *hostFixture) (manifest.Manifest, int64) {
			f.failOn[2] = true
			next := flushManifest()
			next.SSTables = append(next.SSTables, tableEntry(2, "gamma", "omega", 1, 2, 1))
			return next, 1
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newHostFixture(t)
			next, generation := c.setup(f)
			before := f.currentView()
			if err := f.publish(next, generation); err == nil {
				t.Fatal("publication accepted")
			}
			if after := f.currentView(); after != before || after.immutable == nil || len(after.tables) != 0 {
				t.Fatal("refused publication changed the view")
			}
			for _, opened := range f.openedTables(1) {
				if n := opened.closes.Load(); n != 1 {
					t.Fatalf("table opened by a refused publication closed %d times", n)
				}
			}
			if st := f.e.Status(); st.Manifest.ManifestGeneration != 0 || st.ImmutableMemtable == nil {
				t.Fatalf("status changed: %+v", st.Manifest)
			}
		})
	}
	t.Run("failed engine is not ready", func(t *testing.T) {
		f := newHostFixture(t)
		f.e.transition(EngineModeFailed, errors.New("wal sync failed"))
		before := f.currentView()
		var notReady *NotReadyError
		if err := f.publish(flushManifest(), 1); !errors.As(err, &notReady) {
			t.Fatalf("error %v, want *NotReadyError", err)
		}
		if f.currentView() != before || len(f.openedTables(1)) != 0 {
			t.Fatal("a FAILED engine changed the view or opened a table")
		}
		if st := f.e.Status(); st.EngineMode != EngineModeFailed {
			t.Fatalf("publication after FAILED changed engineMode to %s (§22)", st.EngineMode)
		}
	})
}

// TestPublishWaitsForReaderAndClosesRetiredOnce: a compaction publication
// cannot swap the view while a reader holds engineLock.RLock; afterwards
// the inputs are closed exactly once, the kept table is reused, not
// reopened, and the immutable generation stays (§12.1 step 1, §20.3).
func TestPublishWaitsForReaderAndClosesRetiredOnce(t *testing.T) {
	f := newHostFixture(t)
	three := manifest.Manifest{FormatVersion: 1, ManifestGeneration: 1, NextTableID: 4, SSTables: []manifest.Table{
		tableEntry(1, "a", "c", 1, 1, 1), tableEntry(2, "d", "f", 1, 1, 1), tableEntry(3, "g", "i", 1, 1, 1)}}
	if err := f.publish(three, 0); err != nil {
		t.Fatal(err)
	}
	// Compaction of 1 and 2 into 4, listed after 3 as Mita appends it.
	next := three
	next.ManifestGeneration, next.NextTableID = 2, 5
	next.SSTables = []manifest.Table{tableEntry(3, "g", "i", 1, 1, 1), tableEntry(4, "a", "f", 1, 1, 2)}

	ctx := testContext(t)
	f.e.engineLock.RLock()
	published := make(chan error, 1)
	go func() { published <- f.publish(next, 0) }()
	select {
	case err := <-published:
		f.e.engineLock.RUnlock()
		t.Fatalf("view swapped while a reader held RLock: %v", err)
	default:
	}
	if f.openedTables(1)[0].closes.Load() != 0 || f.openedTables(2)[0].closes.Load() != 0 {
		f.e.engineLock.RUnlock()
		t.Fatal("input closed while a reader held RLock")
	}
	f.e.engineLock.RUnlock()
	select {
	case err := <-published:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("publication did not finish after the reader left")
	}
	for id, wantCloses := range map[int64]int64{1: 1, 2: 1, 3: 0, 4: 0} {
		opened := f.openedTables(id)
		if len(opened) != 1 {
			t.Fatalf("table %d opened %d times, want once", id, len(opened))
		}
		if n := opened[0].closes.Load(); n != wantCloses {
			t.Fatalf("table %d closed %d times, want %d", id, n, wantCloses)
		}
	}
	v := f.currentView()
	if len(v.tables) != 2 || v.tables[0].TableID() != 3 || v.tables[1].TableID() != 4 || v.immutable == nil {
		t.Fatalf("view tables %d, immutable %v", len(v.tables), v.immutable)
	}
	if st := f.e.Status(); st.SSTables[0].TableID != 3 || st.SSTables[1].TableID != 4 || st.Manifest.SSTableCount != 2 {
		t.Fatalf("status sstables %+v", st.SSTables)
	}
}

func TestWALRemovedAndSetMaintenance(t *testing.T) {
	f := newHostFixture(t)
	input := []int64{1, 2}
	f.e.LockEngine()
	f.e.WALRemovedLocked(1)
	f.e.SetMaintenanceLocked(MaintenanceStatus{Operation: MaintenanceOperationCompaction, Phase: PhaseWriteOutput, InputTableIDs: input})
	f.e.UnlockEngine()
	input[0] = 99
	st := f.e.Status()
	if len(st.WALSegments) != 1 || st.WALSegments[0].WalSegmentID != 2 {
		t.Fatalf("walSegments %+v", st.WALSegments)
	}
	if m := st.Maintenance; m.Operation != MaintenanceOperationCompaction || m.Phase != PhaseWriteOutput || !slices.Equal(m.InputTableIDs, []int64{1, 2}) {
		t.Fatalf("maintenance %+v", m)
	}
}

func TestRotateLockedNotImplemented(t *testing.T) {
	f := newHostFixture(t)
	f.e.LockEngine()
	err := f.e.RotateLocked(testContext(t))
	f.e.UnlockEngine()
	if !errors.Is(err, errNotImplemented) {
		t.Fatalf("RotateLocked = %v, want errNotImplemented until rotate.go (Paja)", err)
	}
}

// TestMaintenanceFlushThroughEngineHost: Mita's real controller with the
// engine as host publishes the immutable generation, removes its WAL
// segment and returns to IDLE; Close stops the worker.
func TestMaintenanceFlushThroughEngineHost(t *testing.T) {
	f := newHostFixture(t)
	allocator, err := manifest.NewAllocator(1)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewMaintenance(MaintenanceConfig{DataDir: f.dir, Host: f.e, Tables: &testTables{dir: f.dir, records: map[int64][]record.Record{}},
		Allocator: allocator, Stats: f.e.cfg.Stats, Logger: f.e.cfg.Logger})
	if err != nil {
		t.Fatal(err)
	}
	f.e.allocator, f.e.maintenance = allocator, m
	if f.e.Maintenance() != m {
		t.Fatal("Maintenance() is not this instance's controller")
	}
	r, err := m.Flush(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.PublishedTableIDs, []int64{1}) || r.ManifestGeneration != 1 || r.FlushedThroughSequence != 2 {
		t.Fatalf("flush result %+v", r)
	}
	if _, err := os.Stat(filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("covered WAL segment 1 not removed: %v", err)
	}
	st := f.e.Status()
	if st.Lifecycle != LifecycleReady || st.ImmutableMemtable != nil || len(st.WALSegments) != 1 || st.WALSegments[0].Role != WALRoleActive ||
		st.Maintenance.Phase != PhaseIdle || st.Maintenance.Operation != MaintenanceOperationNone || st.Manifest.SSTableCount != 1 {
		t.Fatalf("status after flush %+v", st)
	}
	if err := f.e.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = m.Flush(testContext(t))
	var notReady interface{ NotReady() bool }
	if !errors.As(err, &notReady) {
		t.Fatalf("Flush after Close = %v, want not ready", err)
	}
}
