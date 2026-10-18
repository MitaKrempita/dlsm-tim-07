package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/internal/fsio"
	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
)

// These host/table doubles exercise real manifest publication and cleanup, not CP1 process scenarios.
type testHost struct {
	mu           sync.Mutex
	dir          string
	view         MaintenanceView
	active       []record.Record
	generation   int64
	maintenance  *Maintenance
	removed      []int64
	fatal        error
	publishErr   error
	status       MaintenanceStatus
	statusEvents chan MaintenanceStatus
	afterUnlock  func()
}

func (h *testHost) LockEngine() { h.mu.Lock() }
func (h *testHost) UnlockEngine() {
	h.mu.Unlock()
	if h.afterUnlock != nil {
		h.afterUnlock()
	}
}
func (h *testHost) MaintenanceViewLocked() MaintenanceView { return h.view }
func (h *testHost) RotateLocked(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(h.active) == 0 || h.view.Immutable != nil {
		return errors.New("test host: invalid rotation")
	}
	records := cloneRecords(h.active)
	h.generation++
	h.view.Immutable = inputFor(h.generation, h.view.ActiveWALSegmentID, records)
	h.active = nil
	h.view.ActiveWALSegmentID++
	if err := os.WriteFile(filepath.Join(h.dir, "lsm", "wal", wal.SegmentFileName(h.view.ActiveWALSegmentID)), wal.EncodeHeader(h.view.ActiveWALSegmentID), 0o600); err != nil {
		return err
	}
	h.maintenance.NotifyFlush()
	return nil
}
func (h *testHost) PublishMaintenanceLocked(next manifest.Manifest, flushedGeneration int64) error {
	if h.view.Lifecycle != "READY" {
		panic("publication after FAILED")
	}
	if h.publishErr != nil {
		return h.publishErr
	}
	h.view.Manifest = next
	if flushedGeneration != 0 {
		if h.view.Immutable == nil || h.view.Immutable.MemtableGeneration != flushedGeneration {
			panic("wrong immutable retirement")
		}
		h.view.Immutable = nil
	}
	return nil
}
func (h *testHost) SetMaintenanceLocked(st MaintenanceStatus) {
	h.status = st
	select {
	case h.statusEvents <- st:
	default:
	}
}
func (h *testHost) WALRemovedLocked(segmentID int64) { h.removed = append(h.removed, segmentID) }
func (h *testHost) FailLocked(err error)             { h.view.Lifecycle = "FAILED"; h.fatal = err }

type testTables struct {
	mu                 sync.Mutex
	dir                string
	records            map[int64][]record.Record
	expected           []int64
	beforeFinalize     func()
	iteratorError      error
	iteratorCloseError error
	builderCloseError  error
}

func (t *testTables) NewBuilder(_ context.Context, tableID, expected int64) (TableBuilder, error) {
	t.mu.Lock()
	t.expected = append(t.expected, expected)
	t.mu.Unlock()
	return &testBuilder{tables: t, tableID: tableID}, nil
}
func (t *testTables) Open(table manifest.Table) (record.Iterator, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r, ok := t.records[table.TableID]
	if !ok {
		return nil, errors.New("test table missing")
	}
	return &testIterator{records: cloneRecords(r), err: t.iteratorError, closeErr: t.iteratorCloseError}, nil
}

type testBuilder struct {
	tables  *testTables
	tableID int64
	records []record.Record
}

func (b *testBuilder) Add(r record.Record) error {
	b.records = append(b.records, cloneRecord(r))
	return nil
}
func (b *testBuilder) Close() error { return b.tables.builderCloseError }
func (b *testBuilder) Finalize(ctx context.Context, phase func(string)) (manifest.Table, error) {
	if b.tables.beforeFinalize != nil {
		b.tables.beforeFinalize()
	}
	data, err := json.Marshal(b.records)
	if err != nil {
		return manifest.Table{}, err
	}
	table := manifest.Table{TableID: b.tableID, File: manifest.TableFileName(b.tableID), EntryCount: int64(len(b.records)), SizeBytes: int64(len(data))}
	if len(b.records) == 0 {
		return table, errors.New("empty test table")
	}
	table.MinKey, table.MaxKey = string(b.records[0].Key), string(b.records[len(b.records)-1].Key)
	table.MinSequence, table.MaxSequence = b.records[0].MutationSequence, b.records[0].MutationSequence
	for _, r := range b.records {
		table.MinSequence = min(table.MinSequence, r.MutationSequence)
		table.MaxSequence = max(table.MaxSequence, r.MutationSequence)
	}
	tmp := filepath.Join(b.tables.dir, "lsm", "tmp", table.File+".tmp")
	f, err := fsio.CreateExclusive(tmp)
	if err != nil {
		return table, err
	}
	if _, err = fsio.WriteFull(ctx, f, data, ""); err != nil {
		return table, errors.Join(err, f.Close())
	}
	phase(PhaseSyncOutput)
	if err = fsio.Sync(ctx, f, "sstable.after-write.before-sync"); err != nil {
		return table, errors.Join(err, f.Close())
	}
	if err = f.Close(); err != nil {
		return table, err
	}
	phase(PhaseFinalizeOutput)
	if err = fsio.RenameNoReplace(ctx, tmp, filepath.Join(b.tables.dir, "lsm", "sst", table.File), "sstable.after-sync.before-rename"); err != nil {
		return table, err
	}
	if err = fsio.SyncDir(ctx, filepath.Join(b.tables.dir, "lsm", "sst"), "sstable.after-rename.before-directory-sync"); err != nil {
		return table, err
	}
	b.tables.mu.Lock()
	b.tables.records[table.TableID] = cloneRecords(b.records)
	b.tables.mu.Unlock()
	return table, nil
}

type testIterator struct {
	records       []record.Record
	pos           int
	err, closeErr error
}

func (i *testIterator) Next() bool {
	if i.err != nil && i.pos == 1 || i.pos == len(i.records) {
		return false
	}
	i.pos++
	return true
}
func (i *testIterator) Record() record.Record { return i.records[i.pos-1] }
func (i *testIterator) Err() error {
	if i.pos == 1 {
		return i.err
	}
	return nil
}
func (i *testIterator) Close() error { return i.closeErr }

func cloneRecord(r record.Record) record.Record {
	r.Key = slices.Clone(r.Key)
	r.Value = slices.Clone(r.Value)
	return r
}
func cloneRecords(rs []record.Record) []record.Record {
	out := make([]record.Record, len(rs))
	for i, r := range rs {
		out[i] = cloneRecord(r)
	}
	return out
}
func put(key, value string, sequence int64) record.Record {
	return record.Record{Key: []byte(key), Value: []byte(value), MutationSequence: sequence, Kind: record.KindPut}
}
func del(key string, sequence int64) record.Record {
	return record.Record{Key: []byte(key), MutationSequence: sequence, Kind: record.KindDelete}
}
func inputFor(generation, segment int64, records []record.Record) *FlushInput {
	var maxSequence int64
	for _, r := range records {
		maxSequence = max(maxSequence, r.MutationSequence)
	}
	return &FlushInput{MemtableGeneration: generation, EntryCount: int64(len(records)), MaxSequence: maxSequence, WALSegments: []WALInput{{WALSegmentID: segment, MaxSequence: maxSequence}}, OpenRecords: func() (record.Iterator, error) { return &testIterator{records: cloneRecords(records)}, nil }}
}

type fixture struct {
	m        *Maintenance
	h        *testHost
	tables   *testTables
	counters *stats.Counters
	dir      string
}

func newFixture(t *testing.T, initial [][]record.Record, active []record.Record) *fixture {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"wal", "sst", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, "lsm", name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	tables := &testTables{dir: dir, records: map[int64][]record.Record{}}
	mf := manifest.Manifest{FormatVersion: 1, NextTableID: 1, SSTables: []manifest.Table{}}
	for _, records := range initial {
		b := &testBuilder{tables: tables, tableID: mf.NextTableID, records: cloneRecords(records)}
		table, err := b.Finalize(context.Background(), func(string) {})
		if err != nil {
			t.Fatal(err)
		}
		mf.SSTables = append(mf.SSTables, table)
		mf.FlushedThroughSequence = max(mf.FlushedThroughSequence, table.MaxSequence)
		mf.NextTableID++
	}
	if err := manifest.Publish(context.Background(), dir, mf, stats.New()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "lsm", "wal", wal.SegmentFileName(1)), wal.EncodeHeader(1), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &testHost{dir: dir, active: cloneRecords(active), statusEvents: make(chan MaintenanceStatus, 1000), view: MaintenanceView{Lifecycle: "READY", Manifest: mf, MaxSequence: mf.FlushedThroughSequence, ActiveWALSegmentID: 1}}
	for _, r := range active {
		h.view.MaxSequence = max(h.view.MaxSequence, r.MutationSequence)
	}
	a, err := manifest.NewAllocator(mf.NextTableID)
	if err != nil {
		t.Fatal(err)
	}
	counters := stats.New()
	m, err := NewMaintenance(MaintenanceConfig{DataDir: dir, Host: h, Tables: tables, Allocator: a, Stats: counters, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	h.maintenance = m
	t.Cleanup(func() { fsio.SetHook(nil); m.Close() })
	return &fixture{m: m, h: h, tables: tables, counters: counters, dir: dir}
}
func testContext(t *testing.T) context.Context {
	t.Helper()
	// Real Sync calls under Docker contention need the same budget as harness readiness.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}
func diskManifest(t *testing.T, f *fixture) manifest.Manifest {
	t.Helper()
	m, err := manifest.Load(f.dir)
	if err != nil {
		t.Fatal(err)
	}
	return m
}
func assertExists(t *testing.T, path string, want bool) {
	t.Helper()
	_, err := os.Stat(path)
	if want && err != nil || !want && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file %s exists=%v: %v", path, want, err)
	}
}
func waitStatus(t *testing.T, f *fixture, predicate func(MaintenanceStatus) bool) {
	t.Helper()
	ctx := testContext(t)
	for {
		select {
		case st := <-f.h.statusEvents:
			if predicate(st) {
				return
			}
		case <-ctx.Done():
			t.Fatal("status condition not reached")
		}
	}
}

func TestMaintenanceQueuesMakeProgressUnderContinuousLoad(t *testing.T) {
	m := &Maintenance{ctx: context.Background()}
	manual := make([]*maintenanceRequest, 10)
	for i := range manual {
		manual[i] = &maintenanceRequest{ctx: m.ctx, operation: MaintenanceOperationFlush}
	}
	m.requests = slices.Clone(manual)
	for i := range 30 {
		m.flushPending, m.autoPending = true, true
		r, automatic := m.next()
		if r == nil {
			t.Fatal("pending maintenance was not selected")
		}
		switch i % 3 {
		case 0:
			if automatic || r != manual[i/3] {
				t.Fatalf("selection %d did not serve the next manual request", i)
			}
		case 1:
			if !automatic || r.operation != MaintenanceOperationFlush || m.flushPending {
				t.Fatalf("selection %d did not serve the pending flush", i)
			}
		case 2:
			if !automatic || r.operation != MaintenanceOperationCompaction || m.autoPending || !m.autoRunning {
				t.Fatalf("selection %d did not serve the pending compaction", i)
			}
			m.autoRunning = false
		}
	}
	m.flushPending, m.autoPending = false, false
	if r, _ := m.next(); r != nil {
		t.Fatal("idle worker selected a job")
	}
}

func TestFlushPublishesAndNoOp(t *testing.T) {
	f := newFixture(t, nil, []record.Record{put("alpha", "A", 1), put("empty", "", 2), del("gone", 3)})
	r, err := f.m.Flush(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if r.TargetSequence != 3 || r.FlushedThroughSequence != 3 || r.ManifestGeneration != 1 || !reflect.DeepEqual(r.PublishedTableIDs, []int64{1}) {
		t.Fatalf("result %+v", r)
	}
	got := diskManifest(t, f)
	if len(got.SSTables) != 1 || got.SSTables[0].EntryCount != 3 {
		t.Fatalf("manifest %+v", got)
	}
	assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1)), false)
	assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(2)), true)
	r, err = f.m.Flush(testContext(t))
	if err != nil || len(r.PublishedTableIDs) != 0 || r.ManifestGeneration != 1 {
		t.Fatalf("no-op %+v %v", r, err)
	}
	s := f.counters.Snapshot()
	if s.FlushAttempts != 1 || s.FlushPublications != 1 {
		t.Fatalf("counters %+v", s)
	}
}

func TestFlushTargetCapturedOnceAndCanCoverTwoGenerations(t *testing.T) {
	f := newFixture(t, nil, []record.Record{put("beta", "B", 2)})
	f.h.mu.Lock()
	f.h.generation = 1
	f.h.view.ActiveWALSegmentID = 2
	f.h.view.Immutable = inputFor(1, 1, []record.Record{put("alpha", "A", 1)})
	f.h.mu.Unlock()
	if err := os.WriteFile(filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(2)), wal.EncodeHeader(2), 0o600); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	f.tables.beforeFinalize = func() {
		once.Do(func() {
			f.h.mu.Lock()
			f.h.active = append(f.h.active, put("gamma", "G", 3))
			f.h.view.MaxSequence = 3
			f.h.mu.Unlock()
		})
	}
	r, err := f.m.Flush(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if r.TargetSequence != 2 || r.FlushedThroughSequence != 3 || len(r.PublishedTableIDs) != 2 {
		t.Fatalf("fixed target %+v", r)
	}
	if s := f.counters.Snapshot(); s.FlushAttempts != 2 || s.FlushPublications != 2 {
		t.Fatalf("counters %+v", s)
	}
}

func TestFlushRetryUsesNewIDAndIgnoresOldRotationSignal(t *testing.T) {
	f := newFixture(t, nil, []record.Record{put("alpha", "A", 1)})
	var once sync.Once
	fsio.SetHook(func(_ context.Context, name string) error {
		var err error
		if name == "manifest.after-temp-sync.before-rename" {
			once.Do(func() { err = errors.New("disk failure") })
		}
		return err
	})
	_, err := f.m.Flush(testContext(t))
	var storage interface{ StorageIO() bool }
	if !errors.As(err, &storage) || !storage.StorageIO() {
		t.Fatalf("want storage failure: %v", err)
	}
	f.m.mu.Lock()
	pending := f.m.flushPending
	f.m.mu.Unlock()
	if pending {
		t.Fatal("old rotation signal can retry failed flush")
	}
	if got := diskManifest(t, f); got.ManifestGeneration != 0 {
		t.Fatalf("premature publication %+v", got)
	}
	f.h.mu.Lock()
	ready, immutable := f.h.view.Lifecycle, f.h.view.Immutable
	f.h.mu.Unlock()
	if ready != "READY" || immutable == nil {
		t.Fatalf("lost retry state %s %+v", ready, immutable)
	}
	assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1)), true)
	r, err := f.m.Flush(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.PublishedTableIDs, []int64{2}) || r.ManifestGeneration != 1 {
		t.Fatalf("retry %+v", r)
	}
	if s := f.counters.Snapshot(); s.FlushAttempts != 2 || s.FlushPublications != 1 || s.TemporaryFilesRemoved != 1 {
		t.Fatalf("retry counts %+v", s)
	}
}

func TestManifestDirectorySyncFailureIsTerminal(t *testing.T) {
	f := newFixture(t, nil, []record.Record{put("alpha", "A", 1)})
	fsio.SetHook(func(_ context.Context, name string) error {
		if name == "manifest.after-rename.before-directory-sync" {
			return errors.New("dir sync failed")
		}
		return nil
	})
	_, err := f.m.Flush(testContext(t))
	if err == nil {
		t.Fatal("directory sync succeeded")
	}
	f.h.mu.Lock()
	v := f.h.view
	f.h.mu.Unlock()
	if v.Lifecycle != "FAILED" || v.Manifest.ManifestGeneration != 0 || v.Immutable == nil {
		t.Fatalf("runtime %+v", v)
	}
	if got := diskManifest(t, f); got.ManifestGeneration != 1 {
		t.Fatalf("renamed manifest absent %+v", got)
	}
	assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1)), true)
	if f.counters.Snapshot().FlushPublications != 0 {
		t.Fatal("counted unconfirmed publication")
	}
	_, err = f.m.Flush(testContext(t))
	var notReady interface{ NotReady() bool }
	if !errors.As(err, &notReady) {
		t.Fatalf("want not ready, got %v", err)
	}
}

func TestViewFailureAfterDurableManifestKeepsAllInputs(t *testing.T) {
	f := newFixture(t, nil, []record.Record{put("a", "A", 1)})
	f.h.publishErr = errors.New("cannot open new SST reader")
	_, err := f.m.Flush(testContext(t))
	if !errors.Is(err, f.h.publishErr) {
		t.Fatalf("lost publication error: %v", err)
	}
	f.h.mu.Lock()
	v := f.h.view
	f.h.mu.Unlock()
	if v.Lifecycle != "FAILED" || v.Manifest.ManifestGeneration != 0 || v.Immutable == nil {
		t.Fatalf("runtime %+v", v)
	}
	if diskManifest(t, f).ManifestGeneration != 1 {
		t.Fatal("durable manifest was rolled back")
	}
	assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1)), true)
	assertExists(t, filepath.Join(f.dir, "lsm", "sst", manifest.TableFileName(1)), true)
	if f.counters.Snapshot().FlushPublications != 0 {
		t.Fatal("failed runtime publication counted")
	}
}

func TestCompactionKeepsHighestSequenceTombstonesAndHighWater(t *testing.T) {
	f := newFixture(t, [][]record.Record{{put("alpha", "A", 1), put("beta", "B", 2)}, {del("alpha", 3), put("beta", "B2", 4), del("ghost", 5)}}, nil)
	r, err := f.m.Compact(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.InputTableIDs, []int64{1, 2}) || r.OutputTableID == nil || *r.OutputTableID != 3 {
		t.Fatalf("result %+v", r)
	}
	got := diskManifest(t, f)
	if len(got.SSTables) != 1 || got.FlushedThroughSequence != 5 || got.SSTables[0].EntryCount != 3 {
		t.Fatalf("manifest %+v", got)
	}
	f.tables.mu.Lock()
	records := cloneRecords(f.tables.records[3])
	expected := slices.Clone(f.tables.expected)
	f.tables.mu.Unlock()
	if !reflect.DeepEqual(records, []record.Record{del("alpha", 3), put("beta", "B2", 4), del("ghost", 5)}) {
		t.Fatalf("records %+v", records)
	}
	if !reflect.DeepEqual(expected, []int64{5}) {
		t.Fatalf("Bloom expected entries %v", expected)
	}
	for _, id := range []int64{1, 2} {
		assertExists(t, filepath.Join(f.dir, "lsm", "sst", manifest.TableFileName(id)), false)
	}
	r, err = f.m.Compact(testContext(t))
	if err != nil || r.OutputTableID != nil || !reflect.DeepEqual(r.InputTableIDs, []int64{3}) {
		t.Fatalf("no-op %+v %v", r, err)
	}
	if s := f.counters.Snapshot(); s.CompactionAttempts != 1 || s.CompactionPublications != 1 || s.OrphanFilesRemoved != 2 {
		t.Fatalf("counters %+v", s)
	}
}

func TestIteratorOrCloseErrorCannotPublish(t *testing.T) {
	for _, kind := range []string{"iterator", "iterator-close", "builder-close"} {
		t.Run(kind, func(t *testing.T) {
			f := newFixture(t, [][]record.Record{{put("a", "1", 1), put("c", "3", 3)}, {put("b", "2", 2)}}, nil)
			errInjected := errors.New("reader failed")
			switch kind {
			case "iterator":
				f.tables.iteratorError = errInjected
			case "iterator-close":
				f.tables.iteratorCloseError = errInjected
			case "builder-close":
				f.tables.builderCloseError = errInjected
			}
			_, err := f.m.Compact(testContext(t))
			if !errors.Is(err, errInjected) {
				t.Fatalf("lost error %v", err)
			}
			if got := diskManifest(t, f); got.ManifestGeneration != 0 || len(got.SSTables) != 2 {
				t.Fatalf("published invalid output %+v", got)
			}
			for _, id := range []int64{1, 2} {
				assertExists(t, filepath.Join(f.dir, "lsm", "sst", manifest.TableFileName(id)), true)
			}
			f.h.mu.Lock()
			lifecycle := f.h.view.Lifecycle
			f.h.mu.Unlock()
			want := "FAILED"
			if kind == "builder-close" {
				want = "READY"
			}
			if lifecycle != want {
				t.Fatalf("lifecycle %s, want %s", lifecycle, want)
			}
		})
	}
}

func TestNewTriggerBetweenFailureAndWorkerCompletionSurvives(t *testing.T) {
	f := newFixture(t, nil, []record.Record{put("a", "A", 1)})
	failed, release := make(chan struct{}), make(chan struct{})
	var injected atomic.Bool
	var gate sync.Once
	f.h.afterUnlock = func() {
		if injected.Load() {
			gate.Do(func() { close(failed); <-release })
		}
	}
	fsio.SetHook(func(_ context.Context, name string) error {
		if name == "manifest.after-temp-sync.before-rename" && injected.CompareAndSwap(false, true) {
			return errors.New("manifest rename failed")
		}
		return nil
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	finished := make(chan error, 1)
	go func() { _, err := f.m.Flush(testContext(t)); finished <- err }()
	select {
	case <-failed:
	case <-testContext(t).Done():
		t.Fatal("failure unlock not reached")
	}
	f.m.NotifyFlush()
	close(release)
	if err := <-finished; err == nil {
		t.Fatal("original request unexpectedly succeeded")
	}
	waitStatus(t, f, func(st MaintenanceStatus) bool {
		return st.Operation == MaintenanceOperationNone && f.counters.Snapshot().FlushPublications == 1
	})
	if got := diskManifest(t, f); got.SSTables[0].TableID != 2 {
		t.Fatalf("retry did not preserve new trigger: %+v", got)
	}
}

func TestCleanupFailureDoesNotLoseNewImmutableJob(t *testing.T) {
	f := newFixture(t, nil, []record.Record{put("a", "A", 1)})
	var once sync.Once
	f.h.afterUnlock = func() {
		f.h.mu.Lock()
		published := f.h.view.Manifest.ManifestGeneration == 1
		f.h.mu.Unlock()
		if !published {
			return
		}
		once.Do(func() {
			f.h.mu.Lock()
			f.h.active = []record.Record{put("b", "B", 2)}
			f.h.view.MaxSequence = 2
			err := f.h.RotateLocked(context.Background())
			f.h.mu.Unlock()
			if err != nil {
				panic(err)
			}
			if err := os.Remove(filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1))); err != nil {
				panic(err)
			}
		})
	}
	if _, err := f.m.Flush(testContext(t)); err == nil {
		t.Fatal("missing old WAL did not report cleanup error")
	}
	waitStatus(t, f, func(st MaintenanceStatus) bool {
		return st.Operation == MaintenanceOperationNone && f.counters.Snapshot().FlushPublications == 2
	})
	if got := diskManifest(t, f); got.FlushedThroughSequence != 2 || len(got.SSTables) != 2 {
		t.Fatalf("new generation lost: %+v", got)
	}
	assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(3)), true)
}

func TestCompactionRejectsCorruptInputOrder(t *testing.T) {
	f := newFixture(t, [][]record.Record{{put("a", "A", 1), put("z", "Z", 2)}, {put("m", "M", 3)}}, nil)
	f.tables.mu.Lock()
	f.tables.records[1] = []record.Record{put("z", "Z", 2), put("a", "A", 1)}
	f.tables.mu.Unlock()
	if _, err := f.m.Compact(testContext(t)); err == nil {
		t.Fatal("out-of-order source accepted")
	}
	f.h.mu.Lock()
	lifecycle := f.h.view.Lifecycle
	f.h.mu.Unlock()
	if lifecycle != "FAILED" || diskManifest(t, f).ManifestGeneration != 0 || f.counters.Snapshot().CompactionPublications != 0 {
		t.Fatal("corrupt source did not fail without publication")
	}
}

func TestDeadlineDoesNotBlockWorkerAndFatalBuildCannotReviveHost(t *testing.T) {
	for _, fatal := range []bool{false, true} {
		t.Run(fmt.Sprint(fatal), func(t *testing.T) {
			f := newFixture(t, nil, []record.Record{put("a", "A", 1)})
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			f.tables.beforeFinalize = func() { once.Do(func() { close(entered); <-release }) }
			t.Cleanup(func() {
				select {
				case <-release:
				default:
					close(release)
				}
			})
			ctx, cancel := context.WithCancel(testContext(t))
			defer cancel()
			finished := make(chan error, 1)
			go func() { _, err := f.m.Flush(ctx); finished <- err }()
			select {
			case <-entered:
			case <-testContext(t).Done():
				t.Fatal("builder not entered")
			}
			cancel()
			if err := <-finished; !errors.Is(err, context.Canceled) {
				t.Fatalf("waiting caller %v", err)
			}
			if st := f.m.Status(); st.Operation != MaintenanceOperationFlush {
				t.Fatalf("in-flight status %+v", st)
			}
			waiting, stopWaiting := context.WithTimeout(context.Background(), 20*time.Millisecond)
			_, waitingErr := f.m.Compact(waiting)
			stopWaiting()
			if !errors.Is(waitingErr, context.DeadlineExceeded) {
				t.Fatalf("queued caller did not honor deadline: %v", waitingErr)
			}
			if fatal {
				f.h.mu.Lock()
				f.h.FailLocked(errors.New("concurrent WAL failed"))
				f.h.mu.Unlock()
			}
			close(release)
			waitStatus(t, f, func(st MaintenanceStatus) bool { return st.Operation == MaintenanceOperationNone })
			_, err := f.m.Compact(testContext(t))
			if fatal {
				var nr interface{ NotReady() bool }
				if !errors.As(err, &nr) {
					t.Fatalf("fatal state lost %v", err)
				}
				if diskManifest(t, f).ManifestGeneration != 0 {
					t.Fatal("published after concurrent fatal error")
				}
				assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(1)), true)
			} else if err != nil || diskManifest(t, f).ManifestGeneration != 1 {
				t.Fatalf("worker stopped after caller left: %v", err)
			}
		})
	}
}

func TestRecoverySchedulesOneCompactionAtFourTables(t *testing.T) {
	f := newFixture(t, [][]record.Record{{put("a", "1", 1)}, {put("b", "2", 2)}, {put("c", "3", 3)}, {put("d", "4", 4)}}, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.tables.beforeFinalize = func() { once.Do(func() { close(entered); <-release }) }
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	f.m.AfterRecovery()
	select {
	case <-entered:
	case <-testContext(t).Done():
		t.Fatal("no automatic compaction")
	}
	for range 5 {
		f.m.AfterRecovery()
	}
	if st := f.m.Status(); st.Operation != MaintenanceOperationCompaction || st.AutoCompactionQueued {
		t.Fatalf("duplicate job %+v", st)
	}
	close(release)
	waitStatus(t, f, func(st MaintenanceStatus) bool { return st.Operation == MaintenanceOperationNone })
	if _, err := f.m.Compact(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if s := f.counters.Snapshot(); s.CompactionAttempts != 1 || s.CompactionPublications != 1 {
		t.Fatalf("duplicate compaction %+v", s)
	}
}

func TestRecoveryFlushKeepsActiveAndUncoveredWAL(t *testing.T) {
	f := newFixture(t, nil, nil)
	f.h.mu.Lock()
	f.h.view.MaxSequence = 2
	f.h.view.ActiveWALSegmentID = 4
	f.h.view.Immutable = inputFor(1, 1, []record.Record{put("a", "1", 1), put("b", "2", 2)})
	f.h.view.Immutable.WALSegments = []WALInput{{1, 1}, {2, 2}, {3, 5}, {4, 0}}
	f.h.mu.Unlock()
	for _, id := range []int64{2, 3, 4} {
		if err := os.WriteFile(filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(id)), wal.EncodeHeader(id), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.m.Flush(testContext(t)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{1, 2} {
		assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(id)), false)
	}
	for _, id := range []int64{3, 4} {
		assertExists(t, filepath.Join(f.dir, "lsm", "wal", wal.SegmentFileName(id)), true)
	}
}
