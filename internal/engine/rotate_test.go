// Owner: Paja.
//
// rotate_test.go checks the rotation (spec §10.1, rotate.go) on a real
// recovered engine with the real maintenance worker: the mutation after
// the threshold rotates before taking a sequence, the hooks sit on their
// boundaries, the frozen generation is flushed and its segment retired, a
// manual flush rotates a non-empty active MemTable, a failed new segment
// is FAILED with the old pair intact, and a writer waits on backpressure
// while the flush is paused (FLS-007 at unit level). Every wait is bounded
// by a context deadline, never proven by time.Sleep (CLAUDE.md §0.8).

package engine

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/wal"
)

// smallEngine is a READY engine whose MemTable reaches the threshold with
// one 64-byte value.
func smallEngine(t *testing.T) (*Engine, Config) {
	t.Helper()
	cfg := testConfig(t)
	cfg.MemtableMaxBytes = 64
	return readyEngine(t, cfg), cfg
}

// waitEngineStatus polls the lock-free status snapshot until cond holds.
func waitEngineStatus(t *testing.T, e *Engine, what string, cond func(Status) bool) Status {
	t.Helper()
	ctx := testContext(t)
	for {
		if st := e.Status(); cond(st) {
			return st
		}
		select {
		case <-ctx.Done():
			t.Fatalf("status never reached: %s; last %+v", what, e.Status())
		default:
		}
	}
}

// waitToken polls a failpoint token until it is TRIGGERED.
func waitToken(t *testing.T, r *failpoint.Registry, token string) {
	t.Helper()
	ctx := testContext(t)
	for r.Get(token).State != failpoint.StateTriggered {
		select {
		case <-ctx.Done():
			t.Fatalf("failpoint %s never triggered: %+v", token, r.Get(token))
		default:
		}
	}
}

func useEngineRegistry(t *testing.T) *failpoint.Registry {
	t.Helper()
	r := failpoint.New(failpoint.Options{TestMode: true, Exit: func(code int) { t.Errorf("unexpected exit %d", code) }})
	failpoint.SetDefault(r)
	fsio.SetHook(failpoint.Hit)
	t.Cleanup(func() {
		r.DeleteAll()
		fsio.SetHook(nil)
		failpoint.SetDefault(nil)
	})
	return r
}

func segmentRoles(st Status) map[int64]string {
	roles := map[int64]string{}
	for _, s := range st.WALSegments {
		roles[s.WalSegmentID] = s.Role
	}
	return roles
}

// TestRotateOnThreshold: the mutation that reaches the threshold succeeds
// on the old pair; the next one rotates before taking a sequence and lands
// in the new segment; the worker flushes the frozen generation and retires
// its segment; every value stays readable, also after a restart; segment
// headers add no WAL force (one force per mutation, WAL-001).
func TestRotateOnThreshold(t *testing.T) {
	e, cfg := smallEngine(t)
	ctx := testContext(t)
	big := make([]byte, 64)
	big[0] = 0xff
	if err := e.Put(ctx, []byte("first"), big); err != nil {
		t.Fatal(err)
	}
	st := e.Status()
	if !st.ActiveMemtable.RotationRequired || st.ImmutableMemtable != nil || st.ActiveMemtable.WalSegmentID != 1 {
		t.Fatalf("after threshold: %+v, want rotationRequired on segment 1 without rotation", st.ActiveMemtable)
	}
	if err := e.Put(ctx, []byte("second"), []byte("S")); err != nil {
		t.Fatal(err)
	}
	if st := e.Status(); st.ActiveMemtable.WalSegmentID != 2 || st.ActiveMemtable.MemtableGeneration != 2 ||
		st.ActiveMemtable.MinSequence == nil || *st.ActiveMemtable.MinSequence != 2 {
		t.Fatalf("after rotation: active %+v, want generation 2 on segment 2 holding sequence 2", st.ActiveMemtable)
	}
	if got := cfg.Stats.Snapshot().WALForcesSucceeded; got != 2 {
		t.Errorf("walForcesSucceeded = %d, want 2 (segment headers are not counted)", got)
	}

	st = waitEngineStatus(t, e, "flush published and segment 1 retired", func(st Status) bool {
		_, old := segmentRoles(st)[1]
		return st.ImmutableMemtable == nil && len(st.SSTables) == 1 && !old && st.Manifest.FlushedThroughSequence == 1
	})
	if st.EngineMode != EngineModeServing || segmentRoles(st)[2] != WALRoleActive {
		t.Errorf("mode %s segments %+v, want SERVING with segment 2 ACTIVE", st.EngineMode, st.WALSegments)
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "lsm", "wal", wal.SegmentFileName(1))); !os.IsNotExist(err) {
		t.Errorf("segment 1 still on disk after the flush was published: %v", err)
	}
	for _, k := range []string{"first", "second"} {
		if _, ok := mustGet(t, e, k); !ok {
			t.Errorf("%s missing after rotation and flush", k)
		}
	}

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e2 := readyEngine(t, cfg)
	if v, ok := mustGet(t, e2, "first"); !ok || v[0] != 0xff {
		t.Errorf("first after restart = %x %v", v, ok)
	}
	if _, ok := mustGet(t, e2, "second"); !ok {
		t.Error("second missing after restart")
	}
}

// TestRotateHookBoundaries: on rotation.after-new-wal-sync.before-switch
// the new segment is durable on disk (only its header) and the old pair is
// still active; on rotation.after-switch.before-flush the old generation
// is frozen with its segment IMMUTABLE and no SSTable exists yet (§26.1).
func TestRotateHookBoundaries(t *testing.T) {
	e, cfg := smallEngine(t)
	ctx := testContext(t)
	if err := e.Put(ctx, []byte("first"), make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	r := useEngineRegistry(t)
	installRegistry(t, r, "switch", `{"name":"`+fpRotationBeforeSwitch+`","action":"PAUSE","maxTriggers":1}`)
	installRegistry(t, r, "flush", `{"name":"`+fpRotationBeforeFlush+`","action":"PAUSE","maxTriggers":1}`)
	done := make(chan error, 1)
	go func() { done <- e.Put(ctx, []byte("second"), []byte("S")) }()

	waitToken(t, r, "switch")
	fi, err := os.Stat(filepath.Join(cfg.DataDir, "lsm", "wal", wal.SegmentFileName(2)))
	if err != nil || fi.Size() != wal.HeaderSize {
		t.Errorf("at %s: new segment %v %v, want a %d-byte file", fpRotationBeforeSwitch, fi, err, wal.HeaderSize)
	}
	if st := e.Status(); st.ImmutableMemtable != nil || st.ActiveMemtable.WalSegmentID != 1 {
		t.Errorf("at %s: the switch already happened: %+v", fpRotationBeforeSwitch, st.ActiveMemtable)
	}
	if _, err := r.Release("switch"); err != nil {
		t.Fatal(err)
	}

	waitToken(t, r, "flush")
	st := e.Status()
	if st.ImmutableMemtable == nil || st.ImmutableMemtable.MemtableGeneration != 1 ||
		!slices.Equal(st.ImmutableMemtable.WalSegmentIDs, []int64{1}) || st.ActiveMemtable.WalSegmentID != 2 ||
		segmentRoles(st)[1] != WALRoleImmutable || len(st.SSTables) != 0 {
		t.Errorf("at %s: immutable %+v active %+v segments %+v sstables %d", fpRotationBeforeFlush,
			st.ImmutableMemtable, st.ActiveMemtable, st.WALSegments, len(st.SSTables))
	}
	if _, err := r.Release("flush"); err != nil {
		t.Fatal(err)
	}
	within(t, "rotating Put", func() {
		if err := <-done; err != nil {
			t.Errorf("Put = %v", err)
		}
	})
}

// TestRotateManualFlush: a manual flush that finds only a non-empty active
// MemTable rotates it and publishes it (§19.2 step 1, §23.1 step 2).
func TestRotateManualFlush(t *testing.T) {
	e := readyEngine(t, testConfig(t))
	ctx := testContext(t)
	if err := e.Put(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	res, err := e.Maintenance().Flush(ctx)
	if err != nil {
		t.Fatalf("Flush = %v", err)
	}
	if len(res.PublishedTableIDs) != 1 || res.FlushedThroughSequence != 1 {
		t.Errorf("flush result %+v, want one table through sequence 1", res)
	}
	st := e.Status()
	if st.ActiveMemtable.MemtableGeneration != 2 || st.ActiveMemtable.WalSegmentID != 2 || st.ImmutableMemtable != nil {
		t.Errorf("after manual flush: active %+v immutable %+v", st.ActiveMemtable, st.ImmutableMemtable)
	}
	if v, ok := mustGet(t, e, "k"); !ok || string(v) != "v" {
		t.Errorf("k = %q %v after flush", v, ok)
	}
}

// TestRotateFailureIsFatal: when the new segment cannot be created the
// mutation gets STORAGE_IO without a sequence, the engine is FAILED, the
// old pair stays ACTIVE and its segment unchanged, and nothing more is
// appended (§10.1, CLAUDE.md §11).
func TestRotateFailureIsFatal(t *testing.T) {
	e, cfg := smallEngine(t)
	ctx := testContext(t)
	if err := e.Put(ctx, []byte("first"), make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	segment := filepath.Join(cfg.DataDir, "lsm", "wal", wal.SegmentFileName(1))
	before, err := os.ReadFile(segment)
	if err != nil {
		t.Fatal(err)
	}
	// tmp/ missing makes CreateExclusive of the new segment fail.
	if err := os.Remove(filepath.Join(cfg.DataDir, "lsm", "tmp")); err != nil {
		t.Fatal(err)
	}
	appends := cfg.Stats.Snapshot().WALAppendAttempts

	var sio *StorageIOError
	if err := e.Put(ctx, []byte("second"), []byte("S")); !errors.As(err, &sio) {
		t.Fatalf("Put = %v, want StorageIOError", err)
	}
	st := e.Status()
	if st.EngineMode != EngineModeFailed || st.LastFatalError == nil || st.LastFatalError.Code != codeStorageIO {
		t.Errorf("mode %s fatal %+v, want FAILED STORAGE_IO", st.EngineMode, st.LastFatalError)
	}
	if st.ImmutableMemtable != nil || st.ActiveMemtable.WalSegmentID != 1 || segmentRoles(st)[1] != WALRoleActive || *st.NextSequence != 2 {
		t.Errorf("old pair changed: active %+v immutable %+v segments %+v nextSequence %d",
			st.ActiveMemtable, st.ImmutableMemtable, st.WALSegments, *st.NextSequence)
	}
	if after, err := os.ReadFile(segment); err != nil || string(after) != string(before) {
		t.Errorf("segment 1 changed after the failed rotation: %v", err)
	}
	if got := cfg.Stats.Snapshot().WALAppendAttempts; got != appends {
		t.Errorf("walAppendAttempts %d -> %d: the mutation reached the WAL", appends, got)
	}
}

// TestRotateBackpressureWhileFlushPaused: with the flush paused on
// sstable.after-write.before-sync, a writer that needs a second rotation
// waits (BACKPRESSURED, backpressuredWriters 1, never a second immutable
// MemTable) and finishes after release, when the flush is published
// (FLS-007 at unit level, §10, §13.2).
func TestRotateBackpressureWhileFlushPaused(t *testing.T) {
	e, _ := smallEngine(t)
	ctx := testContext(t)
	r := useEngineRegistry(t)
	installRegistry(t, r, "flush", `{"name":"sstable.after-write.before-sync","action":"PAUSE","maxTriggers":1}`)
	if err := e.Put(ctx, []byte("old"), make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	if err := e.Put(ctx, []byte("current"), make([]byte, 64)); err != nil { // rotates; generation 1 goes to flush
		t.Fatal(err)
	}
	waitToken(t, r, "flush")
	done := make(chan error, 1)
	go func() { done <- e.Put(ctx, []byte("third"), []byte("T")) }()
	st := waitEngineStatus(t, e, "writer on backpressure", func(st Status) bool { return st.BackpressuredWriters == 1 })
	if st.EngineMode != EngineModeBackpressured || !st.WriteBackpressure || !st.ActiveMemtable.RotationRequired ||
		st.ImmutableMemtable == nil || st.ImmutableMemtable.MemtableGeneration != 1 {
		t.Errorf("during pause: mode %s writeBackpressure %v active %+v immutable %+v",
			st.EngineMode, st.WriteBackpressure, st.ActiveMemtable, st.ImmutableMemtable)
	}
	select {
	case err := <-done:
		t.Fatalf("third Put returned %v before release", err)
	default:
	}
	if _, err := r.Release("flush"); err != nil {
		t.Fatal(err)
	}
	within(t, "third Put", func() {
		if err := <-done; err != nil {
			t.Errorf("third Put = %v", err)
		}
	})
	st = e.Status()
	if st.BackpressuredWriters != 0 || st.ActiveMemtable.MemtableGeneration != 3 || st.ImmutableMemtable == nil ||
		st.ImmutableMemtable.MemtableGeneration != 2 {
		t.Errorf("after release: writers %d active %+v immutable %+v, want generation 2 frozen and 3 active",
			st.BackpressuredWriters, st.ActiveMemtable, st.ImmutableMemtable)
	}
	for _, k := range []string{"old", "current", "third"} {
		if _, ok := mustGet(t, e, k); !ok {
			t.Errorf("%s missing", k)
		}
	}
}
