// Owner: Paja.
//
// mutate_test.go checks the mutation path (spec §9, mutate.go) on a real
// recovered engine over a temporary directory: one synced frame per
// mutation, the MemTable only after Sync, rejections without side effects,
// FAILED after an I/O error, the backpressure wait and sequence
// exhaustion. Every wait is bounded by a context deadline, never proven by
// time.Sleep (CLAUDE.md §0.8).

package engine

import (
	"bytes"
	"context"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/memtable"
	"dlsm/internal/record"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
)

// readyEngine recovers a new database in cfg.DataDir and returns it READY.
func readyEngine(t *testing.T, cfg Config) *Engine {
	t.Helper()
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	if err := e.Recover(testContext(t)); err != nil {
		t.Fatalf("Recover = %v", err)
	}
	return e
}

// activeSegment scans the engine's active WAL segment from disk.
func activeSegment(t *testing.T, e *Engine) wal.ScanResult {
	t.Helper()
	e.engineLock.RLock()
	id := e.wal.WalSegmentID()
	e.engineLock.RUnlock()
	path := filepath.Join(e.cfg.DataDir, "lsm", "wal", wal.SegmentFileName(id))
	res, err := wal.ScanSegment(path, func(wal.Frame) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func mustGet(t *testing.T, e *Engine, key string) ([]byte, bool) {
	t.Helper()
	v, found, err := e.Get(testContext(t), []byte(key))
	if err != nil {
		t.Fatalf("Get(%s) = %v", key, err)
	}
	return v, found
}

// TestMutatePathDurableAndCounted: every acknowledged mutation is one
// frame with the next sequence, synced exactly once (WAL-001), and the
// same state comes back from the WAL after a restart. A DELETE of an
// absent key is a full mutation; an empty value is not a tombstone.
func TestMutatePathDurableAndCounted(t *testing.T) {
	cfg := testConfig(t)
	e := readyEngine(t, cfg)
	ctx := testContext(t)
	binary := []byte{0x00, 0xff, 0x0a, 0x80}
	steps := []struct {
		del        bool
		key, value string
	}{
		{false, "alpha", "A"}, {false, "alpha", string(binary)}, {false, "empty", ""},
		{true, "ghost", ""}, {false, "beta", "B"}, {true, "beta", ""},
	}
	before := cfg.Stats.Snapshot()
	for _, s := range steps {
		var err error
		if s.del {
			err = e.Delete(ctx, []byte(s.key))
		} else {
			err = e.Put(ctx, []byte(s.key), []byte(s.value))
		}
		if err != nil {
			t.Fatalf("mutation %+v = %v", s, err)
		}
	}
	after := cfg.Stats.Snapshot()
	n := int64(len(steps))
	if d := after.WALForcesSucceeded - before.WALForcesSucceeded; d != n {
		t.Errorf("walForcesSucceeded +%d, want +%d (one per mutation)", d, n)
	}
	if d := after.WALAppendsCompleted - before.WALAppendsCompleted; d != n {
		t.Errorf("walAppendsCompleted +%d, want +%d", d, n)
	}
	res := activeSegment(t, e)
	if res.Status != wal.StatusValid || res.Records != len(steps) || res.FirstSequence != 1 || res.LastSequence != n {
		t.Errorf("active segment %+v, want VALID with sequences 1..%d", res, n)
	}
	if st := e.Status(); st.NextSequence == nil || *st.NextSequence != n+1 || st.LastDurableSequence != n {
		t.Errorf("status nextSequence %v lastDurableSequence %d, want %d and %d", st.NextSequence, st.LastDurableSequence, n+1, n)
	}

	check := func(e *Engine, when string) {
		if v, ok := mustGet(t, e, "alpha"); !ok || !bytes.Equal(v, binary) {
			t.Errorf("%s: alpha = %x %v, want %x", when, v, ok, binary)
		}
		if v, ok := mustGet(t, e, "empty"); !ok || len(v) != 0 {
			t.Errorf("%s: empty = %q %v, want present and empty", when, v, ok)
		}
		for _, k := range []string{"beta", "ghost"} {
			if _, ok := mustGet(t, e, k); ok {
				t.Errorf("%s: %s present, want deleted", when, k)
			}
		}
	}
	check(e, "before restart")

	// Close does not flush the MemTable; the restart reads the WAL.
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Stats = stats.New()
	e2 := readyEngine(t, cfg)
	check(e2, "after restart")
	if got := cfg.Stats.Snapshot().WALRecordsReplayed; got != n {
		t.Errorf("walRecordsReplayed = %d, want %d", got, n)
	}
	if err := e2.Put(ctx, []byte("after"), []byte("X")); err != nil {
		t.Fatal(err)
	}
	if res := activeSegment(t, e2); res.FirstSequence != n+1 {
		t.Errorf("first mutation after restart got sequence %d, want %d", res.FirstSequence, n+1)
	}
}

// TestMutateRejectsWithoutSideEffects: an invalid argument and a mutation
// in FAILED take no sequence and write no WAL byte (CLAUDE.md §10-B1).
func TestMutateRejectsWithoutSideEffects(t *testing.T) {
	cfg := testConfig(t)
	e := readyEngine(t, cfg)
	ctx := testContext(t)
	before := cfg.Stats.Snapshot()
	for name, err := range map[string]error{
		"empty key":      e.Put(ctx, nil, []byte("v")),
		"bad key":        e.Put(ctx, []byte("a/b"), []byte("v")),
		"long key":       e.Delete(ctx, bytes.Repeat([]byte("k"), record.MaxKeyLen+1)),
		"value too long": e.Put(ctx, []byte("k"), make([]byte, record.MaxValueLen+1)),
	} {
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := e.Put(cancelled, []byte("k"), []byte("v")); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ctx: %v, want context.Canceled", err)
	}

	e.transition(EngineModeFailed, &FatalError{Code: CategoryChecksum, Message: "test"})
	var nr *NotReadyError
	if err := e.Put(ctx, []byte("k"), []byte("v")); !errors.As(err, &nr) || nr.Lifecycle != LifecycleFailed {
		t.Errorf("Put in FAILED = %v, want NotReadyError FAILED", err)
	}
	if after := cfg.Stats.Snapshot(); after.WALAppendAttempts != before.WALAppendAttempts || after.WALBytesWritten != before.WALBytesWritten {
		t.Errorf("rejected mutations touched the WAL: %+v -> %+v", before, after)
	}
	if st := e.Status(); *st.NextSequence != 1 {
		t.Errorf("nextSequence = %d, want 1 (no sequence used)", *st.NextSequence)
	}
}

// TestMutateIOErrorFails: IO_ERROR before or after the bytes, or before
// Sync, gives this request a StorageIOError, moves the engine to FAILED,
// keeps the candidate out of the MemTable and appends nothing more
// (WAL-004, CLAUDE.md §10-B7).
func TestMutateIOErrorFails(t *testing.T) {
	for _, hook := range []string{"wal.before-append", "wal.after-append.before-sync"} {
		t.Run(hook, func(t *testing.T) {
			cfg := testConfig(t)
			e := readyEngine(t, cfg)
			ctx := testContext(t)
			if err := e.Put(ctx, []byte("base"), []byte("V")); err != nil {
				t.Fatal(err)
			}
			r := failpoint.New(failpoint.Options{TestMode: true, Exit: func(code int) { t.Errorf("unexpected exit %d", code) }})
			installRegistry(t, r, "io", `{"name":"`+hook+`","action":"IO_ERROR"}`)
			fsio.SetHook(failpoint.Hit)
			t.Cleanup(func() { fsio.SetHook(nil) })

			var sio *StorageIOError
			if err := e.Put(ctx, []byte("candidate"), []byte("C")); !errors.As(err, &sio) {
				t.Fatalf("Put = %v, want StorageIOError", err)
			}
			st := e.Status()
			if st.EngineMode != EngineModeFailed || st.LastFatalError == nil || st.LastFatalError.Code != codeStorageIO {
				t.Errorf("engineMode %s lastFatalError %+v, want FAILED STORAGE_IO", st.EngineMode, st.LastFatalError)
			}
			e.engineLock.RLock()
			_, inMemtable := e.view.active.Get([]byte("candidate"))
			e.engineLock.RUnlock()
			if inMemtable {
				t.Error("candidate reached the MemTable without a successful Sync (I2)")
			}
			bytesBefore := cfg.Stats.Snapshot().WALBytesWritten
			var nr *NotReadyError
			if err := e.Delete(ctx, []byte("base")); !errors.As(err, &nr) {
				t.Errorf("next mutation = %v, want NotReadyError", err)
			}
			if got := cfg.Stats.Snapshot().WALBytesWritten; got != bytesBefore {
				t.Errorf("walBytesWritten %d -> %d after FAILED", bytesBefore, got)
			}
		})
	}
}

// backpressured returns a READY engine whose active MemTable reached the
// threshold while an immutable one still exists, so the next mutation
// must wait (§10, CLAUDE.md §10-C3).
func backpressured(t *testing.T) (*Engine, *stats.Counters) {
	t.Helper()
	cfg := testConfig(t)
	cfg.MemtableMaxBytes = 64
	e := readyEngine(t, cfg)
	e.engineLock.Lock()
	imm := memtable.New(e.view.active.MemtableGeneration() + 100)
	imm.Freeze()
	v := *e.view
	v.immutable = imm
	e.setViewLocked(&v)
	e.engineLock.Unlock()
	if err := e.Put(testContext(t), []byte("big"), make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	return e, cfg.Stats
}

// waitWriters waits until the status shows n writers on backpressure.
func waitWriters(t *testing.T, e *Engine, n int64) {
	t.Helper()
	ctx := testContext(t)
	for e.Status().BackpressuredWriters != n {
		select {
		case <-ctx.Done():
			t.Fatalf("backpressuredWriters never reached %d", n)
		default:
		}
	}
}

// TestMutateBackpressure: a writer that needs a rotation while the
// immutable MemTable exists waits without engineLock (reads and status
// go on), BACKPRESSURED and backpressuredWriters are visible, its deadline
// ends the wait with no sequence used, and FAILED wakes it.
func TestMutateBackpressure(t *testing.T) {
	t.Run("deadline", func(t *testing.T) {
		e, c := backpressured(t)
		ctx, cancel := context.WithCancel(testContext(t))
		done := make(chan error, 1)
		go func() { done <- e.Put(ctx, []byte("waiter"), []byte("W")) }()
		waitWriters(t, e, 1)
		st := e.Status()
		if st.EngineMode != EngineModeBackpressured || !st.WriteBackpressure || !st.ActiveMemtable.RotationRequired {
			t.Errorf("status %s writeBackpressure %v rotationRequired %v, want BACKPRESSURED", st.EngineMode, st.WriteBackpressure, st.ActiveMemtable.RotationRequired)
		}
		within(t, "Get during backpressure", func() {
			if _, found, err := e.Get(ctx, []byte("big")); err != nil || !found {
				t.Errorf("Get(big) = %v %v, want found", found, err)
			}
		})
		appends := c.Snapshot().WALAppendAttempts
		cancel()
		var err error
		within(t, "waiting Put", func() { err = <-done })
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Put = %v, want context.Canceled", err)
		}
		if st := e.Status(); st.BackpressuredWriters != 0 || *st.NextSequence != 2 || c.Snapshot().WALAppendAttempts != appends {
			t.Errorf("after timeout: writers %d nextSequence %d, want 0 and 2, no WAL append", st.BackpressuredWriters, *st.NextSequence)
		}
	})
	t.Run("FAILED wakes", func(t *testing.T) {
		e, _ := backpressured(t)
		done := make(chan error, 2)
		for _, k := range []string{"w1", "w2"} {
			go func() { done <- e.Put(testContext(t), []byte(k), []byte("W")) }()
		}
		waitWriters(t, e, 2)
		e.transition(EngineModeFailed, &FatalError{Code: CategoryChecksum, Message: "test"})
		for range 2 {
			var err error
			within(t, "woken Put", func() { err = <-done })
			var nr *NotReadyError
			if !errors.As(err, &nr) || nr.Lifecycle != LifecycleFailed {
				t.Errorf("Put = %v, want NotReadyError FAILED", err)
			}
		}
	})
}

// TestMutateSequenceExhausted: the mutation that takes 2^63-1 is durable
// and succeeds; then nothing is left, the engine is FAILED with
// RANGE_EXHAUSTED, nextSequence is null and later mutations are refused
// (§6).
func TestMutateSequenceExhausted(t *testing.T) {
	e := readyEngine(t, testConfig(t))
	e.engineLock.Lock()
	e.nextSequence = math.MaxInt64
	e.engineLock.Unlock()
	ctx := testContext(t)
	if err := e.Put(ctx, []byte("last"), []byte("L")); err != nil {
		t.Fatalf("Put = %v", err)
	}
	// FAILED refuses reads too (CLAUDE.md §11), so the value is proven on
	// disk below instead.
	var nr *NotReadyError
	if _, _, err := e.Get(ctx, []byte("last")); !errors.As(err, &nr) {
		t.Errorf("Get in FAILED = %v, want NotReadyError", err)
	}
	st := e.Status()
	if st.EngineMode != EngineModeFailed || st.LastFatalError == nil || st.LastFatalError.Code != CategoryRangeExhausted || st.NextSequence != nil {
		t.Errorf("mode %s fatal %+v nextSequence %v, want FAILED RANGE_EXHAUSTED and null", st.EngineMode, st.LastFatalError, st.NextSequence)
	}
	if res := activeSegment(t, e); res.LastSequence != math.MaxInt64 {
		t.Errorf("last synced sequence %d, want 2^63-1", res.LastSequence)
	}
	if err := e.Put(ctx, []byte("more"), nil); !errors.As(err, &nr) {
		t.Errorf("Put after exhaustion = %v, want NotReadyError", err)
	}
}
