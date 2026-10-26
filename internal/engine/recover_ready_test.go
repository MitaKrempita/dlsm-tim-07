// Owner: Boki.
//
// recover_ready_test.go checks recovery steps 12-15 (spec §21.1, §21.3,
// §16.1, §19.2, §20.1, §22; CLAUDE.md §10-B16, E7, G6, H6): a new active
// pair on a fresh segment ID, removal of only empty and covered old
// segments, the view and the maintenance controller, READY only after the
// last step, the status snapshot after recovery and a small CP1-WAL-008
// (DESIGN.md, "Oporavak, koraci 12–15").

package engine

import (
	"errors"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/memtable"
	"dlsm/internal/record"
	"dlsm/internal/wal"
)

// walFiles lists the final segment IDs in lsm/wal, ascending.
func walFiles(t *testing.T, root string) []int64 {
	t.Helper()
	ids, _, err := walCandidates(filepath.Join(root, "lsm", "wal"))
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

// viewImmutable returns the immutable MemTable of the current view, read
// under engineLock.
func viewImmutable(e *Engine) *memtable.MemTable {
	e.engineLock.RLock()
	defer e.engineLock.RUnlock()
	if e.view == nil {
		return nil
	}
	return e.view.immutable
}

func activeSegments(st Status) []int64 {
	var ids []int64
	for _, s := range st.WALSegments {
		if s.Role == WALRoleActive {
			ids = append(ids, s.WalSegmentID)
		}
	}
	return ids
}

func recoverReady(t *testing.T, root string, v volume, o *recoveryOpener) *Engine {
	t.Helper()
	v.build(t, root)
	e := newRecoveryEngine(t, root, o, nil)
	if err := e.Recover(testContext(t)); err != nil {
		t.Fatalf("Recover = %v, want nil (READY)", err)
	}
	return e
}

// TestRecoverReadyLayoutAndStatus: after recovery there is exactly one
// ACTIVE segment, with an ID above every one found (tmp/ included), an
// empty active MemTable of generation 2 over the recovered immutable
// generation 1, and a status snapshot with the segment roles, the
// protecting segment IDs, lastDurableSequence and nextSequence.
func TestRecoverReadyLayoutAndStatus(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	v := walVolume(wantInitialManifest,
		segmentPath(1), segmentBytes(1, putFrame(t, 1, "a", "A1"), putFrame(t, 2, "b", "B")),
		segmentPath(2), segmentBytes(2, delFrame(t, 3, "a"), putFrame(t, 4, "c", "")),
		"lsm/tmp/"+wal.TempSegmentFileName(7), "leftover",
	)
	e := recoverReady(t, root, v, &recoveryOpener{})

	if got := walFiles(t, root); !slices.Equal(got, []int64{1, 2, 8}) {
		t.Errorf("wal/ holds %v, want [1 2 8]", got)
	}
	st := e.Status()
	if st.Lifecycle != LifecycleReady || st.EngineMode != EngineModeServing || st.LastFatalError != nil {
		t.Errorf("state %s/%s %+v, want READY/SERVING", st.Lifecycle, st.EngineMode, st.LastFatalError)
	}
	var roles []string
	for _, s := range st.WALSegments {
		roles = append(roles, s.Role)
	}
	wantIDs := []int64{1, 2, 8}
	var gotIDs []int64
	for _, s := range st.WALSegments {
		gotIDs = append(gotIDs, s.WalSegmentID)
	}
	if !slices.Equal(gotIDs, wantIDs) || !slices.Equal(roles, []string{WALRoleImmutable, WALRoleImmutable, WALRoleActive}) {
		t.Errorf("walSegments %v %v, want %v IMMUTABLE IMMUTABLE ACTIVE", gotIDs, roles, wantIDs)
	}
	am := st.ActiveMemtable
	if am.MemtableGeneration != 2 || am.EntryCount != 0 || am.WalSegmentID != 8 || am.MinSequence != nil {
		t.Errorf("activeMemtable %+v, want empty generation 2 on segment 8", am)
	}
	im := st.ImmutableMemtable
	if im == nil || im.MemtableGeneration != 1 || im.EntryCount != 3 || im.MinSequence != 2 || im.MaxSequence != 4 ||
		!slices.Equal(im.WalSegmentIDs, []int64{1, 2}) {
		t.Errorf("immutableMemtable %+v, want generation 1, 3 entries, 2..4, segments [1 2]", im)
	}
	if st.NextSequence == nil || *st.NextSequence != 5 || st.LastDurableSequence != 4 || st.LastAcceptedSequence != 4 {
		t.Errorf("nextSequence %v, lastDurable %d, lastAccepted %d, want 5, 4, 4", st.NextSequence, st.LastDurableSequence, st.LastAcceptedSequence)
	}
	if e.Maintenance() == nil {
		t.Error("no maintenance controller after READY")
	}

	t.Run("nothing to replay", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "data")
		e := recoverReady(t, root, walVolume(wantInitialManifest, segmentPath(1), segmentBytes(1)), &recoveryOpener{})
		st := e.Status()
		if st.ImmutableMemtable != nil || st.ActiveMemtable.MemtableGeneration != 1 || st.NextSequence == nil || *st.NextSequence != 1 {
			t.Errorf("immutable %+v, active generation %d, nextSequence %v, want none, 1, 1",
				st.ImmutableMemtable, st.ActiveMemtable.MemtableGeneration, st.NextSequence)
		}
		if got := walFiles(t, root); !slices.Equal(got, []int64{2}) || !slices.Equal(activeSegments(st), []int64{2}) {
			t.Errorf("wal/ %v, ACTIVE %v, want only segment 2", got, activeSegments(st))
		}
	})
}

// TestRecoverRemovesEmptyAndCoveredSegments: step 13 removes an empty old
// segment and one fully covered by flushedThroughSequence, and keeps the
// segment that protects the recovered generation (§21.2 step 13).
func TestRecoverRemovesEmptyAndCoveredSegments(t *testing.T) {
	m := `{"formatVersion":1,"generation":3,"nextTableId":2,"flushedThroughSequence":10,"sstables":[` +
		`{"tableId":1,"file":"sst-00000000000000000001.sst","minKey":"a","maxKey":"b","minSequence":1,"maxSequence":10,"entryCount":2,"sizeBytes":9}]}`
	root := filepath.Join(t.TempDir(), "data")
	e := recoverReady(t, root, walVolume(m, referencedFile, referencedTable,
		segmentPath(3), segmentBytes(3, putFrame(t, 8, "a", "x"), putFrame(t, 9, "b", "y"), putFrame(t, 10, "a", "z")),
		segmentPath(4), segmentBytes(4),
		segmentPath(5), segmentBytes(5, putFrame(t, 11, "c", "C"), delFrame(t, 12, "a")),
	), &recoveryOpener{})
	if got := walFiles(t, root); !slices.Equal(got, []int64{5, 6}) {
		t.Errorf("wal/ holds %v, want [5 6]", got)
	}
	st := e.Status()
	if im := st.ImmutableMemtable; im == nil || !slices.Equal(im.WalSegmentIDs, []int64{5}) {
		t.Errorf("immutableMemtable %+v, want protected by [5]", im)
	}
	if !slices.Equal(activeSegments(st), []int64{6}) || *st.NextSequence != 13 {
		t.Errorf("ACTIVE %v, nextSequence %d, want [6] and 13", activeSegments(st), *st.NextSequence)
	}
}

// TestRecoverProtectingSegmentStaysUntilFlush: the segment of the recovered
// generation stays after READY until AfterRecovery's flush is published;
// then it is removed and only the active segment remains (CLAUDE.md
// §11, §10-E7).
func TestRecoverProtectingSegmentStaysUntilFlush(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	tables := &testTables{dir: root, records: map[int64][]record.Record{}, beforeFinalize: func() { <-release }}
	walVolume(wantInitialManifest, segmentPath(1), segmentBytes(1, putFrame(t, 1, "a", "A"), putFrame(t, 2, "b", "B"))).build(t, root)
	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	e.tableIO = tables
	if err := e.Recover(testContext(t)); err != nil {
		t.Fatalf("Recover = %v", err)
	}
	if got := walFiles(t, root); !slices.Equal(got, []int64{1, 2}) || e.Status().ImmutableMemtable == nil {
		t.Fatalf("before the flush: wal/ %v, immutable %+v, want [1 2] and the recovered generation", got, e.Status().ImmutableMemtable)
	}

	once.Do(func() { close(release) })
	ctx := testContext(t)
	for {
		st := e.Status()
		if st.ImmutableMemtable == nil && len(st.WALSegments) == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("flush of the recovered generation did not finish: %+v", st)
		case <-time.After(5 * time.Millisecond): // paces the polling only (CLAUDE.md §10-K1)
		}
	}
	if got := walFiles(t, root); !slices.Equal(got, []int64{2}) {
		t.Errorf("after the flush wal/ holds %v, want only the active segment 2", got)
	}
	if st := e.Status(); st.Manifest.FlushedThroughSequence != 2 || !slices.Equal(activeSegments(st), []int64{2}) {
		t.Errorf("flushedThroughSequence %d, ACTIVE %v, want 2 and [2]", st.Manifest.FlushedThroughSequence, activeSegments(st))
	}
}

// TestRecoverCrashAfterCreateSegment: a start stopped after step 12, 13 or
// 14 leaves an empty segment; the next start removes it, creates exactly
// one ACTIVE segment with a larger ID and rebuilds the same logical state.
func TestRecoverCrashAfterCreateSegment(t *testing.T) {
	control := filepath.Join(t.TempDir(), "control")
	v, _ := tornVolume(t)
	ce := recoverReady(t, control, v, &recoveryOpener{})
	wantReplayed, wantNext := replayed(viewImmutable(ce)), *ce.Status().NextSequence
	for _, k := range []int{12, 13, 14} {
		t.Run("after step "+string(rune('0'+k/10))+string(rune('0'+k%10)), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			v.build(t, root)
			first := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
			rs, err := first.recoverThrough(testContext(t), k)
			if err != nil {
				t.Fatal(err)
			}
			rs.release()
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			if got := walFiles(t, root); !slices.Equal(got, []int64{1, 2, 3}) {
				t.Fatalf("after the stopped start wal/ holds %v, want [1 2 3]", got)
			}

			e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
			if err := e.Recover(testContext(t)); err != nil {
				t.Fatalf("Recover = %v", err)
			}
			st := e.Status()
			if got := walFiles(t, root); !slices.Equal(got, []int64{1, 2, 4}) || !slices.Equal(activeSegments(st), []int64{4}) {
				t.Errorf("wal/ %v, ACTIVE %v, want [1 2 4] and [4]: the abandoned segment 3 is removed", got, activeSegments(st))
			}
			if got := replayed(viewImmutable(e)); !slices.Equal(got, wantReplayed) || *st.NextSequence != wantNext {
				t.Errorf("replayed %v, nextSequence %d, want %v and %d", got, *st.NextSequence, wantReplayed, wantNext)
			}
		})
	}
}

// TestRecoverReadyOnlyAfterAllSteps: no start reports READY before step 15
// (I9); a manifest with tables and no validator never becomes READY and
// creates no new segment.
func TestRecoverReadyOnlyAfterAllSteps(t *testing.T) {
	for _, k := range []int{11, 12, 13, 14} {
		root := filepath.Join(t.TempDir(), "data")
		v, _ := tornVolume(t)
		v.build(t, root)
		e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
		rs, err := e.recoverThrough(testContext(t), k)
		if err != nil {
			t.Fatal(err)
		}
		if st := e.Status(); st.Lifecycle != LifecycleRecovering || e.Maintenance() != nil {
			t.Errorf("after step %d: lifecycle %s, maintenance %v, want RECOVERING and none", k, st.Lifecycle, e.Maintenance())
		}
		rs.release()
	}

	root := filepath.Join(t.TempDir(), "data")
	walVolume(recoveryManifest, referencedFile, referencedTable,
		segmentPath(1), segmentBytes(1, putFrame(t, 4, "z", "Z"))).build(t, root)
	e := newRecoveryEngine(t, root, nil, nil)
	var fatal *FatalError
	if err := e.Recover(testContext(t)); !errors.As(err, &fatal) {
		t.Fatalf("Recover = %v, want *FatalError", err)
	}
	if st := e.Status(); st.Lifecycle != LifecycleFailed || e.Maintenance() != nil {
		t.Errorf("lifecycle %s, maintenance %v, want FAILED and none", st.Lifecycle, e.Maintenance())
	}
	if got := walFiles(t, root); !slices.Equal(got, []int64{1}) {
		t.Errorf("wal/ holds %v, want only [1]", got)
	}
}

// TestRecoverWAL008Small is CP1-WAL-008 without a process: the test copy
// crashes on recovery.after-manifest-load, recovery.after-wal-tail-truncate,
// recovery.after-wal-replay.before-ready and the replay hook again, then
// starts without a rule. No interrupted start is READY, the WAL never grows
// and is cut once, exactly at the torn frame, and the final state equals
// the control copy recovered without a crash.
func TestRecoverWAL008Small(t *testing.T) {
	v, validEnd := tornVolume(t)
	control := filepath.Join(t.TempDir(), "control")
	ce := recoverReady(t, control, v, &recoveryOpener{})
	wantReplayed, wantNext := replayed(viewImmutable(ce)), *ce.Status().NextSequence
	seg1 := fileSize(t, control, segmentPath(1))

	root := filepath.Join(t.TempDir(), "data")
	v.build(t, root)
	torn := fileSize(t, root, segmentPath(2))
	var truncated int64
	for i, hook := range []string{manifestLoadFailpoint, walTailTruncateFailpoint, walReplayFailpoint, walReplayFailpoint} {
		exited := make(chan int, 1)
		r := failpoint.New(failpoint.Options{TestMode: true, Exit: func(code int) {
			exited <- code
			runtime.Goexit()
		}})
		installRegistry(t, r, "crash", `{"name":"`+hook+`","action":"CRASH"}`)
		e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
		within(t, "Recover with CRASH", func() { e.Recover(testContext(t)) })
		select {
		case <-exited:
		default:
			t.Fatalf("start %d: %s did not crash", i+1, hook)
		}
		if lc := e.Lifecycle(); lc == LifecycleReady {
			t.Errorf("start %d: READY during an interrupted recovery", i+1)
		}
		truncated += e.cfg.Stats.Snapshot().WALTornTailsTruncated
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		failpoint.SetDefault(nil)

		wantSeg2 := validEnd
		if i == 0 {
			wantSeg2 = torn // the tail is cut only from the second start on
		}
		if got := walFiles(t, root); !slices.Equal(got, []int64{1, 2}) {
			t.Errorf("start %d: wal/ holds %v, want [1 2]: no segment before step 12", i+1, got)
		}
		if s1, s2 := fileSize(t, root, segmentPath(1)), fileSize(t, root, segmentPath(2)); s1 != seg1 || s2 != wantSeg2 {
			t.Errorf("start %d: segments %d and %d B, want %d and %d", i+1, s1, s2, seg1, wantSeg2)
		}
	}

	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	if err := e.Recover(testContext(t)); err != nil {
		t.Fatalf("final Recover = %v", err)
	}
	truncated += e.cfg.Stats.Snapshot().WALTornTailsTruncated
	st := e.Status()
	if st.Lifecycle != LifecycleReady || len(activeSegments(st)) != 1 {
		t.Errorf("final: lifecycle %s, ACTIVE %v, want READY and one", st.Lifecycle, activeSegments(st))
	}
	if got := replayed(viewImmutable(e)); !slices.Equal(got, wantReplayed) || *st.NextSequence != wantNext {
		t.Errorf("final: replayed %v, nextSequence %d, want the control %v and %d", got, *st.NextSequence, wantReplayed, wantNext)
	}
	if fileSize(t, root, segmentPath(1)) != seg1 || fileSize(t, root, segmentPath(2)) != validEnd || truncated != 1 {
		t.Errorf("final: segments %d and %d B, truncated %d times, want %d, %d and once",
			fileSize(t, root, segmentPath(1)), fileSize(t, root, segmentPath(2)), truncated, seg1, validEnd)
	}
	if !reflect.DeepEqual(st.WALSegments[:2], ce.Status().WALSegments[:2]) {
		t.Errorf("final old segments %+v differ from the control %+v", st.WALSegments[:2], ce.Status().WALSegments[:2])
	}
}
