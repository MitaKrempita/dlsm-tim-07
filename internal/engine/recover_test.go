// Owner: Boki.
//
// recover_test.go checks recovery steps 1-6 (spec §21.1, §21.2, §21.4,
// §18.2, §18.3, §26.2): every referenced table is validated before
// anything is removed, the allocators see the names in tmp/ before they
// are removed, only temporary and orphan files are removed and counted,
// a crash after any step leaves a volume the next start recovers to the
// same result, and recovery.after-manifest-load is reached once per
// start (DESIGN.md, "Oporavak i politika oštećenja"). Every case runs on
// its own temporary directory, without a real service. File system
// results count only in the Linux container (CLAUDE.md §10-A19).

package engine

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/wal"
)

const (
	// referencedTable is the content of table 1; the manifest's sizeBytes
	// is its length.
	referencedTable  = "table-one"
	recoveryManifest = `{"formatVersion":1,"generation":1,"nextTableId":2,"flushedThroughSequence":3,"sstables":[` +
		`{"tableId":1,"file":"sst-00000000000000000001.sst","minKey":"a","maxKey":"b","minSequence":1,"maxSequence":3,"entryCount":2,"sizeBytes":9}]}`
	exhaustedID = "09223372036854775807" // 2^63-1 with 20 digits
)

var (
	referencedFile = "lsm/sst/" + manifest.TableFileName(1)
	orphanFile     = "lsm/sst/" + manifest.TableFileName(7)
	// recoveryTemporaries are the four temporary files of every kind; the
	// IDs 42 and 50 exist only here.
	recoveryTemporaries = []string{
		"lsm/tmp/" + manifest.TempManifestFileName(5),
		"lsm/tmp/" + wal.TempSegmentFileName(50),
		"lsm/tmp/node.json.tmp",
		"lsm/tmp/" + manifest.TableFileName(42) + ".tmp",
	}
	// recoveryUnrecognized are names recovery leaves alone and logs.
	recoveryUnrecognized = []string{"lsm/tmp/junk", "lsm/sst/notes.txt", "lsm/wal/stray.log"}
)

// recoveryVolume is an existing database: one referenced table, a valid
// orphan table, the four temporary files, a final empty WAL segment 3 and
// three unrecognized names.
func recoveryVolume() volume {
	v := volume{dirs: allDirs, files: files(
		"node.json", wantNodeJSON,
		"lsm/MANIFEST.json", recoveryManifest,
		referencedFile, referencedTable,
		orphanFile, referencedTable,
		"lsm/wal/"+wal.SegmentFileName(3), string(wal.EncodeHeader(3)),
	)}
	for _, rel := range append(slices.Clone(recoveryTemporaries), recoveryUnrecognized...) {
		v.files[rel] = "leftover " + rel
	}
	return v
}

// recoveredTree is recoveryVolume after steps 1-6: the temporary files and
// the orphan are gone, everything else is byte for byte as before.
func recoveredTree(t *testing.T) map[string]string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "expected")
	recoveryVolume().build(t, root)
	for _, rel := range append(slices.Clone(recoveryTemporaries), orphanFile) {
		if err := os.Remove(filepath.Join(root, filepath.FromSlash(rel))); err != nil {
			t.Fatal(err)
		}
	}
	return treeSnapshot(t, root)
}

// categoryError is a validator error with a stable category, as
// internal/sstable will return.
type categoryError struct{ category string }

func (e categoryError) Error() string    { return "fake table: " + e.category }
func (e categoryError) Category() string { return e.category }

// recoveryOpener replaces openTable. Every table it returns is a fakeTable
// with the manifest entry, changed by edit when set.
type recoveryOpener struct {
	mu     sync.Mutex
	opened []*fakeTable
	err    error
	edit   func(*manifest.Table)
	onOpen func()
}

func (o *recoveryOpener) open(entry manifest.Table) (Table, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.onOpen != nil {
		o.onOpen()
	}
	if o.err != nil {
		return nil, o.err
	}
	if o.edit != nil {
		o.edit(&entry)
	}
	ft := &fakeTable{meta: entry}
	o.opened = append(o.opened, ft)
	return ft, nil
}

// assertAllClosed: every table opened in step 4 was closed exactly once.
func (o *recoveryOpener) assertAllClosed(t *testing.T) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, ft := range o.opened {
		if n := ft.closes.Load(); n != 1 {
			t.Errorf("table %d closed %d times, want 1", ft.meta.TableID, n)
		}
	}
}

func newRecoveryEngine(t *testing.T, root string, o *recoveryOpener, logBuf *bytes.Buffer) *Engine {
	t.Helper()
	e := newInitEngine(t, root, logBuf)
	if o != nil {
		e.openTable = o.open
		e.tableIO = noTableIO{}
	}
	return e
}

var errNoTableIO = errors.New("engine test: no TableIO")

// noTableIO is the TableIO of engines whose tables come from a fake
// opener: the flush of the recovered generation, queued right after READY,
// fails at NewBuilder, so the state recovery left (the immutable
// generation and the WAL segments it protects) stays for the assertions.
type noTableIO struct{}

func (noTableIO) NewBuilder(context.Context, int64, int64) (TableBuilder, error) {
	return nil, errNoTableIO
}

func (noTableIO) Open(manifest.Table) (record.Iterator, error) { return nil, errNoTableIO }

// TestRecoverValidatesBeforeCleanup: every corruption of the manifest or a
// referenced table and every exhausted ID is FAILED with its category, and
// the volume is byte for byte unchanged: temporary and orphan files are
// still there (§21.2 step 4, CLAUDE.md §10-G2).
func TestRecoverValidatesBeforeCleanup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		change   func(v volume)
		opener   *recoveryOpener // nil keeps the production openTable
		code     string
		contains string
	}{
		{name: "invalid manifest", code: CategoryManifestInvalid, opener: &recoveryOpener{},
			change: func(v volume) {
				v.files["lsm/MANIFEST.json"] = strings.Replace(recoveryManifest, `"maxSequence":3`, `"maxSequence":4`, 1)
			}},
		{name: "referenced table missing", code: CategoryReferencedFileMissing, opener: &recoveryOpener{},
			change: func(v volume) { delete(v.files, referencedFile) }, contains: referencedFile},
		{name: "metadata differs", code: CategoryManifestTableMismatch,
			opener: &recoveryOpener{edit: func(m *manifest.Table) { m.EntryCount++ }}, contains: "entryCount"},
		{name: "corrupt data block", code: CategoryDataBlock,
			opener: &recoveryOpener{err: categoryError{CategoryDataBlock}}},
		{name: "production opener validates the bytes", code: CategoryFooter,
			contains: manifest.TableFileName(1)},
		{name: "tableId exhausted", code: CategoryRangeExhausted, opener: &recoveryOpener{},
			change:   func(v volume) { v.files["lsm/tmp/sst-"+exhaustedID+".sst.tmp"] = "x" },
			contains: "tableId exhausted: lsm/tmp/sst-" + exhaustedID + ".sst.tmp"},
		{name: "walSegmentId exhausted", code: CategoryRangeExhausted, opener: &recoveryOpener{},
			change:   func(v volume) { v.files["lsm/tmp/wal-"+exhaustedID+".log.tmp"] = "x" },
			contains: "walSegmentId exhausted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := recoveryVolume()
			if tc.change != nil {
				tc.change(v)
			}
			root := filepath.Join(t.TempDir(), "data")
			v.build(t, root)
			before := treeSnapshot(t, root)
			e := newRecoveryEngine(t, root, tc.opener, nil)

			err := e.Recover(testContext(t))
			var fatal *FatalError
			if !errors.As(err, &fatal) || fatal.Code != tc.code {
				t.Fatalf("Recover = %v, want *FatalError %s", err, tc.code)
			}
			st := e.Status()
			if st.Lifecycle != LifecycleFailed || st.LastFatalError == nil || st.LastFatalError.Code != tc.code {
				t.Errorf("status %s %+v, want FAILED %s", st.Lifecycle, st.LastFatalError, tc.code)
			}
			if st.LastFatalError != nil {
				if !strings.Contains(st.LastFatalError.Message, tc.contains) || strings.Contains(st.LastFatalError.Message, root) {
					t.Errorf("message %q: want %q and no absolute path", st.LastFatalError.Message, tc.contains)
				}
				if fatal.Message != st.LastFatalError.Message {
					t.Errorf("returned message %q differs from lastFatalError %q", fatal.Message, st.LastFatalError.Message)
				}
			}
			if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
				t.Errorf("volume changed before validation finished:\nbefore %v\n after %v", before, after)
			}
			if s := e.cfg.Stats.Snapshot(); s.TemporaryFilesRemoved != 0 || s.OrphanFilesRemoved != 0 {
				t.Errorf("removed %d temporary, %d orphan, want 0", s.TemporaryFilesRemoved, s.OrphanFilesRemoved)
			}
			if tc.opener != nil {
				tc.opener.assertAllClosed(t)
			}
		})
	}
}

// TestRecoverRemovesOnlyTemporaryAndOrphan: a valid orphan table is
// removed, the referenced table never; the four temporary files go, the
// WAL and unrecognized names stay; the counters count what was removed
// (§21.2 steps 5-6, CLAUDE.md §10-G3, G4, G11). The full start then also
// replaces the empty segment 3 by a new active segment 51 (steps 12-13)
// and becomes READY; the referenced table stays open in the view until
// Close.
func TestRecoverRemovesOnlyTemporaryAndOrphan(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	recoveryVolume().build(t, root)
	o := &recoveryOpener{}
	var logBuf bytes.Buffer
	e := newRecoveryEngine(t, root, o, &logBuf)

	if err := e.Recover(testContext(t)); err != nil {
		t.Fatalf("Recover = %v, want nil (READY)", err)
	}
	want := recoveredTree(t)
	delete(want, "lsm/wal/"+wal.SegmentFileName(3))
	want["lsm/wal/"+wal.SegmentFileName(51)] = "file:" + string(wal.EncodeHeader(51))
	if got := treeSnapshot(t, root); !reflect.DeepEqual(got, want) {
		t.Errorf("layout:\n got %v\nwant %v", got, want)
	}
	if s := e.cfg.Stats.Snapshot(); s.TemporaryFilesRemoved != 4 || s.OrphanFilesRemoved != 1 {
		t.Errorf("removed %d temporary, %d orphan, want 4 and 1", s.TemporaryFilesRemoved, s.OrphanFilesRemoved)
	}
	st := e.Status()
	if st.Lifecycle != LifecycleReady || st.EngineMode != EngineModeServing || st.LastFatalError != nil {
		t.Errorf("state %s/%s %+v, want READY/SERVING without fatal error", st.Lifecycle, st.EngineMode, st.LastFatalError)
	}
	if len(o.opened) != 1 || o.opened[0].closes.Load() != 0 {
		t.Errorf("opened %d tables, want the one referenced, still open in the view", len(o.opened))
	}
	if err := e.Close(); err != nil { // stops the maintenance worker before the log is read
		t.Fatal(err)
	}
	for _, rel := range recoveryUnrecognized {
		if !strings.Contains(logBuf.String(), `"msg":"recovery.file.unrecognized","path":"`+rel+`"`) {
			t.Errorf("log lacks recovery.file.unrecognized for %s:\n%s", rel, logBuf.String())
		}
	}
	o.assertAllClosed(t)

	t.Run("empty manifest needs no validator", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "data")
		volume{dirs: allDirs, files: files("node.json", wantNodeJSON, "lsm/MANIFEST.json", wantInitialManifest,
			"lsm/wal/"+wal.SegmentFileName(3), string(wal.EncodeHeader(3)))}.build(t, root)
		e := newRecoveryEngine(t, root, nil, nil)
		if err := e.Recover(testContext(t)); err != nil {
			t.Fatalf("Recover = %v, want nil", err)
		}
		if st := e.Status(); st.Lifecycle != LifecycleReady {
			t.Errorf("lifecycle %s, want READY", st.Lifecycle)
		}
	})
}

// TestRecoverAllocatorsSeeTmpNames: the next WAL ID and the next tableId
// are above every syntactically valid name in wal/, sst/ and tmp/, read
// before step 6 removes the temporary ones (§18.3, CLAUDE.md §10-B17, E3).
func TestRecoverAllocatorsSeeTmpNames(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	recoveryVolume().build(t, root)
	o := &recoveryOpener{}
	e := newRecoveryEngine(t, root, o, nil)

	rs, err := e.recoverThrough(testContext(t), 6)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.release()
	if rs.nextTableID != 43 || rs.nextWALSegmentID != 51 {
		t.Errorf("nextTableID %d, nextWALSegmentID %d, want 43 and 51", rs.nextTableID, rs.nextWALSegmentID)
	}
	if rs.allocator == nil || rs.allocator.Next() != 43 {
		t.Errorf("allocator %v, want next tableId 43", rs.allocator)
	}
	if !slices.Equal(rs.walSegmentIDs, []int64{3}) {
		t.Errorf("WAL candidates %v, want [3]", rs.walSegmentIDs)
	}
	if len(rs.tables) != 1 || rs.tables[0].TableID() != 1 {
		t.Errorf("tables %v, want table 1", rs.tables)
	}
	for _, rel := range recoveryTemporaries {
		if _, err := os.Lstat(filepath.Join(root, filepath.FromSlash(rel))); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still exists (%v)", rel, err)
		}
	}
}

// TestRecoverCrashAfterEachStepIsIdempotent: a start stopped after step k
// (steps 1-3 are one unit and change nothing on an existing volume) and a
// second full start give the layout of one uninterrupted start; the files
// removed by both starts add up to the same counts (§21.2 step 6, I6,
// CLAUDE.md §10-G7). The second start computes the IDs from what is still
// on disk (§16.1, §18.3): while a temporary file survives, the same 43 and
// 51; after a complete step 6 only the manifest (nextTableId 2) and
// segment 3 are left. An ID that existed only in a removed temporary file
// was never published, so handing it out again collides with nothing.
func TestRecoverCrashAfterEachStepIsIdempotent(t *testing.T) {
	want := recoveredTree(t)
	for _, k := range []int{3, 4, 5, 6} {
		t.Run("after step "+string(rune('0'+k)), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			recoveryVolume().build(t, root)
			first := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
			rs, err := first.recoverThrough(testContext(t), k)
			if err != nil {
				t.Fatal(err)
			}
			rs.release()
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			wantTable, wantWAL := int64(43), int64(51)
			if k == 6 {
				wantTable, wantWAL = 2, 4
			}
			s := first.cfg.Stats.Snapshot()
			assertRecoversTo(t, root, want, wantTable, wantWAL, s.TemporaryFilesRemoved, s.OrphanFilesRemoved)
		})
	}
	t.Run("in the middle of step 6", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "data")
		recoveryVolume().build(t, root)
		// The first temporary file Classify lists, as if the crash came
		// right after its removal.
		if err := os.Remove(filepath.Join(root, filepath.FromSlash(recoveryTemporaries[0]))); err != nil {
			t.Fatal(err)
		}
		assertRecoversTo(t, root, want, 43, 51, 1, 0)
	})
}

// assertRecoversTo runs a full start on root and checks the layout, the
// next tableId and walSegmentId, and that removedTmp/removedOrphan earlier
// plus this start removed 4 temporary files and 1 orphan.
func assertRecoversTo(t *testing.T, root string, want map[string]string, wantTable, wantWAL, removedTmp, removedOrphan int64) {
	t.Helper()
	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	rs, err := e.recoverThrough(testContext(t), 6)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.release()
	if got := treeSnapshot(t, root); !reflect.DeepEqual(got, want) {
		t.Errorf("layout:\n got %v\nwant %v", got, want)
	}
	if rs.nextTableID != wantTable || rs.nextWALSegmentID != wantWAL || !slices.Equal(rs.walSegmentIDs, []int64{3}) {
		t.Errorf("nextTableID %d, nextWALSegmentID %d, WAL %v, want %d, %d, [3]",
			rs.nextTableID, rs.nextWALSegmentID, rs.walSegmentIDs, wantTable, wantWAL)
	}
	s := e.cfg.Stats.Snapshot()
	if removedTmp+s.TemporaryFilesRemoved != 4 || removedOrphan+s.OrphanFilesRemoved != 1 {
		t.Errorf("removed %d+%d temporary, %d+%d orphan, want 4 and 1",
			removedTmp, s.TemporaryFilesRemoved, removedOrphan, s.OrphanFilesRemoved)
	}
}

// installRegistry makes r the process registry until the test ends.
func installRegistry(t *testing.T, r *failpoint.Registry, token, rule string) {
	t.Helper()
	spec, err := failpoint.ParseRule([]byte(rule))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Put(token, spec); err != nil {
		t.Fatal(err)
	}
	failpoint.SetDefault(r)
	t.Cleanup(func() { failpoint.SetDefault(nil) })
}

// TestRecoverCrashAtManifestLoadHook: CRASH on recovery.after-manifest-load
// stops before cleanup, so the volume is unchanged; a start without the
// rule then recovers it (§26.2). The exit function ends the recovering
// goroutine with runtime.Goexit, so nothing after the hook runs.
func TestRecoverCrashAtManifestLoadHook(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	recoveryVolume().build(t, root)
	before := treeSnapshot(t, root)
	exited := make(chan int, 1)
	r := failpoint.New(failpoint.Options{TestMode: true, Exit: func(code int) {
		exited <- code
		runtime.Goexit()
	}})
	installRegistry(t, r, "crash", `{"name":"recovery.after-manifest-load","action":"CRASH"}`)

	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	returned := false
	within(t, "Recover with CRASH", func() {
		e.Recover(testContext(t))
		returned = true
	})
	select {
	case code := <-exited:
		if code != failpoint.CrashExitCode {
			t.Errorf("exit code %d, want %d", code, failpoint.CrashExitCode)
		}
	default:
		t.Fatal("recovery.after-manifest-load did not crash")
	}
	if returned {
		t.Error("Recover continued after CRASH")
	}
	if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
		t.Errorf("volume changed before the hook:\nbefore %v\n after %v", before, after)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	failpoint.SetDefault(nil)
	assertRecoversTo(t, root, recoveredTree(t), 43, 51, 0, 0)
}

// TestRecoverReachesManifestLoadHookOnce: every start reaches
// recovery.after-manifest-load exactly once, also a new database and the
// partial state (c) (DESIGN.md, "Oporavak, koraci 1–6").
func TestRecoverReachesManifestLoadHookOnce(t *testing.T) {
	r := failpoint.New(failpoint.Options{TestMode: true, Exit: func(code int) { t.Errorf("unexpected exit %d", code) }})
	// afterHits is never passed: the rule only counts arrivals.
	installRegistry(t, r, "count", `{"name":"recovery.after-manifest-load","action":"PAUSE","afterHits":1000000}`)

	for _, tc := range []struct {
		name string
		v    *volume
	}{
		{"existing database", func() *volume { v := recoveryVolume(); return &v }()},
		{"new database", nil},
		{"partial state (c)", &volume{dirs: allDirs, files: files("node.json", wantNodeJSON, "lsm/MANIFEST.json", wantInitialManifest)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			if tc.v != nil {
				tc.v.build(t, root)
			}
			hits := r.Get("count").Hits
			e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
			if err := e.Recover(testContext(t)); err != nil {
				t.Fatalf("Recover = %v, want nil (READY)", err)
			}
			if got := r.Get("count").Hits - hits; got != 1 {
				t.Errorf("hook reached %d times, want 1", got)
			}
		})
	}
}

// TestRecoverContext: a cancelled ctx stops recovery only between steps,
// leaves RECOVERING and returns ctx.Err(); cancelled before the call,
// nothing is touched, cancelled during step 4, nothing is removed.
func TestRecoverContext(t *testing.T) {
	t.Run("cancelled before", func(t *testing.T) {
		e := newTestEngine(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := e.Recover(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Recover = %v, want context.Canceled", err)
		}
		if st := e.Status(); st.Lifecycle != LifecycleRecovering || st.LastFatalError != nil {
			t.Errorf("state %s %+v, want RECOVERING", st.Lifecycle, st.LastFatalError)
		}
		if _, err := os.Lstat(e.cfg.DataDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("DataDir touched: %v", err)
		}
	})
	t.Run("cancelled during step 4", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "data")
		recoveryVolume().build(t, root)
		before := treeSnapshot(t, root)
		ctx, cancel := context.WithCancel(testContext(t))
		defer cancel()
		o := &recoveryOpener{onOpen: cancel}
		e := newRecoveryEngine(t, root, o, nil)
		if err := e.Recover(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Recover = %v, want context.Canceled", err)
		}
		if st := e.Status(); st.Lifecycle != LifecycleRecovering || st.LastFatalError != nil {
			t.Errorf("state %s %+v, want RECOVERING", st.Lifecycle, st.LastFatalError)
		}
		if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
			t.Errorf("volume changed:\nbefore %v\n after %v", before, after)
		}
		o.assertAllClosed(t)
	})
}

// TestRecoverTwice: a second Recover returns an error and changes neither
// the status nor the volume.
func TestRecoverTwice(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	recoveryVolume().build(t, root)
	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	if err := e.Recover(testContext(t)); err != nil {
		t.Fatalf("first Recover = %v, want nil (READY)", err)
	}
	tree, st := treeSnapshot(t, root), e.Status()
	if err := e.Recover(testContext(t)); !errors.Is(err, errRecoverCalled) {
		t.Fatalf("second Recover = %v, want errRecoverCalled", err)
	}
	if !reflect.DeepEqual(treeSnapshot(t, root), tree) || !reflect.DeepEqual(e.Status(), st) {
		t.Error("second Recover changed the volume or the status")
	}
}
