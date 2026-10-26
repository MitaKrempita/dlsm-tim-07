// Owner: Boki.
//
// recover_wal_test.go checks recovery steps 7-11 (spec §21.1-§21.3, §16.4,
// §6, §26.2; CLAUDE.md §10-B10-B14, G5-G7, G11): segments in numeric ID
// order, every segment validated before any tail is cut, strictly
// increasing sequences across segments, a torn tail only in the last
// segment, one recovered immutable generation, the next sequence above
// every valid frame, and the two WAL hooks once per start (DESIGN.md,
// "Oporavak, koraci 7–11"). Segments are written with the production
// encoder; the scenario WAL-007 uses an independent builder.

package engine

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/wal"
)

func walFrame(t *testing.T, kind wal.Kind, seq int64, key, value string) []byte {
	t.Helper()
	b, err := wal.EncodeFrame(wal.Frame{Kind: kind, MutationSequence: seq, Key: []byte(key), Value: []byte(value)})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func putFrame(t *testing.T, seq int64, key, value string) []byte {
	t.Helper()
	return walFrame(t, wal.KindPut, seq, key, value)
}

func delFrame(t *testing.T, seq int64, key string) []byte {
	t.Helper()
	return walFrame(t, wal.KindDelete, seq, key, "")
}

// segmentBytes is the header of walSegmentID followed by frames.
func segmentBytes(walSegmentID int64, frames ...[]byte) string {
	b := wal.EncodeHeader(walSegmentID)
	for _, f := range frames {
		b = append(b, f...)
	}
	return string(b)
}

func segmentPath(walSegmentID int64) string { return "lsm/wal/" + wal.SegmentFileName(walSegmentID) }

// walVolume is an existing database with manifestJSON plus the given
// files (relative path, content pairs).
func walVolume(manifestJSON string, kv ...string) volume {
	v := volume{dirs: allDirs, files: files(kv...)}
	v.files["node.json"] = wantNodeJSON
	v.files["lsm/MANIFEST.json"] = manifestJSON
	return v
}

// replayed lists a MemTable's records in key order as "key@seq=PUT:value"
// or "key@seq=DELETE"; nil for no table.
func replayed(m interface {
	Iterator(start, end []byte) record.Iterator
}) []string {
	if reflect.ValueOf(m).IsNil() {
		return nil
	}
	var out []string
	it := m.Iterator(nil, nil)
	defer it.Close()
	for it.Next() {
		r := it.Record()
		s := fmt.Sprintf("%s@%d=%s", r.Key, r.MutationSequence, r.Kind)
		if r.Kind == record.KindPut {
			s += ":" + string(r.Value)
		}
		out = append(out, s)
	}
	return out
}

func segmentIDs(segments []walSegment) []int64 {
	ids := make([]int64, 0, len(segments))
	for _, s := range segments {
		ids = append(ids, s.walSegmentID)
	}
	return ids
}

func fileSize(t *testing.T, root, rel string) int64 {
	t.Helper()
	info, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// recoverWAL builds v under root and runs steps 1-11 on it.
func recoverWAL(t *testing.T, root string, v volume) (*Engine, *recoveryState) {
	t.Helper()
	v.build(t, root)
	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	rs, err := e.recoverThrough(testContext(t), 11)
	if err != nil {
		t.Fatalf("recoverThrough(11) = %v", err)
	}
	t.Cleanup(func() { rs.closeTables() })
	return e, rs
}

// TestRecoverWorkedExample is the example of §21.2: manifest generation 12
// with flushedThroughSequence 40 and two tables, covered segment 5 with
// 38-40, segment 6 with 41-47 and a strict prefix of the frame for 48. The
// prefix is cut to the start of 48, only 41-47 are replayed, and the next
// sequence is 48 again (§6: the torn 48 was never durable).
func TestRecoverWorkedExample(t *testing.T) {
	table1, table2 := "table-one", "table-two!"
	m := fmt.Sprintf(`{"formatVersion":1,"generation":12,"nextTableId":3,"flushedThroughSequence":40,"sstables":[`+
		`{"tableId":1,"file":"%s","minKey":"a","maxKey":"m","minSequence":1,"maxSequence":20,"entryCount":5,"sizeBytes":%d},`+
		`{"tableId":2,"file":"%s","minKey":"b","maxKey":"z","minSequence":21,"maxSequence":40,"entryCount":7,"sizeBytes":%d}]}`,
		manifest.TableFileName(1), len(table1), manifest.TableFileName(2), len(table2))
	var frames6 [][]byte
	for seq := int64(41); seq <= 47; seq++ {
		frames6 = append(frames6, putFrame(t, seq, fmt.Sprintf("k%02d", seq), "v"))
	}
	valid6 := segmentBytes(6, frames6...)
	torn := putFrame(t, 48, "k48", "value-of-48")[:12]
	v := walVolume(m,
		"lsm/sst/"+manifest.TableFileName(1), table1,
		"lsm/sst/"+manifest.TableFileName(2), table2,
		segmentPath(5), segmentBytes(5, putFrame(t, 38, "old", "x"), putFrame(t, 39, "old", "y"), delFrame(t, 40, "old")),
		segmentPath(6), valid6+string(torn),
	)
	root := filepath.Join(t.TempDir(), "data")
	e, rs := recoverWAL(t, root, v)

	if got := fileSize(t, root, segmentPath(6)); got != int64(len(valid6)) {
		t.Errorf("segment 6 size %d, want %d (start of frame 48)", got, len(valid6))
	}
	s := e.cfg.Stats.Snapshot()
	if s.WALTornTailsTruncated != 1 || s.WALRecordsReplayed != 7 {
		t.Errorf("walTornTailsTruncated %d, walRecordsReplayed %d, want 1 and 7", s.WALTornTailsTruncated, s.WALRecordsReplayed)
	}
	if rs.nextSequence != 48 || rs.lastDurableSequence != 47 {
		t.Errorf("nextSequence %d, lastDurableSequence %d, want 48 and 47", rs.nextSequence, rs.lastDurableSequence)
	}
	if rs.immutable == nil {
		t.Fatal("no recovered immutable MemTable")
	}
	minSeq, maxSeq, _ := rs.immutable.SequenceRange()
	if rs.immutable.MemtableGeneration() != 1 || !rs.immutable.Frozen() || rs.immutable.EntryCount() != 7 || minSeq != 41 || maxSeq != 47 {
		t.Errorf("immutable gen %d frozen %v entries %d seq %d..%d, want 1 true 7 41..47",
			rs.immutable.MemtableGeneration(), rs.immutable.Frozen(), rs.immutable.EntryCount(), minSeq, maxSeq)
	}
	if _, found := rs.immutable.Get([]byte("old")); found {
		t.Error("covered sequences 38-40 were replayed")
	}
	if got := segmentIDs(rs.immutableSegments); !slices.Equal(got, []int64{6}) {
		t.Fatalf("segments protecting the immutable generation %v, want [6]", got)
	}
	if seg := rs.immutableSegments[0]; seg.role != WALRoleImmutable || seg.minSequence != 41 || seg.maxSequence != 47 || seg.sizeBytes != int64(len(valid6)) {
		t.Errorf("segment 6 = %+v, want IMMUTABLE 41..47 size %d", seg, len(valid6))
	}
	if st := e.Status(); st.Lifecycle != LifecycleRecovering || st.LastFatalError != nil {
		t.Errorf("state %s %+v, want RECOVERING", st.Lifecycle, st.LastFatalError)
	}
}

// assertWALFailed builds v, runs Recover and checks FAILED with code, a
// message naming the segment and offset, and an unchanged volume: nothing
// truncated, nothing replayed.
func assertWALFailed(t *testing.T, v volume, code, contains string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "data")
	v.build(t, root)
	before := treeSnapshot(t, root)
	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	err := e.Recover(testContext(t))
	var fatal *FatalError
	if !errors.As(err, &fatal) || fatal.Code != code {
		t.Fatalf("Recover = %v, want *FatalError %s", err, code)
	}
	st := e.Status()
	if st.Lifecycle != LifecycleFailed || st.LastFatalError == nil || st.LastFatalError.Code != code {
		t.Fatalf("status %s %+v, want FAILED %s", st.Lifecycle, st.LastFatalError, code)
	}
	if !strings.Contains(st.LastFatalError.Message, contains) || strings.Contains(st.LastFatalError.Message, root) {
		t.Errorf("message %q: want %q and no absolute path", st.LastFatalError.Message, contains)
	}
	if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
		t.Errorf("volume changed:\nbefore %v\n after %v", before, after)
	}
	if s := e.cfg.Stats.Snapshot(); s.WALTornTailsTruncated != 0 || s.WALRecordsReplayed != 0 {
		t.Errorf("walTornTailsTruncated %d, walRecordsReplayed %d, want 0", s.WALTornTailsTruncated, s.WALRecordsReplayed)
	}
}

// TestRecoverCorruptLastFrameNotTruncated: a complete final frame with a
// bad CRC is corruption, never a torn tail (§16.4, CLAUDE.md §10-B11); and
// every segment is validated before any tail is cut.
func TestRecoverCorruptLastFrameNotTruncated(t *testing.T) {
	t.Run("bad CRC of the last frame", func(t *testing.T) {
		first := putFrame(t, 1, "alpha", "A")
		last := putFrame(t, 2, "beta", "B")
		last[len(last)-1] ^= 0xff
		assertWALFailed(t, walVolume(wantInitialManifest, segmentPath(1), segmentBytes(1, first, last)),
			CategoryChecksum, fmt.Sprintf("wal segment 1 corrupt at offset %d", wal.HeaderSize+len(first)))
	})
	t.Run("corrupt middle segment, torn last segment", func(t *testing.T) {
		bad := putFrame(t, 1, "alpha", "A")
		bad[len(bad)-1] ^= 0xff
		assertWALFailed(t, walVolume(wantInitialManifest,
			segmentPath(1), segmentBytes(1, bad),
			segmentPath(2), segmentBytes(2, putFrame(t, 2, "beta", "B"))+string(putFrame(t, 3, "gamma", "G")[:5])),
			CategoryChecksum, "wal segment 1 corrupt at offset 24")
	})
}

// TestRecoverReplaysSegmentsByID is the valid set of CP1-WAL-007: segments
// 2, 5 and 9 with sequences 1-6, plus an empty segment 7 between them.
// Records are applied by sequence across segments in numeric ID order.
func TestRecoverReplaysSegmentsByID(t *testing.T) {
	v := walVolume(wantInitialManifest,
		segmentPath(2), segmentBytes(2, putFrame(t, 1, "alpha", "A1"), putFrame(t, 2, "beta", "B1")),
		segmentPath(5), segmentBytes(5, putFrame(t, 3, "alpha", "A2"), delFrame(t, 4, "beta")),
		segmentPath(7), segmentBytes(7),
		segmentPath(9), segmentBytes(9, putFrame(t, 5, "gamma", "G"), putFrame(t, 6, "alpha", "A3")),
	)
	e, rs := recoverWAL(t, filepath.Join(t.TempDir(), "data"), v)
	if !slices.Equal(rs.walSegmentIDs, []int64{2, 5, 7, 9}) {
		t.Errorf("segment order %v, want [2 5 7 9]", rs.walSegmentIDs)
	}
	if s := e.cfg.Stats.Snapshot(); s.WALRecordsReplayed != 6 || s.WALTornTailsTruncated != 0 {
		t.Errorf("walRecordsReplayed %d, walTornTailsTruncated %d, want 6 and 0", s.WALRecordsReplayed, s.WALTornTailsTruncated)
	}
	if rs.nextSequence != 7 {
		t.Errorf("nextSequence %d, want 7", rs.nextSequence)
	}
	want := []string{"alpha@6=PUT:A3", "beta@4=DELETE", "gamma@5=PUT:G"}
	if got := replayed(rs.immutable); !slices.Equal(got, want) {
		t.Errorf("replayed %v, want %v", got, want)
	}
	if got := segmentIDs(rs.immutableSegments); !slices.Equal(got, []int64{2, 5, 9}) {
		t.Errorf("protecting segments %v, want [2 5 9]", got)
	}
}

// TestRecoverSequenceOrderAcrossSegments: a duplicated or decreasing
// sequence across a segment boundary is WAL_SEQUENCE_ORDER at offset 24 of
// the offending segment; nothing is sorted, applied or truncated
// (CP1-WAL-007, FORMAT.md). An empty segment does not move the bound.
func TestRecoverSequenceOrderAcrossSegments(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files func(t *testing.T) []string
		bad   int64
	}{
		{"duplicated", func(t *testing.T) []string {
			return []string{segmentPath(2), segmentBytes(2, putFrame(t, 1, "alpha", "A1"), putFrame(t, 2, "beta", "B1")),
				segmentPath(5), segmentBytes(5, putFrame(t, 2, "alpha", "A2"))}
		}, 5},
		{"decreasing", func(t *testing.T) []string {
			return []string{segmentPath(2), segmentBytes(2, putFrame(t, 3, "alpha", "A1"), putFrame(t, 4, "beta", "B1")),
				segmentPath(5), segmentBytes(5, putFrame(t, 1, "alpha", "A2"), putFrame(t, 5, "gamma", "G"))}
		}, 5},
		{"after an empty segment", func(t *testing.T) []string {
			return []string{segmentPath(2), segmentBytes(2, putFrame(t, 1, "alpha", "A1"), putFrame(t, 2, "beta", "B1")),
				segmentPath(3), segmentBytes(3),
				segmentPath(9), segmentBytes(9, putFrame(t, 2, "gamma", "G"))}
		}, 9},
		{"with a torn tail in the same segment", func(t *testing.T) []string {
			return []string{segmentPath(2), segmentBytes(2, putFrame(t, 1, "alpha", "A1"), putFrame(t, 2, "beta", "B1")),
				segmentPath(5), segmentBytes(5, putFrame(t, 2, "alpha", "A2")) + string(putFrame(t, 3, "gamma", "G")[:9])}
		}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertWALFailed(t, walVolume(wantInitialManifest, tc.files(t)...),
				CategoryWALSequenceOrder, fmt.Sprintf("wal segment %d corrupt at offset 24", tc.bad))
		})
	}
}

// TestRecoverTornTailOnlyInLastSegment: an incomplete frame at the end of a
// segment that is not the last one is an interior frame (§16.4), FAILED
// WAL_FRAME, and nothing is truncated (DESIGN.md, "Oporavak, koraci 7–11").
func TestRecoverTornTailOnlyInLastSegment(t *testing.T) {
	valid2 := segmentBytes(2, putFrame(t, 1, "alpha", "A1"))
	assertWALFailed(t, walVolume(wantInitialManifest,
		segmentPath(2), valid2+string(putFrame(t, 2, "beta", "B1")[:10]),
		segmentPath(3), segmentBytes(3, putFrame(t, 3, "gamma", "G"))),
		CategoryWALFrame, fmt.Sprintf("wal segment 2 corrupt at offset %d", len(valid2)))
}

// TestRecoverOverwrittenAndKinds: overwritten records count in
// walRecordsReplayed and in nextSequence; a tombstone and an empty value
// stay distinct after replay (CLAUDE.md §10-B15, G5); a fully covered WAL
// leaves no immutable generation (G6).
func TestRecoverOverwrittenAndKinds(t *testing.T) {
	t.Run("overwrites, tombstone, empty value", func(t *testing.T) {
		v := walVolume(wantInitialManifest, segmentPath(1), segmentBytes(1,
			putFrame(t, 1, "a", "one"), putFrame(t, 2, "a", "two"), putFrame(t, 3, "a", "three"),
			putFrame(t, 4, "d", "x"), delFrame(t, 5, "d"), putFrame(t, 6, "e", "")))
		e, rs := recoverWAL(t, filepath.Join(t.TempDir(), "data"), v)
		if s := e.cfg.Stats.Snapshot(); s.WALRecordsReplayed != 6 {
			t.Errorf("walRecordsReplayed %d, want 6", s.WALRecordsReplayed)
		}
		if rs.nextSequence != 7 {
			t.Errorf("nextSequence %d, want 7", rs.nextSequence)
		}
		want := []string{"a@3=PUT:three", "d@5=DELETE", "e@6=PUT:"}
		if got := replayed(rs.immutable); !slices.Equal(got, want) {
			t.Fatalf("replayed %v, want %v", got, want)
		}
		d, _ := rs.immutable.Get([]byte("d"))
		empty, _ := rs.immutable.Get([]byte("e"))
		if d.Kind != record.KindDelete || empty.Kind != record.KindPut || len(empty.Value) != 0 {
			t.Errorf("d = %v, e = %v: want a tombstone and an empty PUT", d.Kind, empty.Kind)
		}
	})
	t.Run("everything covered", func(t *testing.T) {
		m := `{"formatVersion":1,"generation":3,"nextTableId":2,"flushedThroughSequence":10,"sstables":[` +
			`{"tableId":1,"file":"sst-00000000000000000001.sst","minKey":"a","maxKey":"b","minSequence":1,"maxSequence":10,"entryCount":2,"sizeBytes":9}]}`
		v := walVolume(m, referencedFile, referencedTable,
			segmentPath(4), segmentBytes(4, putFrame(t, 8, "a", "x"), putFrame(t, 9, "b", "y"), putFrame(t, 10, "a", "z")))
		e, rs := recoverWAL(t, filepath.Join(t.TempDir(), "data"), v)
		if rs.immutable != nil || len(rs.immutableSegments) != 0 {
			t.Errorf("immutable %v, segments %v, want none", rs.immutable, rs.immutableSegments)
		}
		if s := e.cfg.Stats.Snapshot(); s.WALRecordsReplayed != 0 {
			t.Errorf("walRecordsReplayed %d, want 0", s.WALRecordsReplayed)
		}
		if rs.nextSequence != 11 {
			t.Errorf("nextSequence %d, want 11", rs.nextSequence)
		}
	})
}

// tornVolume: segment 1 with 1-3, segment 2 with 4-5 and a strict prefix
// of the frame for 6. It returns the volume and the valid end of segment 2.
func tornVolume(t *testing.T) (volume, int64) {
	t.Helper()
	valid2 := segmentBytes(2, putFrame(t, 4, "b", "B4"), putFrame(t, 5, "c", ""))
	return walVolume(wantInitialManifest,
		segmentPath(1), segmentBytes(1, putFrame(t, 1, "a", "A1"), putFrame(t, 2, "b", "B2"), delFrame(t, 3, "a")),
		segmentPath(2), valid2+string(putFrame(t, 6, "d", "D6")[:20]),
	), int64(len(valid2))
}

var tornReplayed = []string{"a@3=DELETE", "b@4=PUT:B4", "c@5=PUT:"}

// TestRecoverRepeatedAfterTruncateIsStable: the start after the tail was
// cut truncates nothing, does not grow the WAL and rebuilds the same state
// (I6, CP1-WAL-008, CLAUDE.md §10-B13).
func TestRecoverRepeatedAfterTruncateIsStable(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	v, validEnd := tornVolume(t)
	first, rs := recoverWAL(t, root, v)
	if got, n := fileSize(t, root, segmentPath(2)), first.cfg.Stats.Snapshot().WALTornTailsTruncated; got != validEnd || n != 1 {
		t.Fatalf("first start: segment 2 size %d, truncated %d, want %d and 1", got, n, validEnd)
	}
	rs.closeTables()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	before := treeSnapshot(t, root)

	second := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	rs2, err := second.recoverThrough(testContext(t), 11)
	if err != nil {
		t.Fatal(err)
	}
	defer rs2.closeTables()
	if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
		t.Errorf("second start changed the volume:\nbefore %v\n after %v", before, after)
	}
	if s := second.cfg.Stats.Snapshot(); s.WALTornTailsTruncated != 0 || s.WALRecordsReplayed != 5 {
		t.Errorf("second start: truncated %d, replayed %d, want 0 and 5", s.WALTornTailsTruncated, s.WALRecordsReplayed)
	}
	if rs2.nextSequence != 6 || !slices.Equal(replayed(rs2.immutable), tornReplayed) {
		t.Errorf("second start: nextSequence %d, replayed %v, want 6 and %v", rs2.nextSequence, replayed(rs2.immutable), tornReplayed)
	}
}

// TestRecoverSequenceExhausted: a valid frame with sequence 2^63-1 leaves
// no next sequence: FAILED RANGE_EXHAUSTED and nextSequence null (§6, §24).
func TestRecoverSequenceExhausted(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	walVolume(wantInitialManifest, segmentPath(1), segmentBytes(1, putFrame(t, math.MaxInt64, "a", "A"))).build(t, root)
	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	err := e.Recover(testContext(t))
	var fatal *FatalError
	if !errors.As(err, &fatal) || fatal.Code != CategoryRangeExhausted || fatal.Message != "mutationSequence exhausted" {
		t.Fatalf("Recover = %v, want RANGE_EXHAUSTED mutationSequence exhausted", err)
	}
	if st := e.Status(); st.Lifecycle != LifecycleFailed || st.NextSequence != nil {
		t.Errorf("lifecycle %s, nextSequence %v, want FAILED and null", st.Lifecycle, st.NextSequence)
	}
}

// TestRecoverWALHooks: recovery.after-wal-tail-truncate and
// recovery.after-wal-replay.before-ready are reached once per start, also
// without a torn tail and on a new database; a CRASH on either leaves a
// volume the next start recovers to the result of a start without crash.
func TestRecoverWALHooks(t *testing.T) {
	t.Run("reached once per start", func(t *testing.T) {
		r := failpoint.New(failpoint.Options{TestMode: true, Exit: func(code int) { t.Errorf("unexpected exit %d", code) }})
		installRegistry(t, r, "truncate", `{"name":"recovery.after-wal-tail-truncate","action":"PAUSE","afterHits":1000000}`)
		installRegistry(t, r, "replay", `{"name":"recovery.after-wal-replay.before-ready","action":"PAUSE","afterHits":1000000}`)
		torn, _ := tornVolume(t)
		valid := walVolume(wantInitialManifest, segmentPath(1), segmentBytes(1, putFrame(t, 1, "a", "A")))
		for _, tc := range []struct {
			name string
			v    *volume
		}{{"torn tail", &torn}, {"no torn tail", &valid}, {"new database", nil}} {
			t.Run(tc.name, func(t *testing.T) {
				root := filepath.Join(t.TempDir(), "data")
				if tc.v != nil {
					tc.v.build(t, root)
				}
				truncateHits, replayHits := r.Get("truncate").Hits, r.Get("replay").Hits
				e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
				if err := e.Recover(testContext(t)); !errors.Is(err, errNotImplemented) {
					t.Fatalf("Recover = %v, want errNotImplemented", err)
				}
				if a, b := r.Get("truncate").Hits-truncateHits, r.Get("replay").Hits-replayHits; a != 1 || b != 1 {
					t.Errorf("hooks reached %d and %d times, want 1 and 1", a, b)
				}
			})
		}
	})
	for _, hook := range []string{"recovery.after-wal-tail-truncate", "recovery.after-wal-replay.before-ready"} {
		t.Run("CRASH on "+hook, func(t *testing.T) {
			control := filepath.Join(t.TempDir(), "control")
			v, validEnd := tornVolume(t)
			_, want := recoverWAL(t, control, v)

			root := filepath.Join(t.TempDir(), "data")
			v.build(t, root)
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
				t.Fatalf("%s did not crash", hook)
			}
			if got := fileSize(t, root, segmentPath(2)); got != validEnd {
				t.Errorf("segment 2 size %d after the crash, want %d: the cut is synced before the hook", got, validEnd)
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			failpoint.SetDefault(nil)

			again := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
			rs, err := again.recoverThrough(testContext(t), 11)
			if err != nil {
				t.Fatal(err)
			}
			defer rs.closeTables()
			if rs.nextSequence != want.nextSequence || !slices.Equal(replayed(rs.immutable), replayed(want.immutable)) {
				t.Errorf("after the crash: nextSequence %d, replayed %v, want %d, %v",
					rs.nextSequence, replayed(rs.immutable), want.nextSequence, replayed(want.immutable))
			}
			if got, wantTree := treeSnapshot(t, root), treeSnapshot(t, control); !reflect.DeepEqual(got, wantTree) {
				t.Errorf("layout differs from the control:\n got %v\nwant %v", got, wantTree)
			}
		})
	}
}

// TestRecoverWALCrashAfterEachStepIsIdempotent: a start stopped after any
// of steps 7-11 and a second full start keep the same valid WAL end, cut
// once, the same replayed records and the same next sequence (I6,
// CLAUDE.md §10-B13, G7).
func TestRecoverWALCrashAfterEachStepIsIdempotent(t *testing.T) {
	for k := 7; k <= 11; k++ {
		t.Run(fmt.Sprintf("after step %d", k), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			v, validEnd := tornVolume(t)
			v.build(t, root)
			first := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
			rs, err := first.recoverThrough(testContext(t), k)
			if err != nil {
				t.Fatal(err)
			}
			rs.closeTables()
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			second := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
			rs2, err := second.recoverThrough(testContext(t), 11)
			if err != nil {
				t.Fatal(err)
			}
			defer rs2.closeTables()
			truncated := first.cfg.Stats.Snapshot().WALTornTailsTruncated + second.cfg.Stats.Snapshot().WALTornTailsTruncated
			if got := fileSize(t, root, segmentPath(2)); got != validEnd || truncated != 1 {
				t.Errorf("segment 2 size %d, truncated %d times, want %d and once", got, truncated, validEnd)
			}
			if rs2.nextSequence != 6 || !slices.Equal(replayed(rs2.immutable), tornReplayed) ||
				!slices.Equal(segmentIDs(rs2.immutableSegments), []int64{1, 2}) {
				t.Errorf("nextSequence %d, replayed %v, segments %v, want 6, %v, [1 2]",
					rs2.nextSequence, replayed(rs2.immutable), segmentIDs(rs2.immutableSegments), tornReplayed)
			}
		})
	}
}
