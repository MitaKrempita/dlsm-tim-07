// Owner: Dimi.
//
// read_scan_test.go exercises lookupView and scanView over real MemTables
// and real tables built through TableStore: the newest sequence wins
// across every source (I3), a tombstone hides older versions and is never
// emitted (I8), a corrupt block is an error and not an absence (I7), and
// SCAN stops at limit live keys or end.

package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"dlsm/internal/manifest"
	"dlsm/internal/memtable"
	"dlsm/internal/record"
	"dlsm/internal/sstable"
	"dlsm/internal/stats"
)

func newTestStore(t *testing.T) TableStore {
	t.Helper()
	dir := t.TempDir()
	for _, d := range []string{"sst", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, "lsm", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return TableStore{DataDir: dir, Stats: stats.New()}
}

func rec(key string, seq int64, kind record.Kind, value string) record.Record {
	return record.Record{Key: []byte(key), MutationSequence: seq, Kind: kind, Value: []byte(value)}
}

// publish builds a table from recs (already sorted) and opens it for a view.
func publish(t *testing.T, s TableStore, tableID int64, recs ...record.Record) (Table, manifest.Table) {
	t.Helper()
	b, err := s.NewBuilder(context.Background(), tableID, int64(len(recs)))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, r := range recs {
		if err := b.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	entry, err := b.Finalize(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tb, err := s.OpenTable(entry)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tb.Close() })
	return tb, entry
}

func memWith(gen int64, recs ...record.Record) *memtable.MemTable {
	m := memtable.New(gen)
	for _, r := range recs {
		m.Apply(r)
	}
	return m
}

func TestLookupViewNewestWins(t *testing.T) {
	s := newTestStore(t)
	// Older table: a=1 (seq 1), b deleted (seq 2), c=3 (seq 3), d=4 (seq 4)
	t1, _ := publish(t, s, 1,
		rec("a", 1, record.KindPut, "a1"), rec("b", 2, record.KindDelete, ""),
		rec("c", 3, record.KindPut, "c3"), rec("d", 4, record.KindPut, "d4"))
	// Newer table, lower tableId order is irrelevant: b=6, c deleted (7)
	t2, _ := publish(t, s, 2, rec("b", 6, record.KindPut, "b6"), rec("c", 7, record.KindDelete, ""))
	immutable := memWith(1, rec("d", 8, record.KindPut, "d8"))
	immutable.Freeze()
	active := memWith(2, rec("a", 9, record.KindDelete, ""), rec("e", 10, record.KindPut, "e10"))
	// Tables deliberately in the "wrong" order to prove sequence decides.
	v := &view{active: active, immutable: immutable, tables: []Table{t2, t1}}

	want := map[string]struct {
		found bool
		kind  record.Kind
		seq   int64
		value string
	}{
		"a": {true, record.KindDelete, 9, ""},
		"b": {true, record.KindPut, 6, "b6"},
		"c": {true, record.KindDelete, 7, ""},
		"d": {true, record.KindPut, 8, "d8"},
		"e": {true, record.KindPut, 10, "e10"},
		"f": {false, 0, 0, ""},
	}
	for key, w := range want {
		r, found, err := lookupView(v, []byte(key))
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		if found != w.found || found && (r.Kind != w.kind || r.MutationSequence != w.seq || string(r.Value) != w.value) {
			t.Fatalf("%s: %+v found=%v, want %+v", key, r, found, w)
		}
	}

	var got []string
	err := scanView(context.Background(), v, []byte("a"), []byte("z"), 1000, func(r record.Record) {
		got = append(got, fmt.Sprintf("%s=%s@%d", r.Key, r.Value, r.MutationSequence))
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := "b=b6@6 d=d8@8 e=e10@10"; fmt.Sprint(got) != "["+want+"]" {
		t.Fatalf("scan %v, want %s", got, want)
	}
	// limit counts live keys only; end is exclusive.
	got = nil
	if err := scanView(context.Background(), v, nil, nil, 2, func(r record.Record) { got = append(got, string(r.Key)) }); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[b d]" {
		t.Fatalf("limit 2: %v", got)
	}
	got = nil
	if err := scanView(context.Background(), v, []byte("b"), []byte("e"), 10, func(r record.Record) { got = append(got, string(r.Key)) }); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[b d]" {
		t.Fatalf("[b,e): %v", got)
	}
}

// A MemTable hit is only a candidate (§11.1): a source whose range allows
// a higher sequence is still asked, and one whose range rules it out is
// skipped without a Bloom probe.
func TestLookupViewMemTableHitIsACandidate(t *testing.T) {
	s := newTestStore(t)
	newer, _ := publish(t, s, 1, rec("a", 9, record.KindPut, "table"))
	older, _ := publish(t, s, 2, rec("a", 1, record.KindPut, "a1"), rec("b", 2, record.KindPut, "old"))
	v := &view{active: memWith(1, rec("a", 5, record.KindPut, "mem"), rec("b", 6, record.KindDelete, "")), tables: []Table{newer, older}}
	r, found, err := lookupView(v, []byte("a"))
	if err != nil || !found || r.MutationSequence != 9 || string(r.Value) != "table" {
		t.Fatalf("a: %+v found=%v err=%v, want the table version with sequence 9", r, found, err)
	}
	before := s.Stats.Snapshot().BloomPositiveProbes + s.Stats.Snapshot().BloomNegativeSkips
	r, found, err = lookupView(v, []byte("b"))
	if err != nil || !found || r.Kind != record.KindDelete || r.MutationSequence != 6 {
		t.Fatalf("b: %+v found=%v err=%v, want the tombstone with sequence 6", r, found, err)
	}
	if after := s.Stats.Snapshot().BloomPositiveProbes + s.Stats.Snapshot().BloomNegativeSkips; after != before {
		t.Fatal("a table whose maxSequence is below the candidate was probed")
	}
}

func TestScanViewManyTablesOrdered(t *testing.T) {
	s := newTestStore(t)
	var tables []Table
	// 4 tables with interleaved keys; later tables overwrite some keys.
	for tid := int64(1); tid <= 4; tid++ {
		var recs []record.Record
		for i := 0; i < 200; i++ {
			if int64(i)%4 == tid-1 || i%50 == 0 {
				recs = append(recs, rec(fmt.Sprintf("k%04d", i), tid*1000+int64(i), record.KindPut, fmt.Sprintf("t%d", tid)))
			}
		}
		tb, _ := publish(t, s, tid, recs...)
		tables = append(tables, tb)
	}
	v := &view{active: memtable.New(1), tables: tables}
	var keys []string
	var prev []byte
	err := scanView(context.Background(), v, []byte("k0010"), []byte("k0190"), 1000, func(r record.Record) {
		if prev != nil && bytes.Compare(prev, r.Key) >= 0 {
			t.Fatalf("not ascending at %s", r.Key)
		}
		prev = append(prev[:0], r.Key...)
		keys = append(keys, string(r.Key))
		if i := atoi(string(r.Key[1:])); i%50 == 0 && string(r.Value) != "t4" {
			t.Fatalf("%s: value %s, newest table 4 must win", r.Key, r.Value)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 180 {
		t.Fatalf("got %d keys, want 180", len(keys))
	}
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}

func TestViewCorruptionIsAnError(t *testing.T) {
	s := newTestStore(t)
	var recs []record.Record
	for i := 0; i < 500; i++ {
		recs = append(recs, rec(fmt.Sprintf("k%04d", i), int64(i+1), record.KindPut, "0123456789abcdef0123456789abcdef"))
	}
	tb, entry := publish(t, s, 1, recs...)
	v := &view{active: memtable.New(1), tables: []Table{tb}}
	// Flip a byte inside the second block's payload after the table is open.
	path := filepath.Join(s.DataDir, "lsm", "sst", entry.File)
	data, _ := os.ReadFile(path)
	insp, err := sstable.Inspect(path, entry.SizeBytes)
	if err != nil || len(insp.Blocks) < 2 {
		t.Fatalf("inspect %v %d", err, len(insp.Blocks))
	}
	off := insp.Blocks[1].Offset + 20
	data[off] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	key := []byte(insp.Index[1].FirstKey)
	_, found, err := lookupView(v, key)
	var categorized interface{ Category() string }
	if found || !errors.As(err, &categorized) || categorized.Category() != sstable.CategoryDataBlock {
		t.Fatalf("lookup over a bad block: found=%v err=%v", found, err)
	}
	var storage interface{ StorageIO() bool }
	if !errors.As(err, &storage) || !storage.StorageIO() {
		t.Fatalf("not a storage error: %v", err)
	}
	n := 0
	err = scanView(context.Background(), v, nil, nil, 1000, func(record.Record) { n++ })
	if !errors.As(err, &categorized) || categorized.Category() != sstable.CategoryDataBlock {
		t.Fatalf("scan over a bad block: %v", err)
	}
	if n == 0 || n >= 500 {
		t.Fatalf("scan emitted %d before the bad block", n)
	}
}

func TestTableStoreOpenRejectsMismatch(t *testing.T) {
	s := newTestStore(t)
	_, entry := publish(t, s, 3, rec("a", 1, record.KindPut, "x"))
	wrong := entry
	wrong.EntryCount++
	if _, err := s.Open(wrong); err == nil {
		t.Fatal("Open accepted a manifest entry that differs from the file")
	}
	it, err := s.Open(entry)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.Next() {
		n++
	}
	if it.Err() != nil || n != 1 || it.Close() != nil {
		t.Fatalf("n=%d err=%v", n, it.Err())
	}
	// Validator: truncated file is TRUNCATED_REGION with the manifest size.
	path := filepath.Join(s.DataDir, "lsm", "sst", entry.File)
	if err := os.Truncate(path, entry.SizeBytes-100); err != nil {
		t.Fatal(err)
	}
	m := manifest.Manifest{SSTables: []manifest.Table{entry}}
	_, err = s.Validator(m)(path)
	var categorized interface{ Category() string }
	if !errors.As(err, &categorized) || categorized.Category() != sstable.CategoryTruncatedRegion {
		t.Fatalf("validator on a truncated file: %v", err)
	}
}

// readyEngineWithTable recovers a new volume to READY with the production
// opener, publishes one real table (a=A1@1, b=B1@2, c=C1@3) through
// PublishMaintenanceLocked and applies b=tombstone@4, d=""@5, a=A2@6 to
// the active MemTable. It returns the engine and the table's path.
func readyEngineWithTable(t *testing.T) (*Engine, string) {
	t.Helper()
	e := newInitEngine(t, filepath.Join(t.TempDir(), "data"), nil)
	if err := e.Recover(testContext(t)); err != nil {
		t.Fatal(err)
	}
	b, err := e.tableIO.NewBuilder(testContext(t), 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, r := range []record.Record{rec("a", 1, record.KindPut, "A1"), rec("b", 2, record.KindPut, "B1"), rec("c", 3, record.KindPut, "C1")} {
		if err := b.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	entry, err := b.Finalize(testContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	e.LockEngine()
	defer e.UnlockEngine()
	next := e.view.manifest
	next.ManifestGeneration++
	next.NextTableID = 2
	next.FlushedThroughSequence = 3
	next.SSTables = []manifest.Table{entry}
	if err := e.PublishMaintenanceLocked(next, 0); err != nil {
		t.Fatal(err)
	}
	for _, r := range []record.Record{rec("b", 4, record.KindDelete, ""), rec("d", 5, record.KindPut, ""), rec("a", 6, record.KindPut, "A2")} {
		e.view.active.Apply(r)
	}
	return e, filepath.Join(e.cfg.DataDir, "lsm", "sst", entry.File)
}

// corruptOnlyBlock flips one byte inside the table's only data block.
func corruptOnlyBlock(t *testing.T, path string) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	insp, err := sstable.Inspect(path, fi.Size())
	if err != nil || len(insp.Blocks) != 1 {
		t.Fatalf("inspect: %v, %d blocks", err, len(insp.Blocks))
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[insp.Blocks[0].Offset+10] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// Engine.Get and Engine.Scan over a recovered engine whose table was
// opened by the production opener (TableStore): the newest sequence wins
// across the MemTable and the table, a tombstone is a miss, an empty value
// is found and not nil, and invalid arguments touch nothing.
func TestEngineGetScan(t *testing.T) {
	e, _ := readyEngineWithTable(t)
	ctx := testContext(t)
	for key, want := range map[string]*string{"a": ptr("A2"), "b": nil, "c": ptr("C1"), "d": ptr(""), "e": nil} {
		v, found, err := e.Get(ctx, []byte(key))
		if err != nil || found != (want != nil) || found && (v == nil || string(v) != *want) {
			t.Fatalf("Get(%s) = %q %v %v, want %v", key, v, found, err, want)
		}
	}
	var got []string
	scan := func(limit int) error {
		got = nil
		return e.Scan(ctx, []byte("a"), []byte("z"), limit, func(k, v []byte) { got = append(got, string(k)+"="+string(v)) })
	}
	if err := scan(10); err != nil || fmt.Sprint(got) != "[a=A2 c=C1 d=]" {
		t.Fatalf("Scan limit 10 = %v %v", got, err)
	}
	if err := scan(2); err != nil || fmt.Sprint(got) != "[a=A2 c=C1]" {
		t.Fatalf("Scan limit 2 = %v %v", got, err)
	}
	if _, _, err := e.Get(ctx, []byte("bad key")); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Get(bad key) = %v", err)
	}
	for _, c := range []struct {
		start, end string
		limit      int
	}{{"b", "a", 1}, {"a", "a", 1}, {"a", "b", 0}, {"", "b", 1}} {
		if err := e.Scan(ctx, []byte(c.start), []byte(c.end), c.limit, func(_, _ []byte) {}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("Scan(%+v) = %v", c, err)
		}
	}
	if e.Lifecycle() != LifecycleReady {
		t.Fatalf("lifecycle %s after reads", e.Lifecycle())
	}
}

// A bad block met by GET or SCAN is 500 STORAGE_IO for that request and
// FAILED with the block's category for the engine (I7, CLAUDE.md §10-D9);
// every later request is NOT_READY, also one the MemTable could answer.
func TestEngineReadCorruptionFails(t *testing.T) {
	for _, op := range []string{"get", "scan"} {
		t.Run(op, func(t *testing.T) {
			e, path := readyEngineWithTable(t)
			corruptOnlyBlock(t, path)
			ctx := testContext(t)
			var err error
			if op == "get" {
				_, _, err = e.Get(ctx, []byte("c"))
			} else {
				err = e.Scan(ctx, []byte("a"), []byte("z"), 10, func(_, _ []byte) {})
			}
			var storage *StorageIOError
			if !errors.As(err, &storage) {
				t.Fatalf("%s over a bad block = %v, want *StorageIOError", op, err)
			}
			st := e.Status()
			if st.Lifecycle != LifecycleFailed || st.LastFatalError == nil || st.LastFatalError.Code != CategoryDataBlock {
				t.Fatalf("status %s %+v, want FAILED %s", st.Lifecycle, st.LastFatalError, CategoryDataBlock)
			}
			var notReady *NotReadyError
			if _, _, err := e.Get(ctx, []byte("a")); !errors.As(err, &notReady) {
				t.Fatalf("Get after FAILED = %v, want *NotReadyError", err)
			}
		})
	}
}

func ptr(s string) *string { return &s }
