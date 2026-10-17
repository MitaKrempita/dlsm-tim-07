package memtable

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"dlsm/internal/record"
)

// pcgStream is the second PCG word of every generator in this file
// (CLAUDE.md §10-K7); the first word is the seed of the subtest.
const pcgStream = 0x6d656d7461626c65 // "memtable"

func put(key string, seq int64, value []byte) record.Record {
	return record.Record{Key: []byte(key), MutationSequence: seq, Kind: record.KindPut, Value: value}
}

func del(key string, seq int64) record.Record {
	return record.Record{Key: []byte(key), MutationSequence: seq, Kind: record.KindDelete}
}

// collect drains it into copies of its records and checks the iterator
// contract: Err is nil at the end and Close may be called twice.
func collect(t *testing.T, it record.Iterator) []record.Record {
	t.Helper()
	var out []record.Record
	for it.Next() {
		out = append(out, it.Record().Clone())
	}
	if err := it.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("Close() = %v, want nil", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("second Close() = %v, want nil", err)
	}
	return out
}

func keysOf(rs []record.Record) []string {
	out := make([]string, 0, len(rs))
	for _, r := range rs {
		out = append(out, string(r.Key))
	}
	return out
}

// sameRecord compares every field, Value as bytes: an empty PUT may hold
// nil or []byte{} and both are the same stored value (Kind tells it from a
// tombstone, CLAUDE.md §10-B15).
func sameRecord(a, b record.Record) bool {
	return bytes.Equal(a.Key, b.Key) && a.MutationSequence == b.MutationSequence &&
		a.Kind == b.Kind && bytes.Equal(a.Value, b.Value)
}

func mustGet(t *testing.T, m *MemTable, key string) record.Record {
	t.Helper()
	r, found := m.Get([]byte(key))
	if !found {
		t.Fatalf("Get(%q): found = false, want true", key)
	}
	return r
}

func checkRange(t *testing.T, m *MemTable, wantMin, wantMax int64) {
	t.Helper()
	gotMin, gotMax, ok := m.SequenceRange()
	if !ok || gotMin != wantMin || gotMax != wantMax {
		t.Fatalf("SequenceRange() = (%d, %d, %v), want (%d, %d, true)", gotMin, gotMax, ok, wantMin, wantMax)
	}
}

func TestNewIsEmpty(t *testing.T) {
	m := New(7)
	if got := m.MemtableGeneration(); got != 7 {
		t.Errorf("MemtableGeneration() = %d, want 7", got)
	}
	if got := m.EntryCount(); got != 0 {
		t.Errorf("EntryCount() = %d, want 0", got)
	}
	if got := m.LogicalBytes(); got != 0 {
		t.Errorf("LogicalBytes() = %d, want 0", got)
	}
	if _, _, ok := m.SequenceRange(); ok {
		t.Errorf("SequenceRange() ok = true for an empty table")
	}
	if _, found := m.Get([]byte("alpha")); found {
		t.Errorf("Get on an empty table: found = true")
	}
	if got := collect(t, m.Iterator(nil, nil)); len(got) != 0 {
		t.Errorf("Iterator(nil, nil) on an empty table = %v", keysOf(got))
	}
	if m.Frozen() {
		t.Errorf("Frozen() = true for a new table")
	}
}

// TestEntryBytes checks entryBytes = 32 + len(key) + len(stored value),
// with 0 for the value of a tombstone and of an empty PUT (§10).
func TestEntryBytes(t *testing.T) {
	cases := []struct {
		name string
		r    record.Record
		want int64
	}{
		{"PUT 3 bytes", put("alpha", 1, []byte{0x00, 0xff, 0x80}), 40},
		{"empty PUT", put("alpha", 1, []byte{}), 37},
		{"empty PUT nil value", put("alpha", 1, nil), 37},
		{"DELETE", del("alpha", 1), 37},
		{"one-byte key", put("k", 1, []byte("v")), 34},
		{"max value", put("alpha", 1, make([]byte, record.MaxValueLen)), 32 + 5 + record.MaxValueLen},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := New(1)
			m.Apply(tc.r)
			if got := m.LogicalBytes(); got != tc.want {
				t.Fatalf("LogicalBytes() = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestReplaceAdjustsLogicalBytes replaces one key four times: every
// replacement subtracts the old entryBytes and adds the new ones
// (CLAUDE.md §10-C2), and the other key's bytes stay in the sum.
func TestReplaceAdjustsLogicalBytes(t *testing.T) {
	m := New(1)
	m.Apply(put("beta", 1, []byte("bb"))) // 32 + 4 + 2 = 38
	steps := []struct {
		r    record.Record
		want int64 // entryBytes of alpha after the step
	}{
		{put("alpha", 2, []byte{0x01}), 32 + 5 + 1},
		{put("alpha", 3, bytes.Repeat([]byte{0xfe}, 10)), 32 + 5 + 10},
		{del("alpha", 4), 32 + 5},
		{put("alpha", 5, []byte{}), 32 + 5},
		{put("alpha", 6, []byte("A")), 32 + 5 + 1},
	}
	for i, s := range steps {
		m.Apply(s.r)
		if got, want := m.LogicalBytes(), 38+s.want; got != want {
			t.Fatalf("step %d: LogicalBytes() = %d, want %d", i, got, want)
		}
		if got := m.EntryCount(); got != 2 {
			t.Fatalf("step %d: EntryCount() = %d, want 2", i, got)
		}
		if got := mustGet(t, m, "alpha"); !sameRecord(got, s.r) {
			t.Fatalf("step %d: Get(alpha) = %+v, want %+v", i, got, s.r)
		}
	}
}

// TestOlderSequenceNeverReplaces applies a lower and an equal sequence
// after a higher one: the sequence decides, never the call order (§9.1
// step 8, API-004).
func TestOlderSequenceNeverReplaces(t *testing.T) {
	cases := []struct {
		name  string
		newer record.Record
		later record.Record
	}{
		{"older PUT after PUT", put("alpha", 5, []byte("new")), put("alpha", 3, []byte("older value"))},
		{"equal PUT after PUT", put("alpha", 5, []byte("new")), put("alpha", 5, []byte("dup"))},
		{"older DELETE after PUT", put("alpha", 5, []byte("new")), del("alpha", 4)},
		{"older PUT after DELETE", del("alpha", 5), put("alpha", 4, []byte("resurrect"))},
		{"older empty PUT after DELETE", del("alpha", 5), put("alpha", 1, []byte{})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := New(1)
			m.Apply(tc.newer)
			bytesBefore := m.LogicalBytes()
			m.Apply(tc.later)
			if got := mustGet(t, m, "alpha"); !sameRecord(got, tc.newer) {
				t.Fatalf("Get(alpha) = %+v, want %+v", got, tc.newer)
			}
			if got := m.LogicalBytes(); got != bytesBefore {
				t.Fatalf("LogicalBytes() = %d, want %d", got, bytesBefore)
			}
			if got := m.EntryCount(); got != 1 {
				t.Fatalf("EntryCount() = %d, want 1", got)
			}
			checkRange(t, m, 5, 5)
		})
	}
}

// TestApplyOrderIndependent applies the same records with distinct
// sequences in sequence order and in shuffled orders. Every order must
// give the state of an independent oracle that keeps the highest sequence
// per key (I3).
func TestApplyOrderIndependent(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3, 12345} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, pcgStream))
			const nKeys, nRecords = 16, 300
			recs := make([]record.Record, 0, nRecords)
			for seq := int64(1); seq <= nRecords; seq++ {
				key := fmt.Sprintf("k%02d", rng.IntN(nKeys))
				if rng.IntN(4) == 0 {
					recs = append(recs, del(key, seq))
					continue
				}
				v := make([]byte, rng.IntN(20))
				for i := range v {
					v[i] = byte(rng.IntN(256))
				}
				recs = append(recs, put(key, seq, v))
			}

			oracle := map[string]record.Record{}
			for _, r := range recs {
				if old, ok := oracle[string(r.Key)]; !ok || r.MutationSequence > old.MutationSequence {
					oracle[string(r.Key)] = r
				}
			}
			var wantBytes, wantMin, wantMax int64
			wantMin = nRecords + 1
			for k, r := range oracle {
				wantBytes += 32 + int64(len(k))
				if r.Kind == record.KindPut {
					wantBytes += int64(len(r.Value))
				}
				wantMin = min(wantMin, r.MutationSequence)
				wantMax = max(wantMax, r.MutationSequence)
			}
			wantKeys := slices.Sorted(maps.Keys(oracle))

			orders := [][]record.Record{slices.Clone(recs)}
			for range 5 {
				o := slices.Clone(recs)
				rng.Shuffle(len(o), func(i, j int) { o[i], o[j] = o[j], o[i] })
				orders = append(orders, o)
			}
			for n, order := range orders {
				m := New(1)
				for _, r := range order {
					m.Apply(r)
				}
				for k, want := range oracle {
					if got := mustGet(t, m, k); !sameRecord(got, want) {
						t.Fatalf("order %d: Get(%s) = %+v, want %+v", n, k, got, want)
					}
				}
				got := collect(t, m.Iterator(nil, nil))
				if !slices.Equal(keysOf(got), wantKeys) {
					t.Fatalf("order %d: iterator keys = %v, want %v", n, keysOf(got), wantKeys)
				}
				for _, r := range got {
					if !sameRecord(r, oracle[string(r.Key)]) {
						t.Fatalf("order %d: iterator %+v, want %+v", n, r, oracle[string(r.Key)])
					}
				}
				if got := m.EntryCount(); got != int64(len(oracle)) {
					t.Fatalf("order %d: EntryCount() = %d, want %d", n, got, len(oracle))
				}
				if got := m.LogicalBytes(); got != wantBytes {
					t.Fatalf("order %d: LogicalBytes() = %d, want %d", n, got, wantBytes)
				}
				checkRange(t, m, wantMin, wantMax)
			}
		})
	}
}

// TestTombstoneVersusEmptyValue keeps a DELETE, an empty PUT (both with
// a nil and with an empty Value) and a binary PUT apart by Kind
// (CLAUDE.md §10-B15).
func TestTombstoneVersusEmptyValue(t *testing.T) {
	m := New(1)
	recs := []record.Record{
		del("a", 1),
		put("b", 2, []byte{}),
		put("c", 3, nil),
		put("d", 4, []byte{0x00, 0xff, 0x80, 0x0a}),
	}
	for _, r := range recs {
		m.Apply(r)
	}
	for _, want := range recs {
		got := mustGet(t, m, string(want.Key))
		if !sameRecord(got, want) {
			t.Errorf("Get(%s) = %+v, want %+v", want.Key, got, want)
		}
		if got.Tombstone() != (want.Kind == record.KindDelete) {
			t.Errorf("Get(%s).Tombstone() = %v", want.Key, got.Tombstone())
		}
	}
	got := collect(t, m.Iterator(nil, nil))
	if len(got) != len(recs) {
		t.Fatalf("iterator returned %d records, want %d", len(got), len(recs))
	}
	for i := range recs {
		if !sameRecord(got[i], recs[i]) {
			t.Errorf("iterator[%d] = %+v, want %+v", i, got[i], recs[i])
		}
	}
	if got, want := m.EntryCount(), int64(4); got != want {
		t.Errorf("EntryCount() = %d, want %d (tombstones and empty values count, §24)", got, want)
	}
}

// TestIteratorUnsignedByteOrder applies keys from the whole alphabet in a
// shuffled order; the iterator returns them strictly ascending as
// unsigned bytes (§4).
func TestIteratorUnsignedByteOrder(t *testing.T) {
	keys := []string{"-", ".", "..", "0", "9", "A", "Z", "_", "a", "z", "~", "a.", "a-", "aa"}
	rng := rand.New(rand.NewPCG(12345, pcgStream))
	order := slices.Clone(keys)
	rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	m := New(1)
	for i, k := range order {
		m.Apply(put(k, int64(i+1), []byte(k)))
	}
	want := slices.SortedFunc(slices.Values(keys), func(a, b string) int {
		return bytes.Compare([]byte(a), []byte(b))
	})
	got := keysOf(collect(t, m.Iterator(nil, nil)))
	if !slices.Equal(got, want) {
		t.Fatalf("iterator keys = %q, want %q", got, want)
	}
}

func TestIteratorRange(t *testing.T) {
	m := New(1)
	for i, k := range []string{"b", "d", "f", "h"} {
		m.Apply(put(k, int64(i+1), []byte(k)))
	}
	bs := func(s string) []byte {
		if s == "" {
			return nil
		}
		return []byte(s)
	}
	cases := []struct {
		start, end string // "" means nil
		want       []string
	}{
		{"", "", []string{"b", "d", "f", "h"}},
		{"a", "z", []string{"b", "d", "f", "h"}},
		{"b", "f", []string{"b", "d"}},
		{"c", "g", []string{"d", "f"}},
		{"", "d", []string{"b"}},
		{"h", "", []string{"h"}},
		{"g", "", []string{"h"}},
		{"d", "e", []string{"d"}},
		{"d", "d", nil},
		{"f", "b", nil},
		{"a", "b", nil},
		{"i", "", nil},
		{"i", "z", nil},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("[%s,%s)", tc.start, tc.end), func(t *testing.T) {
			got := keysOf(collect(t, m.Iterator(bs(tc.start), bs(tc.end))))
			if !slices.Equal(got, tc.want) {
				t.Fatalf("keys = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestIteratorAfterEnd checks that Next stays false and Err stays nil
// once the iterator is exhausted.
func TestIteratorAfterEnd(t *testing.T) {
	m := New(1)
	m.Apply(put("alpha", 1, []byte("A")))
	it := m.Iterator(nil, nil)
	if !it.Next() {
		t.Fatalf("first Next() = false")
	}
	for i := range 3 {
		if it.Next() {
			t.Fatalf("Next() #%d after end = true", i+2)
		}
	}
	if err := it.Err(); err != nil {
		t.Fatalf("Err() = %v", err)
	}
}

// TestSequenceRangeAfterReplacingMinimum replaces the record holding the
// lowest sequence: SequenceRange counts stored records only, so the
// minimum moves up.
func TestSequenceRangeAfterReplacingMinimum(t *testing.T) {
	m := New(1)
	m.Apply(put("a", 1, []byte("1")))
	m.Apply(put("b", 2, []byte("2")))
	checkRange(t, m, 1, 2)
	m.Apply(put("a", 3, []byte("3")))
	checkRange(t, m, 2, 3)
	m.Apply(del("b", 4))
	checkRange(t, m, 3, 4)
	m.Apply(put("c", 5, nil))
	checkRange(t, m, 3, 5)
	m.Apply(put("a", 6, []byte("6")))
	checkRange(t, m, 4, 6)
}

func TestFreeze(t *testing.T) {
	m := New(3)
	a := put("alpha", 1, []byte("A"))
	m.Apply(a)
	if m.Frozen() {
		t.Fatalf("Frozen() = true before Freeze")
	}
	m.Freeze()
	m.Freeze() // a second call is harmless
	if !m.Frozen() {
		t.Fatalf("Frozen() = false after Freeze")
	}
	if got := mustGet(t, m, "alpha"); !sameRecord(got, a) {
		t.Fatalf("Get(alpha) after Freeze = %+v, want %+v", got, a)
	}
	if got := collect(t, m.Iterator(nil, nil)); len(got) != 1 || !sameRecord(got[0], a) {
		t.Fatalf("iterator after Freeze = %+v", got)
	}

	for _, r := range []record.Record{put("beta", 2, []byte("B")), put("alpha", 2, []byte("A2")), del("alpha", 3)} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Apply(%s@%d) on a frozen table did not panic", r.Key, r.MutationSequence)
				}
			}()
			m.Apply(r)
		}()
	}
	if got := mustGet(t, m, "alpha"); !sameRecord(got, a) {
		t.Fatalf("Get(alpha) after rejected Apply = %+v, want %+v", got, a)
	}
	if _, found := m.Get([]byte("beta")); found {
		t.Fatalf("Get(beta) found a record applied to a frozen table")
	}
	if got := m.EntryCount(); got != 1 {
		t.Fatalf("EntryCount() = %d, want 1", got)
	}
	if got := m.LogicalBytes(); got != 32+5+1 {
		t.Fatalf("LogicalBytes() = %d, want %d", got, 32+5+1)
	}
	checkRange(t, m, 1, 1)
	if got := m.MemtableGeneration(); got != 3 {
		t.Fatalf("MemtableGeneration() = %d, want 3", got)
	}
}

// scribble overwrites every byte of b, so a table that kept b instead of
// a copy shows different bytes (CLAUDE.md §10-A18).
func scribble(b []byte) {
	for i := range b {
		b[i] = 'X'
	}
}

func checkStored(t *testing.T, m *MemTable, key string, wantValue []byte) {
	t.Helper()
	got := mustGet(t, m, key)
	if string(got.Key) != key || !bytes.Equal(got.Value, wantValue) {
		t.Fatalf("Get(%s) = key %q value %q, want key %q value %q", key, got.Key, got.Value, key, wantValue)
	}
	for _, r := range collect(t, m.Iterator(nil, nil)) {
		if string(r.Key) == key {
			if !bytes.Equal(r.Value, wantValue) {
				t.Fatalf("iterator %s: value %q, want %q", key, r.Value, wantValue)
			}
			return
		}
	}
	t.Fatalf("iterator did not return key %q", key)
}

// TestApplyCopiesNewKey changes the caller's key and value buffers after
// Apply of a new key; the table still returns the original bytes.
func TestApplyCopiesNewKey(t *testing.T) {
	m := New(1)
	key := []byte("alpha")
	value := []byte{0x00, 0xff, 0x80}
	m.Apply(record.Record{Key: key, MutationSequence: 1, Kind: record.KindPut, Value: value})
	scribble(key)
	scribble(value)
	checkStored(t, m, "alpha", []byte{0x00, 0xff, 0x80})
	if _, found := m.Get([]byte("XXXXX")); found {
		t.Fatalf("Get(XXXXX) found the caller's scribbled key")
	}
}

// TestApplyCopiesReplacement does the same for a replacement with a
// higher sequence.
func TestApplyCopiesReplacement(t *testing.T) {
	m := New(1)
	m.Apply(put("alpha", 1, []byte("old")))
	key := []byte("alpha")
	value := []byte("new value")
	m.Apply(record.Record{Key: key, MutationSequence: 2, Kind: record.KindPut, Value: value})
	scribble(key)
	scribble(value)
	checkStored(t, m, "alpha", []byte("new value"))
	if got := m.EntryCount(); got != 1 {
		t.Fatalf("EntryCount() = %d, want 1", got)
	}
}

// TestReplacementLeavesOldBytes keeps a record returned by Get and one
// returned by the iterator, then replaces the key: the table never writes
// into the bytes of a stored record, so both still hold the old bytes.
func TestReplacementLeavesOldBytes(t *testing.T) {
	m := New(1)
	m.Apply(put("alpha", 1, []byte("AAAA")))
	fromGet := mustGet(t, m, "alpha")
	it := m.Iterator(nil, nil)
	if !it.Next() {
		t.Fatalf("Next() = false")
	}
	fromIt := it.Record()
	if err := it.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}

	m.Apply(put("alpha", 2, []byte("BBBB")))     // same length
	m.Apply(put("alpha", 3, []byte("CCCCCCCC"))) // longer
	m.Apply(put("alpha", 4, []byte("D")))        // shorter
	m.Apply(del("alpha", 5))

	for name, r := range map[string]record.Record{"Get": fromGet, "iterator": fromIt} {
		if string(r.Key) != "alpha" || string(r.Value) != "AAAA" || r.MutationSequence != 1 {
			t.Errorf("%s record after replacement = key %q value %q seq %d, want alpha AAAA 1",
				name, r.Key, r.Value, r.MutationSequence)
		}
	}
	if got := mustGet(t, m, "alpha"); !got.Tombstone() || got.MutationSequence != 5 {
		t.Fatalf("Get(alpha) = %+v, want tombstone @5", got)
	}
}

// TestRejectedRecordNotStored applies a lower and an equal sequence and
// then changes their buffers: nothing of them is in the table.
func TestRejectedRecordNotStored(t *testing.T) {
	for _, seq := range []int64{3, 5} {
		t.Run(fmt.Sprint(seq), func(t *testing.T) {
			m := New(1)
			m.Apply(put("alpha", 5, []byte("keep")))
			key := []byte("alpha")
			value := []byte("drop")
			m.Apply(record.Record{Key: key, MutationSequence: seq, Kind: record.KindPut, Value: value})
			scribble(key)
			scribble(value)
			checkStored(t, m, "alpha", []byte("keep"))
			if got := mustGet(t, m, "alpha").MutationSequence; got != 5 {
				t.Fatalf("MutationSequence = %d, want 5", got)
			}
		})
	}
}

// TestFrozenConcurrentReads reads one frozen table from several
// goroutines without a lock, as flush does outside engineLock (§13.1).
// It proves nothing without -race (CLAUDE.md §10-H9); dbctl check runs
// it with -race.
func TestFrozenConcurrentReads(t *testing.T) {
	m := New(1)
	const n = 200
	for i := range n {
		m.Apply(put(fmt.Sprintf("k%03d", i), int64(i+1), []byte{byte(i)}))
	}
	m.Freeze()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range n {
				r, found := m.Get([]byte(fmt.Sprintf("k%03d", i)))
				if !found || !bytes.Equal(r.Value, []byte{byte(i)}) {
					t.Errorf("goroutine %d: Get(k%03d) = %+v, %v", g, i, r, found)
					return
				}
			}
			it := m.Iterator(nil, nil)
			count := 0
			for it.Next() {
				count++
			}
			if err := it.Err(); err != nil || count != n {
				t.Errorf("goroutine %d: iterator count %d err %v, want %d nil", g, count, err, n)
			}
			_ = it.Close()
			_ = m.EntryCount()
			_ = m.LogicalBytes()
			_, _, _ = m.SequenceRange()
			_ = m.Frozen()
		}()
	}
	wg.Wait()
}
