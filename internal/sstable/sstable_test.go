package sstable

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/fsio"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

// newLSMDir creates lsm/{sst,tmp} under a fresh directory and returns lsm/.
func newLSMDir(t *testing.T) string {
	t.Helper()
	lsm := filepath.Join(t.TempDir(), "lsm")
	for _, d := range []string{"sst", "tmp"} {
		if err := os.MkdirAll(filepath.Join(lsm, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return lsm
}

func put(key string, seq int64, value []byte) record.Record {
	return record.Record{Key: []byte(key), MutationSequence: seq, Kind: record.KindPut, Value: value}
}

func del(key string, seq int64) record.Record {
	return record.Record{Key: []byte(key), MutationSequence: seq, Kind: record.KindDelete}
}

// buildTable builds and publishes a table of recs and returns its path.
func buildTable(t *testing.T, lsm string, tableID int64, recs []record.Record, c *stats.Counters) (string, Meta) {
	t.Helper()
	b, err := NewBuilder(lsm, tableID, int64(len(recs)), c)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, r := range recs {
		if err := b.Add(r); err != nil {
			t.Fatalf("Add %q: %v", r.Key, err)
		}
	}
	var phases []string
	meta, err := b.Finalize(context.Background(), func(p string) { phases = append(phases, p) })
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if want := []string{PhaseSyncOutput, PhaseFinalizeOutput}; strings.Join(phases, ",") != strings.Join(want, ",") {
		t.Fatalf("phases %v, want %v", phases, want)
	}
	path := filepath.Join(lsm, "sst", TableFileName(tableID))
	if _, err := os.Lstat(filepath.Join(lsm, "tmp", TempTableFileName(tableID))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary file still present after Finalize: %v", err)
	}
	return path, meta
}

// nonText returns a value with non-text bytes (CLAUDE.md §10-K5).
func nonText(rng *rand.Rand, n int) []byte {
	v := make([]byte, n)
	for i := range v {
		v[i] = byte(rng.IntN(256))
	}
	return v
}

func TestRoundTripSmall(t *testing.T) {
	lsm := newLSMDir(t)
	c := stats.New()
	recs := []record.Record{
		put("a", 3, []byte("alpha")),
		del("b", 4),
		put("c", 1, []byte{}),
		put("d", 2, []byte{0, 0xff, 0x10, '\n'}),
	}
	path, meta := buildTable(t, lsm, 7, recs, c)
	if meta.TableID != 7 || meta.File != "sst-00000000000000000007.sst" || meta.MinKey != "a" || meta.MaxKey != "d" ||
		meta.MinSequence != 1 || meta.MaxSequence != 4 || meta.EntryCount != 4 || meta.BlockCount != 1 {
		t.Fatalf("meta %+v", meta)
	}
	st, _ := os.Stat(path)
	if meta.SizeBytes != st.Size() {
		t.Fatalf("sizeBytes %d, file %d", meta.SizeBytes, st.Size())
	}

	tb, err := OpenSized(path, meta.SizeBytes, c)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.Meta() != meta {
		t.Fatalf("open meta %+v, build meta %+v", tb.Meta(), meta)
	}
	for _, r := range recs {
		got, found, err := tb.Get(r.Key)
		if err != nil || !found {
			t.Fatalf("Get %q: found=%v err=%v", r.Key, found, err)
		}
		if got.Kind != r.Kind || got.MutationSequence != r.MutationSequence || !bytes.Equal(got.Value, r.Value) {
			t.Fatalf("Get %q = %+v, want %+v", r.Key, got, r)
		}
	}
	// The tombstone and the empty value stay distinct.
	g, _, _ := tb.Get([]byte("b"))
	if g.Kind != record.KindDelete || len(g.Value) != 0 {
		t.Fatalf("tombstone %+v", g)
	}
	g, _, _ = tb.Get([]byte("c"))
	if g.Kind != record.KindPut || len(g.Value) != 0 {
		t.Fatalf("empty value %+v", g)
	}
	// Absent keys: below, inside and above the range.
	for _, k := range []string{"0", "bb", "e"} {
		if _, found, err := tb.Get([]byte(k)); found || err != nil {
			t.Fatalf("Get %q: found=%v err=%v", k, found, err)
		}
	}
	snap := c.Snapshot()
	if snap.SSTableDataBlocksRead < 2 {
		t.Fatalf("blocks read %d: self-check and startup validation must count", snap.SSTableDataBlocksRead)
	}
	if snap.BloomPositiveProbes < 4 {
		t.Fatalf("bloom positive probes %d", snap.BloomPositiveProbes)
	}
}

func TestBuilderRejectsBadInput(t *testing.T) {
	lsm := newLSMDir(t)
	b, err := NewBuilder(lsm, 1, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := b.Add(put("k", 1, nil)); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(put("k", 2, nil)); err == nil {
		t.Fatal("duplicate key accepted")
	}
	if err := b.Add(put("a", 3, nil)); err == nil {
		t.Fatal("descending key accepted")
	}
	if err := b.Add(record.Record{Key: []byte("z"), MutationSequence: 1, Kind: record.KindDelete, Value: []byte("x")}); err == nil {
		t.Fatal("tombstone with a value accepted")
	}
	if err := b.Add(record.Record{Key: []byte("z z"), MutationSequence: 1, Kind: record.KindPut}); err == nil {
		t.Fatal("invalid key accepted")
	}
	if err := b.Add(record.Record{Key: []byte("z"), MutationSequence: 0, Kind: record.KindPut}); err == nil {
		t.Fatal("sequence 0 accepted")
	}
	if _, err := NewBuilder(lsm, 1, 10, nil); err == nil {
		t.Fatal("second builder reused the temporary file")
	}
}

func TestEmptyInputProducesNoTable(t *testing.T) {
	lsm := newLSMDir(t)
	c := stats.New()
	b, err := NewBuilder(lsm, 3, 1, c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Finalize(context.Background(), nil); !errors.Is(err, ErrEmptyInput) {
		t.Fatalf("Finalize of empty builder: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(lsm, "tmp", TempTableFileName(3))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary file not removed: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(lsm, "sst", TableFileName(3))); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("empty input produced a table")
	}
	if c.Snapshot().TemporaryFilesRemoved != 1 {
		t.Fatal("temporaryFilesRemoved not counted")
	}
}

// manyRecords returns n strictly ascending records with values of size
// valueLen and random non-text bytes.
func manyRecords(rng *rand.Rand, n, valueLen int) []record.Record {
	recs := make([]record.Record, 0, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%06d", i)
		seq := int64(i + 1)
		if i%7 == 3 {
			recs = append(recs, del(key, seq))
			continue
		}
		recs = append(recs, put(key, seq, nonText(rng, valueLen)))
	}
	return recs
}

func TestBlockPackingAndScan(t *testing.T) {
	lsm := newLSMDir(t)
	rng := rand.New(rand.NewPCG(12345, 1))
	recs := manyRecords(rng, 2000, 100) // ~116 B per record, ~35 per block
	c := stats.New()
	path, meta := buildTable(t, lsm, 42, recs, c)
	if meta.BlockCount < 50 {
		t.Fatalf("blockCount %d: records were not packed into 4096-byte blocks", meta.BlockCount)
	}
	tb, err := OpenSized(path, meta.SizeBytes, c)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if int64(len(tb.index)) != meta.BlockCount {
		t.Fatalf("index has %d entries, blockCount %d", len(tb.index), meta.BlockCount)
	}
	for _, e := range tb.index {
		if e.length > BlockTargetBytes+blockFrameSize {
			t.Fatalf("block of %d bytes exceeds the target", e.length)
		}
	}

	// Get reads exactly one block.
	before := c.Snapshot()
	for _, i := range []int{0, 1, 999, 1998, 1999} {
		got, found, err := tb.Get(recs[i].Key)
		if err != nil || !found || !bytes.Equal(got.Value, recs[i].Value) || got.Kind != recs[i].Kind {
			t.Fatalf("Get %q: %+v %v %v", recs[i].Key, got, found, err)
		}
	}
	after := c.Snapshot()
	if d := after.SSTableDataBlocksRead - before.SSTableDataBlocksRead; d != 5 {
		t.Fatalf("5 Gets read %d blocks, want 5", d)
	}
	if after.RangeScanBlocksRead != before.RangeScanBlocksRead {
		t.Fatal("Get counted as a range scan block")
	}

	// Scan over a middle range: positioned through the index, bounded by end.
	start, end := []byte("key-001000"), []byte("key-001100")
	before = c.Snapshot()
	it, err := tb.Scan(start, end)
	if err != nil {
		t.Fatal(err)
	}
	var got []record.Record
	for it.Next() {
		r := it.Record()
		got = append(got, record.Record{Key: append([]byte(nil), r.Key...), MutationSequence: r.MutationSequence, Kind: r.Kind, Value: append([]byte(nil), r.Value...)})
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	it.Close()
	if len(got) != 100 {
		t.Fatalf("scan returned %d records, want 100", len(got))
	}
	for i, r := range got {
		want := recs[1000+i]
		if !bytes.Equal(r.Key, want.Key) || r.MutationSequence != want.MutationSequence || r.Kind != want.Kind || !bytes.Equal(r.Value, want.Value) {
			t.Fatalf("scan record %d = %q, want %q", i, r.Key, want.Key)
		}
	}
	after = c.Snapshot()
	readBlocks := after.RangeScanBlocksRead - before.RangeScanBlocksRead
	if readBlocks == 0 || readBlocks > 5 {
		t.Fatalf("scan of 100 records read %d blocks: not positioned through the index", readBlocks)
	}
	if after.SSTableDataBlocksRead-before.SSTableDataBlocksRead != readBlocks {
		t.Fatal("rangeScanBlocksRead is not a subset of sstableDataBlocksRead")
	}

	// Scan ranges touching the edges and outside.
	count := func(start, end []byte) int {
		it, err := tb.Scan(start, end)
		if err != nil {
			t.Fatal(err)
		}
		defer it.Close()
		n := 0
		for it.Next() {
			n++
		}
		if it.Err() != nil {
			t.Fatal(it.Err())
		}
		return n
	}
	if n := count(nil, nil); n != 2000 {
		t.Fatalf("unbounded scan %d", n)
	}
	if n := count([]byte("a"), []byte("key-000010")); n != 10 {
		t.Fatalf("scan below min %d", n)
	}
	if n := count([]byte("key-001990"), []byte("z")); n != 10 {
		t.Fatalf("scan past max %d", n)
	}
	if n := count([]byte("x"), []byte("z")); n != 0 {
		t.Fatalf("scan above range %d", n)
	}
	if n := count([]byte("a"), []byte("b")); n != 0 {
		t.Fatalf("scan below range %d", n)
	}
	if n := count([]byte("key-000500"), []byte("key-000500")); n != 0 {
		t.Fatalf("empty range %d", n)
	}
	// All() yields everything in order.
	all, _ := tb.All()
	n := 0
	var prev []byte
	for all.Next() {
		if prev != nil && record.Compare(prev, all.Record().Key) >= 0 {
			t.Fatal("All is not ascending")
		}
		prev = append(prev[:0], all.Record().Key...)
		n++
	}
	if all.Err() != nil || n != 2000 {
		t.Fatalf("All: n=%d err=%v", n, all.Err())
	}
}

func TestLargeRecordIsOwnBlock(t *testing.T) {
	lsm := newLSMDir(t)
	rng := rand.New(rand.NewPCG(1, 2))
	big := nonText(rng, MaxValueLen)
	recs := []record.Record{put("a", 1, []byte("x")), put("b", 2, big), put("c", 3, []byte("y"))}
	path, meta := buildTable(t, lsm, 5, recs, nil)
	if meta.BlockCount != 3 {
		t.Fatalf("blockCount %d, want 3", meta.BlockCount)
	}
	tb, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.index[1].length != MaxBlockLen-MaxKeyLen+1 {
		t.Fatalf("big block length %d", tb.index[1].length)
	}
	got, found, err := tb.Get([]byte("b"))
	if err != nil || !found || !bytes.Equal(got.Value, big) {
		t.Fatal("big value not read back")
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	lsm := newLSMDir(t)
	rng := rand.New(rand.NewPCG(777, 3))
	recs := manyRecords(rng, 5000, 1)
	path, meta := buildTable(t, lsm, 9, recs, nil)
	tb, err := OpenSized(path, meta.SizeBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	for _, r := range recs {
		if !tb.MayContain(r.Key) {
			t.Fatalf("false negative for %q", r.Key)
		}
	}
	fp := 0
	const probes = 20000
	for i := 0; i < probes; i++ {
		if tb.MayContain([]byte(fmt.Sprintf("absent-%06d", i))) {
			fp++
		}
	}
	if rate := float64(fp) / probes; rate > 0.05 {
		t.Fatalf("false positive rate %.4f exceeds 5%%", rate)
	}
	if m := tb.bloom.m; m != bloomBits(5000) || m != 50000 {
		t.Fatalf("m = %d", m)
	}
}

func TestBloomVectors(t *testing.T) {
	// SHA-256("a") = ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb
	h1, h2 := bloomHashes([]byte("a"))
	if h1 != 0xca978112ca1bbdca || h2 != 0xfac231b39a23dc4d {
		t.Fatalf("h1=%x h2=%x", h1, h2)
	}
	if bloomBits(1) != 64 || bloomBits(6) != 64 || bloomBits(7) != 72 || bloomBits(100) != 1000 {
		t.Fatal("bloomBits")
	}
	if checksum([]byte("123456789")) != 0xE3069283 {
		t.Fatal("CRC32C check value")
	}
}

// corruptCase mutates a valid table copy and names the category expected.
type corruptCase struct {
	name     string
	category string
	mutate   func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte
}

func flip(b []byte, off int64) []byte { b[off] ^= 0xff; return b }

func TestCorruptionCategories(t *testing.T) {
	lsm := newLSMDir(t)
	rng := rand.New(rand.NewPCG(4, 5))
	recs := manyRecords(rng, 300, 60) // several blocks
	path, meta := buildTable(t, lsm, 11, recs, nil)
	valid, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f, reason := decodeFooter(valid[len(valid)-FooterSize:], int64(len(valid)), FormatVersion)
	if reason != "" {
		t.Fatal(reason)
	}
	idx, reason := decodeIndex(valid[f.indexOffset:f.indexOffset+f.indexLength], f, layoutV1)
	if reason != "" {
		t.Fatal(reason)
	}
	footerOff := int64(len(valid)) - FooterSize

	cases := []corruptCase{
		{"header magic", CategoryHeader, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			b[0] = 'X'
			binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
			return b
		}},
		{"header crc", CategoryHeader, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte { return flip(b, 21) }},
		{"header version", CategoryHeader, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			binary.BigEndian.PutUint16(b[8:10], 2)
			binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
			return b
		}},
		{"header tableId", CategoryHeader, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			binary.BigEndian.PutUint64(b[12:20], 12)
			binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
			return b
		}},
		{"block payload byte", CategoryDataBlock, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return flip(b, idx[1].offset+blockFrameSize+recordFixedSize+2)
		}},
		{"block crc", CategoryDataBlock, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return flip(b, idx[0].offset+idx[0].length-1)
		}},
		{"block record count", CategoryDataBlock, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			e := idx[2]
			frame := b[e.offset : e.offset+e.length]
			binary.BigEndian.PutUint32(frame[4:8], binary.BigEndian.Uint32(frame[4:8])+1)
			binary.BigEndian.PutUint32(frame[len(frame)-4:], checksum(frame[:len(frame)-4]))
			return b
		}},
		{"block key order", CategoryDataBlock, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			// Second record of block 1: change the last key byte to '0' so
			// it sorts before the first record, then fix the CRC.
			e := idx[1]
			frame := b[e.offset : e.offset+e.length]
			first, n, _ := decodeRecord(frame[8:], layoutV1)
			_ = first
			second := frame[8+n:]
			k := int(binary.BigEndian.Uint16(second[2:4]))
			second[recordFixedSize+k-1] = '0'
			binary.BigEndian.PutUint32(frame[len(frame)-4:], checksum(frame[:len(frame)-4]))
			return b
		}},
		{"index crc", CategoryIndex, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return flip(b, f.indexOffset+f.indexLength-1)
		}},
		{"index offset", CategoryIndex, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			region := b[f.indexOffset : f.indexOffset+f.indexLength]
			k := int(binary.BigEndian.Uint16(region[4:6]))
			off := 4 + 2 + k
			binary.BigEndian.PutUint64(region[off:], binary.BigEndian.Uint64(region[off:])+1)
			binary.BigEndian.PutUint32(region[len(region)-4:], checksum(region[:len(region)-4]))
			return b
		}},
		{"bloom crc", CategoryBloom, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return flip(b, f.bloomOffset+f.bloomLength-1)
		}},
		{"bloom k", CategoryBloom, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			region := b[f.bloomOffset : f.bloomOffset+f.bloomLength]
			binary.BigEndian.PutUint16(region[2:4], 0)
			binary.BigEndian.PutUint32(region[len(region)-4:], checksum(region[:len(region)-4]))
			return b
		}},
		{"bloom bit cleared", CategoryBloom, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			// Clear every bit of the first key, re-sign: the stored key
			// is now absent from the filter (false negative).
			region := b[f.bloomOffset : f.bloomOffset+f.bloomLength]
			m := binary.BigEndian.Uint64(region[4:12])
			h1, h2 := bloomHashes(recs[0].Key)
			for i := uint64(0); i < 7; i++ {
				p := (h1 + i*h2) % m
				region[bloomHeaderSize+p/8] &^= 1 << (p % 8)
			}
			binary.BigEndian.PutUint32(region[len(region)-4:], checksum(region[:len(region)-4]))
			return b
		}},
		{"footer crc", CategoryFooter, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return flip(b, footerOff+fTableID)
		}},
		{"footer magic", CategoryFooter, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return flip(b, footerOff+fMagic)
		}},
		{"footer version", CategoryFooter, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			ft := b[footerOff:]
			binary.BigEndian.PutUint16(ft[0:2], 9)
			binary.BigEndian.PutUint32(ft[fCRC:], checksum(ft[:fCRC]))
			return b
		}},
		{"footer entryCount", CategoryFooter, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			// One fewer than the blocks hold. One more would first fail
			// the filter's "n >= entryCount" rule and be BLOOM (FORMAT.md).
			ft := b[footerOff:]
			binary.BigEndian.PutUint64(ft[fEntryCount:], uint64(f.entryCount-1))
			binary.BigEndian.PutUint32(ft[fCRC:], checksum(ft[:fCRC]))
			return b
		}},
		{"footer maxKey", CategoryFooter, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			ft := b[footerOff:]
			ft[fMaxKey] = 'z'
			binary.BigEndian.PutUint32(ft[fCRC:], checksum(ft[:fCRC]))
			return b
		}},
		{"footer tableId vs name", CategoryFooter, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			ft := b[footerOff:]
			binary.BigEndian.PutUint64(ft[fTableID:], 12)
			binary.BigEndian.PutUint32(ft[fCRC:], checksum(ft[:fCRC]))
			return b
		}},
		{"truncated in the footer", CategoryTruncatedRegion, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return b[:len(b)-10]
		}},
		{"truncated in a block", CategoryTruncatedRegion, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return b[:idx[1].offset+5]
		}},
		{"empty file", CategoryTruncatedRegion, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte { return b[:0] }},
		{"appended bytes", CategoryFooter, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return append(b, 0, 0, 0)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, TableFileName(11))
			b := tc.mutate(t, append([]byte(nil), valid...), f, idx)
			if err := os.WriteFile(p, b, 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := Validate(p, meta.SizeBytes, nil)
			var ce *CorruptionError
			if !errors.As(err, &ce) {
				t.Fatalf("Validate: %v, want a CorruptionError", err)
			}
			if ce.Category() != tc.category {
				t.Fatalf("category %s (%v), want %s", ce.Category(), err, tc.category)
			}
			if strings.Contains(ce.Error(), dir) {
				t.Fatalf("error carries an absolute path: %v", err)
			}
			// Without the manifest size a short file is still never VALID.
			if _, err := Validate(p, 0, nil); err == nil {
				t.Fatal("Validate without expected size accepted a corrupt file")
			}
			// inspect reports the same category and never changes the file.
			insp, err := Inspect(p, meta.SizeBytes)
			if err != nil {
				t.Fatal(err)
			}
			if insp.Status != StatusCorrupt || insp.Corruption == nil || insp.Corruption.Category != tc.category {
				t.Fatalf("inspect %+v", insp.Corruption)
			}
			after, _ := os.ReadFile(p)
			if !bytes.Equal(after, b) {
				t.Fatal("inspect modified the file")
			}
		})
	}
}

// TestRuntimeBlockCorruptionIsAnError: a block that goes bad after Open
// (I7) makes Get and Scan fail with DATA_BLOCK, never "not found".
func TestRuntimeBlockCorruption(t *testing.T) {
	lsm := newLSMDir(t)
	rng := rand.New(rand.NewPCG(8, 9))
	recs := manyRecords(rng, 300, 60)
	path, meta := buildTable(t, lsm, 2, recs, nil)
	tb, err := OpenSized(path, meta.SizeBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	b, _ := os.ReadFile(path)
	e := tb.index[1]
	b[e.offset+blockFrameSize+recordFixedSize+1] ^= 0xff
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	key := tb.index[1].firstKey
	_, found, err := tb.Get(key)
	var ce *CorruptionError
	if found || !errors.As(err, &ce) || ce.Category() != CategoryDataBlock || !ce.StorageIO() {
		t.Fatalf("Get over a bad block: found=%v err=%v", found, err)
	}
	it, _ := tb.Scan(nil, nil)
	for it.Next() {
	}
	if !errors.As(it.Err(), &ce) || ce.Category() != CategoryDataBlock {
		t.Fatalf("Scan over a bad block: %v", it.Err())
	}
	it.Close()
	// A truncation under an open table is TRUNCATED_REGION.
	if err := os.Truncate(path, e.offset+3); err != nil {
		t.Fatal(err)
	}
	_, _, err = tb.Get(key)
	if !errors.As(err, &ce) || ce.Category() != CategoryTruncatedRegion {
		t.Fatalf("Get over a truncated file: %v", err)
	}
}

// TestFinalizeIOError injects IO_ERROR at each of the three finalize
// failpoints through the fsio hook and checks what is left on disk.
func TestFinalizeIOError(t *testing.T) {
	defer fsio.SetHook(nil)
	for _, fp := range []string{fpBeforeSync, fpBeforeRename, fpBeforeDirSync} {
		t.Run(fp, func(t *testing.T) {
			lsm := newLSMDir(t)
			c := stats.New()
			injected := errors.New("injected")
			var hits []string
			fsio.SetHook(func(ctx context.Context, name string) error {
				hits = append(hits, name)
				if name == fp {
					return injected
				}
				return nil
			})
			b, err := NewBuilder(lsm, 4, 2, c)
			if err != nil {
				t.Fatal(err)
			}
			b.Add(put("a", 1, []byte("x")))
			b.Add(put("b", 2, []byte("y")))
			_, err = b.Finalize(context.Background(), nil)
			if !errors.Is(err, injected) || !errors.Is(err, fsio.ErrInjected) {
				t.Fatalf("Finalize: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			if strings.Join(hits, ",") != strings.Join(hooksThrough(fp), ",") {
				t.Fatalf("hooks %v", hits)
			}
			tmp := filepath.Join(lsm, "tmp", TempTableFileName(4))
			final := filepath.Join(lsm, "sst", TableFileName(4))
			_, tmpErr := os.Lstat(tmp)
			_, finalErr := os.Lstat(final)
			switch fp {
			case fpBeforeSync, fpBeforeRename:
				if !errors.Is(tmpErr, os.ErrNotExist) || !errors.Is(finalErr, os.ErrNotExist) {
					t.Fatalf("after %s: tmp=%v final=%v, want both absent", fp, tmpErr, finalErr)
				}
				if c.Snapshot().TemporaryFilesRemoved != 1 {
					t.Fatal("temporary file removal not counted")
				}
			case fpBeforeDirSync:
				// Renamed but the directory sync failed: the file stays for
				// recovery to classify (orphan); nothing references it.
				if !errors.Is(tmpErr, os.ErrNotExist) || finalErr != nil {
					t.Fatalf("after %s: tmp=%v final=%v", fp, tmpErr, finalErr)
				}
				if c.Snapshot().TemporaryFilesRemoved != 0 {
					t.Fatal("a renamed file was counted as a removed temporary")
				}
			}
			// A retry is a new build with a new tableId and succeeds.
			fsio.SetHook(nil)
			buildTable(t, lsm, 5, []record.Record{put("a", 1, []byte("x"))}, c)
		})
	}
}

func hooksThrough(fp string) []string {
	all := []string{fpBeforeSync, fpBeforeRename, fpBeforeDirSync}
	for i, h := range all {
		if h == fp {
			return all[:i+1]
		}
	}
	return all
}

func TestExistingFinalNameIsAnError(t *testing.T) {
	lsm := newLSMDir(t)
	buildTable(t, lsm, 6, []record.Record{put("a", 1, nil)}, nil)
	b, err := NewBuilder(lsm, 6, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	b.Add(put("b", 2, nil))
	if _, err := b.Finalize(context.Background(), nil); err == nil {
		t.Fatal("Finalize replaced an existing table (I5)")
	}
	tb, err := Open(filepath.Join(lsm, "sst", TableFileName(6)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.MinKey()[0] != 'a' {
		t.Fatal("existing table was replaced")
	}
}

func TestInspectValid(t *testing.T) {
	lsm := newLSMDir(t)
	recs := []record.Record{put("a", 3, []byte("alpha")), del("b", 4), put("c", 1, []byte{})}
	path, meta := buildTable(t, lsm, 7, recs, nil)
	insp, err := Inspect(path, meta.SizeBytes)
	if err != nil {
		t.Fatal(err)
	}
	if insp.Status != StatusValid || insp.TableID != 7 || insp.FormatVersion != 1 || insp.Corruption != nil {
		t.Fatalf("%+v", insp)
	}
	if insp.Checksums != (InspectChecksums{ChecksumOK, ChecksumOK, ChecksumOK, ChecksumOK, ChecksumOK}) {
		t.Fatalf("checksums %+v", insp.Checksums)
	}
	if len(insp.Records) != 3 || len(insp.Blocks) != 1 || len(insp.Index) != 1 || insp.Footer == nil || insp.Bloom == nil {
		t.Fatalf("%+v", insp)
	}
	r := insp.Records
	if r[0].Kind != "PUT" || r[0].Value == nil || *r[0].Value != "YWxwaGE=" || r[0].ValueLength != 5 || r[0].Tombstone {
		t.Fatalf("record 0 %+v", r[0])
	}
	if r[1].Kind != "DELETE" || r[1].Value != nil || !r[1].Tombstone || r[1].ValueLength != 0 {
		t.Fatalf("record 1 %+v", r[1])
	}
	if r[2].Kind != "PUT" || r[2].Value == nil || *r[2].Value != "" || r[2].Tombstone {
		t.Fatalf("record 2 %+v", r[2])
	}
	for _, x := range r {
		if !x.BloomMaybe {
			t.Fatalf("bloomMaybe false for stored key %q", x.Key)
		}
	}
	if insp.Bloom.K != 7 || insp.Bloom.M != 64 || insp.Bloom.Hash != BloomHashName || insp.Bloom.BitOrder != BloomBitOrder {
		t.Fatalf("bloom %+v", insp.Bloom)
	}
	if insp.Index[0].Offset != HeaderSize || insp.Blocks[0].Offset != HeaderSize {
		t.Fatalf("offsets %+v %+v", insp.Index[0], insp.Blocks[0])
	}
}

// TestSmallTableExample prints the hex dump used as the example in
// FORMAT.md ("SSTable", "Primer") and pins the layout it documents.
func TestSmallTableExample(t *testing.T) {
	lsm := newLSMDir(t)
	recs := []record.Record{put("a", 1, []byte("x")), del("b", 2)}
	path, meta := buildTable(t, lsm, 1, recs, nil)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// header 24 | block 12+(17+1)+(17) = 47 | index 4+(2+1+8+4)+4 = 23 | bloom 20+8+4 = 32 | footer 360
	if len(b) != 24+47+23+32+360 || meta.SizeBytes != int64(len(b)) {
		t.Fatalf("size %d", len(b))
	}
	f, reason := decodeFooter(b[len(b)-FooterSize:], int64(len(b)), FormatVersion)
	if reason != "" || f.indexOffset != 71 || f.indexLength != 23 || f.bloomOffset != 94 || f.bloomLength != 32 {
		t.Fatalf("footer %+v %s", f, reason)
	}
	if testing.Verbose() {
		for off := 0; off < len(b); off += 16 {
			end := min(off+16, len(b))
			t.Logf("%04x  % x", off, b[off:end])
		}
	}
}
