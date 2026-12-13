// Owner: Dimi (CP2 area E).
//
// replicated_test.go checks format version 2 (FORMAT.md, "Identitet
// operacije u SSTable zapisu"): the exact bytes of the documented example,
// the round trip of every record shape with its identity, the profile rule
// (a replica engine reads only version 2, a standalone engine only version
// 1), the builder's refusals, corruption of every new field, the identity
// of the highest record for recovery, and the inspector's output.

package sstable

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/record"
	"dlsm/internal/stats"
)

// mustDigest decodes a 64-character hex digest.
func mustDigest(t *testing.T, s string) (d [32]byte) {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		t.Fatalf("digest %q: %v", s, err)
	}
	copy(d[:], b)
	return d
}

// ident is operation p13-e1-s<partitionSequence>; the digest is the
// canonical one when given, otherwise it only differs per sequence.
func ident(partitionSequence uint64, digest [32]byte) *record.Replication {
	id := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: partitionSequence, Digest: digest}
	if digest == ([32]byte{}) {
		id.Digest[0], id.Digest[31] = byte(partitionSequence), 0xAB
	}
	return id
}

// withIdentity gives every record of recs an identity in record order.
func withIdentity(recs []record.Record) []record.Record {
	out := make([]record.Record, len(recs))
	for i, r := range recs {
		r.Replication = ident(uint64(i+1), [32]byte{})
		out[i] = r
	}
	return out
}

// buildFormat is buildTable for a chosen format.
func buildFormat(t *testing.T, f Format, lsm string, tableID int64, recs []record.Record, c *stats.Counters) (string, Meta) {
	t.Helper()
	b, err := f.NewBuilder(lsm, tableID, int64(len(recs)), c)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, r := range recs {
		if err := b.Add(r); err != nil {
			t.Fatalf("Add %q: %v", r.Key, err)
		}
	}
	meta, err := b.Finalize(t.Context(), nil)
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	return filepath.Join(lsm, "sst", TableFileName(tableID)), meta
}

// TestReplicatedTableExample pins the version 2 bytes shown in FORMAT.md,
// computed independently (Python: hand-written CRC32C checked on
// "123456789", digests checked against the WAL example, Bloom bits checked
// against the version 1 example).
func TestReplicatedTableExample(t *testing.T) {
	lsm := newLSMDir(t)
	d1 := mustDigest(t, "97c2f0818c8c1a328351936e7ffd69e07c2baaaf2f85891c446292e6ceafd1e2")
	d2 := mustDigest(t, "8dcb1b67cbbf6a4264a395b87919b341086918074a5aa2968aa2fcd904c61f9c")
	r1, r2 := put("a", 1, []byte("x")), del("b", 2)
	r1.Replication, r2.Replication = ident(42, d1), ident(43, d2)
	path, meta := buildFormat(t, Replicated, lsm, 1, []record.Record{r1, r2}, nil)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// header 24 | block 12+(68+1+1)+(68+1) = 151 | index 23 | bloom 32 | footer 360
	if len(b) != 590 || meta.SizeBytes != 590 || meta.BlockCount != 1 || meta.EntryCount != 2 {
		t.Fatalf("size %d meta %+v", len(b), meta)
	}
	want := "4c534d5353543031" + "0002" + "0000" + "0000000000000001" + "8f40c109" + // header: magic, version 2, reserved, tableId, CRC32C
		"0000008b" + "00000002" + // block: L = 139, 2 records
		"01" + "00" + "0001" + "00000001" + "0000000000000001" + // PUT, k=1, v=1, sequence 1
		"0000000d" + "0000000000000001" + "000000000000002a" + // p = 13, epoch 1, partitionSequence 42
		"97c2f0818c8c1a328351936e7ffd69e07c2baaaf2f85891c446292e6ceafd1e2" + "61" + "78" + // digest, "a", "x"
		"02" + "00" + "0001" + "00000000" + "0000000000000002" + // DELETE, k=1, v=0, sequence 2
		"0000000d" + "0000000000000001" + "000000000000002b" + // p = 13, epoch 1, partitionSequence 43
		"8dcb1b67cbbf6a4264a395b87919b341086918074a5aa2968aa2fcd904c61f9c" + "62" + // digest, "b"
		"b2073c53" + // CRC32C of the block
		"00000001" + "0001" + "61" + "0000000000000018" + "00000097" + "251fb2b4" + // index: 1 entry, "a", offset 24, length 151, CRC32C
		"0001" + "0007" + "0000000000000040" + "0000000000000002" + "000d8841100212c0" + "bd1b7f66" + // bloom
		"0002" + "0000" + "0000000000000001" + // footer: version 2, reserved, tableId
		"0000000000000018" + "0000000000000097" + "00000000000000af" + "0000000000000017" + // data 24+151, index 175+23
		"00000000000000c6" + "0000000000000020" + // bloom 198+32
		"00000001" + "0000000000000002" + "0000000000000001" + "0000000000000002" + // blockCount, entryCount, min/maxSequence
		"0001" + "61" + strings.Repeat("00", 127) + "0001" + "62" + strings.Repeat("00", 127) + // minKey, maxKey
		"7b39e5f2" + "4c534d5353544631" // CRC32C of the footer, magic
	if got := hex.EncodeToString(b); got != want {
		t.Fatalf("table hex =\n%s, want\n%s", got, want)
	}
	if testing.Verbose() {
		for off := 0; off < len(b); off += 16 {
			end := min(off+16, len(b))
			t.Logf("%04x  % x", off, b[off:end])
		}
	}
}

// TestReplicatedRoundTrip: every record shape with its identity comes back
// from Get, Scan and All exactly, the identity is its own memory, and the
// table reports the identity of its highest record.
func TestReplicatedRoundTrip(t *testing.T) {
	lsm := newLSMDir(t)
	c := stats.New()
	maxKey := strings.Repeat("k", MaxKeyLen)
	recs := []record.Record{
		put("a", 3, []byte("alpha")),
		del("b", 4),
		put("c", 1, []byte{}),
		put("d", 2, []byte{0, 0xff, 0x10, '\n'}),
		put(maxKey, 1<<63-1, bytes.Repeat([]byte{7}, MaxValueLen)),
	}
	recs = withIdentity(recs)
	recs[4].Replication = &record.Replication{PartitionID: 15, Epoch: 1<<64 - 1, PartitionSequence: 1<<64 - 1}
	path, meta := buildFormat(t, Replicated, lsm, 7, recs, c)
	if meta.EntryCount != 5 || meta.BlockCount != 2 || meta.MaxSequence != 1<<63-1 {
		t.Fatalf("meta %+v", meta)
	}
	tb, err := Replicated.OpenSized(path, meta.SizeBytes, c)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if tb.Meta() != meta {
		t.Fatalf("open meta %+v, build meta %+v", tb.Meta(), meta)
	}
	same := func(name string, got, want record.Record) {
		t.Helper()
		if got.Kind != want.Kind || got.MutationSequence != want.MutationSequence || !bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) {
			t.Fatalf("%s: %+v, want %+v", name, got, want)
		}
		if got.Replication == nil || *got.Replication != *want.Replication {
			t.Fatalf("%s identity %+v, want %+v", name, got.Replication, want.Replication)
		}
		if got.Replication == want.Replication {
			t.Fatalf("%s: decoded identity shares memory with the input", name)
		}
	}
	for _, r := range recs {
		got, found, err := tb.Get(r.Key)
		if err != nil || !found {
			t.Fatalf("Get %q: found=%v err=%v", r.Key, found, err)
		}
		same("Get "+string(r.Key[:1]), got, r)
	}
	for name, open := range map[string]func() (record.Iterator, error){
		"Scan": func() (record.Iterator, error) { return tb.Scan(nil, nil) },
		"All":  tb.All,
	} {
		it, err := open()
		if err != nil {
			t.Fatal(err)
		}
		var ids []*record.Replication
		for i := 0; it.Next(); i++ {
			same(name, it.Record(), recs[i])
			ids = append(ids, it.Record().Replication)
		}
		if err := it.Err(); err != nil || len(ids) != len(recs) {
			t.Fatalf("%s: %d records, %v", name, len(ids), err)
		}
		it.Close()
		for i := 1; i < len(ids); i++ {
			if ids[i] == ids[i-1] {
				t.Fatalf("%s: two records share one identity value", name)
			}
		}
	}
	id, seq, ok := tb.LastIdentity()
	if !ok || seq != 1<<63-1 || id != *recs[4].Replication {
		t.Fatalf("LastIdentity = %+v %d %v, want the record with the highest sequence", id, seq, ok)
	}
	// Many records over many blocks, with Get across blocks and a Scan.
	rng := rand.New(rand.NewPCG(7, 7))
	many := withIdentity(manyRecords(rng, 1500, 100))
	path, meta = buildFormat(t, Replicated, lsm, 8, many, c)
	if meta.BlockCount < 30 {
		t.Fatalf("blockCount %d", meta.BlockCount)
	}
	big, err := Replicated.OpenSized(path, meta.SizeBytes, c)
	if err != nil {
		t.Fatal(err)
	}
	defer big.Close()
	for _, i := range []int{0, 1, 700, 1499} {
		got, found, err := big.Get(many[i].Key)
		if err != nil || !found {
			t.Fatalf("Get %q: %v %v", many[i].Key, found, err)
		}
		same("Get many", got, many[i])
	}
	it, _ := big.Scan([]byte("key-000500"), []byte("key-000510"))
	n := 0
	for it.Next() {
		same("Scan many", it.Record(), many[500+n])
		n++
	}
	if it.Err() != nil || n != 10 {
		t.Fatalf("scan: %d records, %v", n, it.Err())
	}
	it.Close()
	if id, seq, ok := big.LastIdentity(); !ok || seq != 1500 || id != *many[1499].Replication {
		t.Fatalf("LastIdentity = %+v %d %v", id, seq, ok)
	}
}

// TestStandaloneTableHasNoIdentity: a version 1 table reports no identity.
func TestStandaloneTableHasNoIdentity(t *testing.T) {
	lsm := newLSMDir(t)
	path, meta := buildTable(t, lsm, 3, []record.Record{put("a", 1, []byte("x"))}, nil)
	tb, err := OpenSized(path, meta.SizeBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if _, _, ok := tb.LastIdentity(); ok {
		t.Fatal("standalone table reports an identity")
	}
	if r, _, _ := tb.Get([]byte("a")); r.Replication != nil {
		t.Fatalf("standalone record carries an identity: %+v", r.Replication)
	}
}

// TestFormatProfileMismatch: each profile reads only its own version
// (FORMAT.md). The other version is FOOTER "unsupported format version",
// in Open, Validate and Inspect; a header whose version differs from the
// footer's is HEADER.
func TestFormatProfileMismatch(t *testing.T) {
	lsm := newLSMDir(t)
	recs := []record.Record{put("a", 1, []byte("x")), del("b", 2)}
	v1Path, v1Meta := buildTable(t, lsm, 1, recs, nil)
	v2Path, v2Meta := buildFormat(t, Replicated, lsm, 2, withIdentity(recs), nil)
	cases := []struct {
		name   string
		format Format
		path   string
		size   int64
	}{
		{"version 1 read by the replica profile", Replicated, v1Path, v1Meta.SizeBytes},
		{"version 2 read by the standalone profile", Standalone, v2Path, v2Meta.SizeBytes},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.format.OpenSized(tc.path, tc.size, nil)
			var ce *CorruptionError
			if !errors.As(err, &ce) || ce.Category() != CategoryFooter || ce.Reason != "unsupported format version" {
				t.Fatalf("OpenSized: %v", err)
			}
			if _, err := tc.format.Validate(tc.path, tc.size, nil); !errors.As(err, &ce) || ce.Category() != CategoryFooter {
				t.Fatalf("Validate: %v", err)
			}
			insp, err := tc.format.Inspect(tc.path, tc.size)
			if err != nil {
				t.Fatal(err)
			}
			if insp.Status != StatusCorrupt || insp.Corruption == nil || insp.Corruption.Category != CategoryFooter ||
				insp.FormatVersion != int(tc.format.Version()) || insp.Checksums.Footer != ChecksumInvalid {
				t.Fatalf("inspect %+v %+v", insp.Checksums, insp.Corruption)
			}
		})
	}
	// Header version 1 on a version 2 table: the footer decides, the
	// header must agree.
	b, err := os.ReadFile(v2Path)
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint16(b[8:10], 1)
	binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
	p := filepath.Join(t.TempDir(), TableFileName(2))
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	var ce *CorruptionError
	if _, err := Replicated.Validate(p, int64(len(b)), nil); !errors.As(err, &ce) || ce.Category() != CategoryHeader {
		t.Fatalf("header version 1 in a version 2 table: %v", err)
	}
	// An unknown Format is refused before any file is touched.
	if _, err := (Format{}).NewBuilder(lsm, 9, 1, nil); err == nil {
		t.Fatal("zero Format built a table")
	}
	if _, err := os.Lstat(filepath.Join(lsm, "tmp", TempTableFileName(9))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("zero Format created a file: %v", err)
	}
	if _, err := (Format{}).OpenSized(v2Path, v2Meta.SizeBytes, nil); err == nil {
		t.Fatal("zero Format opened a table")
	}
}

// TestReplicatedBuilderRejects: the replica builder refuses a record
// without an identity or with an identity outside its ranges; the
// standalone builder refuses a record with an identity. Nothing of a
// refused record reaches the file.
func TestReplicatedBuilderRejects(t *testing.T) {
	lsm := newLSMDir(t)
	bad := func(id *record.Replication) record.Record {
		r := put("a", 1, []byte("x"))
		r.Replication = id
		return r
	}
	cases := []struct {
		name   string
		format Format
		rec    record.Record
		reason string
	}{
		{"no identity", Replicated, bad(nil), "without replication identity"},
		{"partitionId 16", Replicated, bad(&record.Replication{PartitionID: 16, Epoch: 1, PartitionSequence: 1}), "partitionId out of range"},
		{"epoch 0", Replicated, bad(&record.Replication{PartitionID: 13, Epoch: 0, PartitionSequence: 1}), "partition epoch is zero"},
		{"partitionSequence 0", Replicated, bad(&record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: 0}), "partition sequence is zero"},
		{"identity in a standalone table", Standalone, bad(ident(1, [32]byte{})), "carries a replication identity"},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := tc.format.NewBuilder(lsm, int64(10+i), 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			if err := b.Add(tc.rec); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("Add: %v, want %q", err, tc.reason)
			}
			if _, err := b.Finalize(t.Context(), nil); !errors.Is(err, ErrEmptyInput) {
				t.Fatalf("Finalize after a refused record: %v, want ErrEmptyInput", err)
			}
		})
	}
}

// TestReplicatedCorruption: each new field is validated and every damage
// is DATA_BLOCK (or TRUNCATED_REGION when it cuts the identity), never a
// record without identity; the index enforces the version 2 block bounds.
func TestReplicatedCorruption(t *testing.T) {
	lsm := newLSMDir(t)
	rng := rand.New(rand.NewPCG(9, 9))
	recs := withIdentity(manyRecords(rng, 200, 60))
	path, meta := buildFormat(t, Replicated, lsm, 11, recs, nil)
	valid, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f, reason := decodeFooter(valid[len(valid)-FooterSize:], int64(len(valid)), FormatVersionReplicated)
	if reason != "" {
		t.Fatal(reason)
	}
	idx, reason := decodeIndex(valid[f.indexOffset:f.indexOffset+f.indexLength], f, layoutV2)
	if reason != "" {
		t.Fatal(reason)
	}
	// field patches the first record of block 1 at offset off (from the
	// record start) and re-signs the block.
	field := func(off int, patch func([]byte)) func(*testing.T, []byte, footer, []indexEntry) []byte {
		return func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			e := idx[1]
			frame := b[e.offset : e.offset+e.length]
			patch(frame[blockFrameSize-4+off:])
			binary.BigEndian.PutUint32(frame[len(frame)-4:], checksum(frame[:len(frame)-4]))
			return b
		}
	}
	cases := []corruptCase{
		{"partitionId 16", CategoryDataBlock, field(identityOffset, func(b []byte) { binary.BigEndian.PutUint32(b, 16) })},
		{"epoch 0", CategoryDataBlock, field(identityOffset+4, func(b []byte) { binary.BigEndian.PutUint64(b, 0) })},
		{"partitionSequence 0", CategoryDataBlock, field(identityOffset+12, func(b []byte) { binary.BigEndian.PutUint64(b, 0) })},
		{"digest byte without re-signing", CategoryDataBlock, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return flip(b, idx[1].offset+blockFrameSize-4+identityOffset+20+5)
		}},
		{"index block length below the version 2 minimum", CategoryIndex, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			// Shrink the first entry's length to the version 1 minimum and
			// grow the second so the chain still ends at the data end.
			region := b[f.indexOffset : f.indexOffset+f.indexLength]
			k := int(binary.BigEndian.Uint16(region[4:6]))
			first := region[4+2+k+8:]
			old := binary.BigEndian.Uint32(first)
			binary.BigEndian.PutUint32(first, MinBlockLen)
			k2 := int(binary.BigEndian.Uint16(region[4+2+k+12:]))
			second := region[4+2+k+12+2+k2:]
			binary.BigEndian.PutUint64(second, uint64(HeaderSize+MinBlockLen))
			binary.BigEndian.PutUint32(second[8:], binary.BigEndian.Uint32(second[8:])+old-MinBlockLen)
			binary.BigEndian.PutUint32(region[len(region)-4:], checksum(region[:len(region)-4]))
			return b
		}},
		{"truncated inside an identity", CategoryTruncatedRegion, func(t *testing.T, b []byte, f footer, idx []indexEntry) []byte {
			return b[:idx[1].offset+blockFrameSize-4+identityOffset+10]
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
			_, err := Replicated.Validate(p, meta.SizeBytes, nil)
			var ce *CorruptionError
			if !errors.As(err, &ce) {
				t.Fatalf("Validate: %v, want a CorruptionError", err)
			}
			if ce.Category() != tc.category {
				t.Fatalf("category %s (%v), want %s", ce.Category(), err, tc.category)
			}
			insp, err := Replicated.Inspect(p, meta.SizeBytes)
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

// TestReplicatedInspect: every record shows its identity as in
// inspect wal; a standalone table shows none.
func TestReplicatedInspect(t *testing.T) {
	lsm := newLSMDir(t)
	d1 := mustDigest(t, "97c2f0818c8c1a328351936e7ffd69e07c2baaaf2f85891c446292e6ceafd1e2")
	r1, r2 := put("a", 1, []byte("x")), del("b", 2)
	r1.Replication, r2.Replication = ident(42, d1), ident(43, [32]byte{})
	path, meta := buildFormat(t, Replicated, lsm, 1, []record.Record{r1, r2}, nil)
	insp, err := Replicated.Inspect(path, meta.SizeBytes)
	if err != nil {
		t.Fatal(err)
	}
	if insp.Status != StatusValid || insp.FormatVersion != 2 || len(insp.Records) != 2 {
		t.Fatalf("%+v", insp)
	}
	want := []*InspectReplication{
		{OperationID: "p13-e1-s42", PartitionID: 13, Epoch: 1, PartitionSequence: 42, OperationDigest: "97c2f0818c8c1a328351936e7ffd69e07c2baaaf2f85891c446292e6ceafd1e2"},
		{OperationID: "p13-e1-s43", PartitionID: 13, Epoch: 1, PartitionSequence: 43, OperationDigest: "2b" + strings.Repeat("00", 30) + "ab"},
	}
	for i, r := range insp.Records {
		if r.Replication == nil || *r.Replication != *want[i] {
			t.Fatalf("record %d replication %+v, want %+v", i, r.Replication, want[i])
		}
	}
	if insp.Records[1].Value != nil || !insp.Records[1].Tombstone {
		t.Fatalf("tombstone %+v", insp.Records[1])
	}
	v1Path, v1Meta := buildTable(t, lsm, 2, []record.Record{put("a", 1, []byte("x"))}, nil)
	v1, err := Inspect(v1Path, v1Meta.SizeBytes)
	if err != nil {
		t.Fatal(err)
	}
	if v1.FormatVersion != 1 || v1.Records[0].Replication != nil {
		t.Fatalf("standalone inspect %+v", v1.Records[0])
	}
}
