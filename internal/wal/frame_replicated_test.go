package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"dlsm/internal/record"
)

// exampleID is p13-e1-s42 with the digest of PUT(alpha, "A"), the same
// operation as the replication log examples in FORMAT.md.
func exampleID(t *testing.T) *record.Replication {
	t.Helper()
	d, err := hex.DecodeString("10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d")
	if err != nil {
		t.Fatal(err)
	}
	id := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: 42}
	copy(id.Digest[:], d)
	return id
}

func replicatedFrame(t *testing.T, seq int64, kind Kind, key, value string, partitionSequence uint64) Frame {
	t.Helper()
	id := *exampleID(t)
	id.PartitionSequence = partitionSequence
	var v []byte
	if kind == KindPut {
		v = []byte(value)
	}
	return Frame{kind, seq, []byte(key), v, &id}
}

// TestReplicatedFrameExample pins the version 2 bytes shown in FORMAT.md,
// computed independently (Python, hand-written CRC32C checked on
// "123456789").
func TestReplicatedFrameExample(t *testing.T) {
	b, err := EncodeFrame(Frame{KindPut, 117, []byte("alpha"), []byte("A"), exampleID(t)})
	if err != nil {
		t.Fatal(err)
	}
	const want = "00000058ffffffa70002010000000000000000750000000d0000000000000001000000000000002a" +
		"10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d" +
		"000500000001616c7068614186dace68"
	if got := hex.EncodeToString(b); got != want {
		t.Fatalf("frame hex =\n%s, want\n%s", got, want)
	}
}

// TestReplicatedFrameRoundTrip decodes what EncodeFrame wrote, including
// a tombstone, an empty value and the largest frame, and checks that the
// decoded identity is its own memory.
func TestReplicatedFrameRoundTrip(t *testing.T) {
	maxKey := bytes.Repeat([]byte("k"), MaxKeyLen)
	id := exampleID(t)
	cases := []struct {
		name string
		f    Frame
		size int
	}{
		{"put", Frame{KindPut, 117, []byte("alpha"), []byte("A"), id}, 88},
		{"delete", Frame{KindDelete, 2, []byte("b"), nil, id}, 83},
		{"empty put", Frame{KindPut, 3, []byte("c"), []byte{}, id}, 83},
		{"largest", Frame{KindPut, 1<<63 - 1, maxKey, make([]byte, MaxValueLen),
			&record.Replication{PartitionID: 15, Epoch: 1<<64 - 1, PartitionSequence: 1<<64 - 1}}, MaxFrameLenReplicated},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := EncodeFrame(tc.f)
			if err != nil {
				t.Fatal(err)
			}
			if len(b) != tc.size {
				t.Fatalf("size %d, want %d", len(b), tc.size)
			}
			total, d := checkLengthPrefix(b[:lengthPrefixSize], layoutV2)
			if d != (defect{}) || int(total) != len(b) {
				t.Fatalf("prefix: total=%d %+v", total, d)
			}
			got, d := decodeFrame(b, layoutV2)
			if d != (defect{}) {
				t.Fatalf("decode: %+v", d)
			}
			if got.Kind != tc.f.Kind || got.MutationSequence != tc.f.MutationSequence ||
				!bytes.Equal(got.Key, tc.f.Key) || !bytes.Equal(got.Value, tc.f.Value) {
				t.Fatalf("got %+v", got)
			}
			if got.Replication == nil || *got.Replication != *tc.f.Replication {
				t.Fatalf("identity %+v, want %+v", got.Replication, tc.f.Replication)
			}
			b[40] ^= 0xFF // the digest in the buffer; the decoded copy must not change
			if *got.Replication != *tc.f.Replication {
				t.Fatal("decoded identity aliases the frame buffer")
			}
		})
	}
	if MinFrameLenReplicated != 83 || MaxFrameLenReplicated != 262354 {
		t.Fatalf("limits %d..%d, want 83..262354", MinFrameLenReplicated, MaxFrameLenReplicated)
	}
}

// TestReplicatedFrameFieldCorruption changes one byte in each identity
// field and reaches each range check on its own with a resealed CRC.
func TestReplicatedFrameFieldCorruption(t *testing.T) {
	good, _ := EncodeFrame(Frame{KindPut, 117, []byte("alpha"), []byte("A"), exampleID(t)})
	flips := []struct {
		field    string
		offset   int
		category string
		reason   string
	}{
		{"record version", 9, CategoryWALFrame, "unsupported record version"},
		{"partitionId", 23, CategoryChecksum, "record checksum mismatch"},
		{"epoch", 24, CategoryChecksum, "record checksum mismatch"},
		{"partitionSequence", 39, CategoryChecksum, "record checksum mismatch"},
		{"digest", 40, CategoryChecksum, "record checksum mismatch"},
		{"key length", 73, CategoryWALFrame, "inner lengths do not match totalFrameLength"},
		{"value length", 77, CategoryWALFrame, "inner lengths do not match totalFrameLength"},
		{"value", 83, CategoryChecksum, "record checksum mismatch"},
	}
	for _, tc := range flips {
		t.Run("flip "+tc.field, func(t *testing.T) {
			b := bytes.Clone(good)
			b[tc.offset] ^= 0x01
			if _, d := decodeFrame(b, layoutV2); d != (defect{tc.category, tc.reason}) {
				t.Fatalf("%+v, want %s %q", d, tc.category, tc.reason)
			}
		})
	}
	ranges := []struct {
		field  string
		edit   func(b []byte)
		reason string
	}{
		{"partitionId 16", func(b []byte) { binary.BigEndian.PutUint32(b[20:24], 16) }, "partitionId out of range"},
		{"epoch 0", func(b []byte) { binary.BigEndian.PutUint64(b[24:32], 0) }, "partition epoch is zero"},
		{"partitionSequence 0", func(b []byte) { binary.BigEndian.PutUint64(b[32:40], 0) }, "partition sequence is zero"},
	}
	for _, tc := range ranges {
		t.Run(tc.field, func(t *testing.T) {
			b := bytes.Clone(good)
			tc.edit(b)
			resealFrame(b)
			if _, d := decodeFrame(b, layoutV2); d != (defect{CategoryWALFrame, tc.reason}) {
				t.Fatalf("%+v, want WAL_FRAME %q", d, tc.reason)
			}
		})
	}
}

// TestScanVersionIsStrict: a standalone scan never accepts a version 2
// frame and a replica scan never accepts a version 1 frame. Both are
// CORRUPT, never skipped (I7).
func TestScanVersionIsStrict(t *testing.T) {
	v1, _ := buildSegment(t, 1, Frame{KindPut, 1, []byte("alpha"), []byte("A"), nil})
	v2, _ := buildSegment(t, 1, replicatedFrame(t, 1, KindPut, "alpha", "A", 42))
	for _, tc := range []struct {
		name string
		seg  []byte
		l    layout
	}{
		{"v2 frame in standalone scan", v2, layoutV1},
		{"v1 frame in replica scan", v1, layoutV2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := scan(bytes.NewReader(tc.seg), int64(len(tc.seg)), 1, tc.l, nil)
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != StatusCorrupt || res.ValidEnd != HeaderSize || res.Records != 0 {
				t.Fatalf("%+v", res)
			}
			if res.Category != CategoryWALFrame && res.Category != CategoryWALLengthGuard {
				t.Fatalf("category %s", res.Category)
			}
		})
	}
}

// TestScanReplicatedSegment reads a version 2 segment through the public
// entry, with its identities, and classifies a cut last frame as a torn
// tail at the frame's start, like version 1.
func TestScanReplicatedSegment(t *testing.T) {
	seg, starts := buildSegment(t, 7,
		replicatedFrame(t, 10, KindPut, "alpha", "A", 1),
		replicatedFrame(t, 11, KindDelete, "beta", "", 2),
		replicatedFrame(t, 12, KindPut, "gamma", "", 3),
	)
	dir := t.TempDir()
	path := filepath.Join(dir, SegmentFileName(7))
	if err := os.WriteFile(path, seg, 0o644); err != nil {
		t.Fatal(err)
	}
	var got []Frame
	res, err := ScanSegmentVersion(path, RecordVersionReplicated, func(f Frame) error { got = append(got, f); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusValid || res.Records != 3 || res.FirstSequence != 10 || res.LastSequence != 12 {
		t.Fatalf("%+v", res)
	}
	for i, f := range got {
		if f.Replication == nil || f.Replication.PartitionSequence != uint64(i+1) {
			t.Fatalf("frame %d identity %+v", i, f.Replication)
		}
	}
	if got[1].Kind != KindDelete || got[2].Kind != KindPut || len(got[2].Value) != 0 {
		t.Fatalf("tombstone and empty value must stay distinct: %+v", got)
	}

	for _, cut := range []int64{starts[2] + 3, starts[2] + 8, int64(len(seg)) - 1} {
		res, err := scan(bytes.NewReader(seg[:cut]), cut, 7, layoutV2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != StatusTornTail || res.ValidEnd != starts[2] || res.Records != 2 {
			t.Fatalf("cut %d: %+v", cut, res)
		}
	}

	if _, err := ScanSegmentVersion(path, 3, nil); err != errUnsupportedRecordVersion {
		t.Fatalf("version 3: %v", err)
	}
	// The standalone entry is unchanged: version 1 only.
	if res, _ := ScanSegment(path, nil); res.Status != StatusCorrupt {
		t.Fatalf("standalone scan of a replica segment: %+v", res)
	}
}

// TestReplicatedLengthGuard: the protected length uses the version 2
// bounds, so a version 1 maximum is not a limit there and 262355 is.
func TestReplicatedLengthGuard(t *testing.T) {
	for _, tc := range []struct {
		total uint32
		ok    bool
	}{
		{MinFrameLenReplicated - 1, false},
		{MinFrameLenReplicated, true},
		{MaxFrameLen + 1, true},
		{MaxFrameLenReplicated, true},
		{MaxFrameLenReplicated + 1, false},
	} {
		var p [lengthPrefixSize]byte
		binary.BigEndian.PutUint32(p[0:4], tc.total)
		binary.BigEndian.PutUint32(p[4:8], ^tc.total)
		_, d := checkLengthPrefix(p[:], layoutV2)
		if (d == (defect{})) != tc.ok {
			t.Errorf("total %d: %+v", tc.total, d)
		}
		if !tc.ok && d.category != CategoryWALLengthGuard {
			t.Errorf("total %d: category %s", tc.total, d.category)
		}
	}
}
