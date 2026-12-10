package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"testing"

	"dlsm/internal/record"
)

func TestFrameRoundTrip(t *testing.T) {
	maxKey := []byte(strings.Repeat("k", MaxKeyLen))
	binaryValue := []byte{0x00, 0xff, 0x0a, 0x0d, 0x80}
	cases := []struct {
		name string
		f    Frame
		size int
	}{
		{"smallest put", Frame{KindPut, 1, []byte("a"), []byte{}, nil}, MinFrameLen},
		{"empty put", Frame{KindPut, 7, []byte("key"), []byte{}, nil}, 33},
		{"delete", Frame{KindDelete, 8, []byte("key"), nil, nil}, 33},
		{"non-text value", Frame{KindPut, 9, []byte("b"), binaryValue, nil}, 36},
		{"largest frame", Frame{KindPut, 1<<63 - 1, maxKey, make([]byte, MaxValueLen), nil}, MaxFrameLen},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := EncodeFrame(tc.f)
			if err != nil {
				t.Fatal(err)
			}
			if len(b) != tc.size {
				t.Fatalf("len = %d, want %d", len(b), tc.size)
			}
			total, d := checkLengthPrefix(b, layoutV1)
			if d != (defect{}) || int(total) != len(b) {
				t.Fatalf("prefix: total=%d %+v", total, d)
			}
			got, d := decodeFrame(b, layoutV1)
			if d != (defect{}) {
				t.Fatalf("decode: %+v", d)
			}
			if got.Kind != tc.f.Kind || got.MutationSequence != tc.f.MutationSequence ||
				!bytes.Equal(got.Key, tc.f.Key) || !bytes.Equal(got.Value, tc.f.Value) {
				t.Fatalf("round trip mismatch: %+v", got)
			}
		})
	}
}

func TestEncodeFrameRejectsInvalidInput(t *testing.T) {
	bad := []Frame{
		{KindPut, 0, []byte("a"), nil, nil},                                                                  // sequence 0
		{KindPut, 1, nil, nil, nil},                                                                          // empty key
		{KindPut, 1, []byte(strings.Repeat("k", 129)), nil, nil},                                             // key too long
		{KindPut, 1, []byte("a/b"), nil, nil},                                                                // bad key char
		{KindPut, 1, []byte("a"), make([]byte, MaxValueLen+1), nil},                                          // value too long
		{KindDelete, 1, []byte("a"), []byte{1}, nil},                                                         // DELETE with value
		{Kind(3), 1, []byte("a"), nil, nil},                                                                  // unknown kind
		{KindPut, 1, []byte("a"), nil, &record.Replication{PartitionID: 16, Epoch: 1, PartitionSequence: 1}}, // partition 16
		{KindPut, 1, []byte("a"), nil, &record.Replication{PartitionID: 0, Epoch: 0, PartitionSequence: 1}},  // epoch 0
		{KindPut, 1, []byte("a"), nil, &record.Replication{PartitionID: 0, Epoch: 1, PartitionSequence: 0}},  // partitionSequence 0
	}
	for i, f := range bad {
		if _, err := EncodeFrame(f); err == nil {
			t.Errorf("case %d: expected error", i)
		}
	}
}

// TestFrameFieldCorruption changes one byte in each field of a complete
// frame and checks that it is detected with the expected category and
// reason. The categories are the CP1-WAL-003 subcases: (c) length or
// complement → WAL_LENGTH_GUARD, (b) CRC → CHECKSUM, (a) a byte under the
// CRC → WAL_FRAME if a field check fails first, otherwise CHECKSUM.
func TestFrameFieldCorruption(t *testing.T) {
	good, _ := EncodeFrame(Frame{KindPut, 5, []byte("ab"), []byte("xyz"), nil}) // 35 bytes
	cases := []struct {
		field    string
		offset   int
		mask     byte
		category string
		reason   string
	}{
		{"totalFrameLength", 3, 0x01, CategoryWALLengthGuard, "frame length complement mismatch"},
		{"complement", 7, 0x01, CategoryWALLengthGuard, "frame length complement mismatch"},
		{"record version", 9, 0x01, CategoryWALFrame, "unsupported record version"},
		{"kind", 10, 0x01, CategoryWALFrame, "unknown record kind"},
		{"reserved", 11, 0x01, CategoryWALFrame, "record reserved byte not zero"},
		{"sequence", 19, 0x01, CategoryChecksum, "record checksum mismatch"},
		{"key length", 21, 0x01, CategoryWALFrame, "inner lengths do not match totalFrameLength"},
		{"value length", 25, 0x01, CategoryWALFrame, "inner lengths do not match totalFrameLength"},
		{"key, invalid character", 26, 0x01, CategoryWALFrame, "invalid key bytes"},
		{"key, still valid character", 26, 0x02, CategoryChecksum, "record checksum mismatch"},
		{"value", 29, 0x01, CategoryChecksum, "record checksum mismatch"},
		{"crc", 34, 0x01, CategoryChecksum, "record checksum mismatch"},
	}
	for _, tc := range cases {
		t.Run(tc.field, func(t *testing.T) {
			b := bytes.Clone(good)
			b[tc.offset] ^= tc.mask
			total, d := checkLengthPrefix(b, layoutV1)
			if d == (defect{}) {
				if int(total) != len(b) {
					t.Fatalf("length changed without detection")
				}
				_, d = decodeFrame(b, layoutV1)
			}
			if want := (defect{tc.category, tc.reason}); d != want {
				t.Fatalf("%+v, want %+v", d, want)
			}
		})
	}
}

// TestFrameRangeRules sets a field outside its range and rebuilds a
// valid CRC, so each range check is reached on its own: without it the
// frame would decode or fail with another reason (spec §16.3.1). Each is
// a field check, so the category is WAL_FRAME.
func TestFrameRangeRules(t *testing.T) {
	small := Frame{KindPut, 5, []byte("ab"), []byte("xyz"), nil} // 35 bytes
	maxValue := Frame{KindPut, 5, []byte("a"), make([]byte, MaxValueLen), nil}
	cases := []struct {
		name   string
		base   Frame
		edit   func(b []byte) []byte
		reason string
	}{
		{"key length zero", small, func(b []byte) []byte {
			// k = 0, v = 5 still adds up to totalFrameLength 35.
			binary.BigEndian.PutUint16(b[20:22], 0)
			binary.BigEndian.PutUint32(b[22:26], 5)
			return b
		}, "key length out of range"},
		{"value length above maximum", maxValue, func(b []byte) []byte {
			// One more value byte: v = 262145, and totalFrameLength
			// 262176 is still inside the length prefix bounds.
			b = append(b, 0)
			binary.BigEndian.PutUint32(b[0:4], uint32(len(b)))
			binary.BigEndian.PutUint32(b[4:8], ^uint32(len(b)))
			binary.BigEndian.PutUint32(b[22:26], MaxValueLen+1)
			return b
		}, "value length out of range"},
		{"DELETE with value", small, func(b []byte) []byte {
			b[10] = byte(KindDelete)
			return b
		}, "DELETE frame has a value"},
		{"sequence zero", small, func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[12:20], 0)
			return b
		}, "mutation sequence out of range"},
		{"sequence above int64", small, func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[12:20], 1<<63)
			return b
		}, "mutation sequence out of range"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := EncodeFrame(tc.base)
			if err != nil {
				t.Fatal(err)
			}
			b = tc.edit(b)
			resealFrame(b)
			total, d := checkLengthPrefix(b, layoutV1)
			if d != (defect{}) || int(total) != len(b) {
				t.Fatalf("prefix: total=%d %+v", total, d)
			}
			want := defect{CategoryWALFrame, tc.reason}
			if _, d := decodeFrame(b, layoutV1); d != want {
				t.Fatalf("%+v, want %+v", d, want)
			}
		})
	}
}

// TestFrameExample pins the bytes shown in FORMAT.md. The CRC was
// checked against an independent CRC32C implementation.
func TestFrameExample(t *testing.T) {
	b, _ := EncodeFrame(Frame{KindPut, 1, []byte("a"), []byte("1"), nil})
	const want = "00000020ffffffdf0001010000000000000000010001000000016131625d07cf"
	if got := hex.EncodeToString(b); got != want {
		t.Fatalf("frame hex = %s, want %s", got, want)
	}
}

// resealFrame recomputes the frame CRC after a test edited a field. The
// CRC is the last 4 bytes because the inner lengths still add up to
// len(b).
func resealFrame(b []byte) {
	crcAt := len(b) - 4
	binary.BigEndian.PutUint32(b[crcAt:], checksum(b[bodyOffset:crcAt]))
}
