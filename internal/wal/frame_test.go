package wal

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	maxKey := []byte(strings.Repeat("k", MaxKeyLen))
	binaryValue := []byte{0x00, 0xff, 0x0a, 0x0d, 0x80}
	cases := []struct {
		name string
		f    Frame
		size int
	}{
		{"smallest put", Frame{KindPut, 1, []byte("a"), []byte{}}, MinFrameLen},
		{"empty put", Frame{KindPut, 7, []byte("key"), []byte{}}, 33},
		{"delete", Frame{KindDelete, 8, []byte("key"), nil}, 33},
		{"non-text value", Frame{KindPut, 9, []byte("b"), binaryValue}, 36},
		{"largest frame", Frame{KindPut, 1<<63 - 1, maxKey, make([]byte, MaxValueLen)}, MaxFrameLen},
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
			total, reason := checkLengthPrefix(b)
			if reason != "" || int(total) != len(b) {
				t.Fatalf("prefix: total=%d reason=%q", total, reason)
			}
			got, reason := decodeFrame(b)
			if reason != "" {
				t.Fatalf("decode: %s", reason)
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
		{KindPut, 0, []byte("a"), nil},                         // sequence 0
		{KindPut, 1, nil, nil},                                 // empty key
		{KindPut, 1, []byte(strings.Repeat("k", 129)), nil},    // key too long
		{KindPut, 1, []byte("a/b"), nil},                       // bad key char
		{KindPut, 1, []byte("a"), make([]byte, MaxValueLen+1)}, // value too long
		{KindDelete, 1, []byte("a"), []byte{1}},                // DELETE with value
		{Kind(3), 1, []byte("a"), nil},                         // unknown kind
	}
	for i, f := range bad {
		if _, err := EncodeFrame(f); err == nil {
			t.Errorf("case %d: expected error", i)
		}
	}
}

// TestFrameFieldCorruption changes one byte in each field of a complete
// frame and checks that it is detected with the expected reason.
func TestFrameFieldCorruption(t *testing.T) {
	good, _ := EncodeFrame(Frame{KindPut, 5, []byte("ab"), []byte("xyz")}) // 35 bytes
	cases := []struct {
		field  string
		offset int
		mask   byte
		reason string
	}{
		{"totalFrameLength", 3, 0x01, "frame length complement mismatch"},
		{"complement", 7, 0x01, "frame length complement mismatch"},
		{"record version", 9, 0x01, "unsupported record version"},
		{"kind", 10, 0x01, "unknown record kind"},
		{"reserved", 11, 0x01, "record reserved byte not zero"},
		{"sequence", 19, 0x01, "record checksum mismatch"},
		{"key length", 21, 0x01, "inner lengths do not match totalFrameLength"},
		{"value length", 25, 0x01, "inner lengths do not match totalFrameLength"},
		{"key, invalid character", 26, 0x01, "invalid key bytes"},
		{"key, still valid character", 26, 0x02, "record checksum mismatch"},
		{"value", 29, 0x01, "record checksum mismatch"},
		{"crc", 34, 0x01, "record checksum mismatch"},
	}
	for _, tc := range cases {
		t.Run(tc.field, func(t *testing.T) {
			b := bytes.Clone(good)
			b[tc.offset] ^= tc.mask
			total, reason := checkLengthPrefix(b)
			if reason == "" {
				if int(total) != len(b) {
					t.Fatalf("length changed without detection")
				}
				_, reason = decodeFrame(b)
			}
			if reason != tc.reason {
				t.Fatalf("reason = %q, want %q", reason, tc.reason)
			}
		})
	}
}

// TestFrameExample pins the bytes shown in FORMAT.md. The CRC was
// checked against an independent CRC32C implementation.
func TestFrameExample(t *testing.T) {
	b, _ := EncodeFrame(Frame{KindPut, 1, []byte("a"), []byte("1")})
	const want = "00000020ffffffdf0001010000000000000000010001000000016131625d07cf"
	if got := hex.EncodeToString(b); got != want {
		t.Fatalf("frame hex = %s, want %s", got, want)
	}
}
