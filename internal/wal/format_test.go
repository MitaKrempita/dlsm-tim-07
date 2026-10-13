package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"testing"
)

func TestChecksumIsCastagnoli(t *testing.T) {
	// Known CRC32C check value; the IEEE polynomial gives 0xCBF43926.
	if got := checksum([]byte("123456789")); got != 0xE3069283 {
		t.Fatalf("checksum = %#x, want 0xe3069283", got)
	}
}

func TestFrameSizeLimits(t *testing.T) {
	if MinFrameLen != 31 || MaxFrameLen != 262302 {
		t.Fatalf("frame limits = %d..%d, want 31..262302", MinFrameLen, MaxFrameLen)
	}
}

func TestSegmentFileName(t *testing.T) {
	if got := SegmentFileName(7); got != "wal-00000000000000000007.log" {
		t.Fatalf("got %s", got)
	}
	for _, id := range []int64{1, 7, 1<<63 - 1} {
		got, ok := ParseSegmentFileName(SegmentFileName(id))
		if !ok || got != id {
			t.Fatalf("round trip %d: got %d, ok=%v", id, got, ok)
		}
	}
	for _, bad := range []string{
		"wal-00000000000000000000.log",  // ID 0
		"wal-0000000000000000007.log",   // 19 digits
		"wal-000000000000000000007.log", // 21 digits
		"wal-0000000000000000000x.log",
		"wal-+0000000000000000007.log",
		"wal-00000000000000000007.log.tmp",
		"wal-00000000000000000007",
		"sst-00000000000000000007.sst",
		"wal-99999999999999999999.log", // above 2^63-1
	} {
		if _, ok := ParseSegmentFileName(bad); ok {
			t.Errorf("%s accepted", bad)
		}
	}
}

// TestHeaderExample pins the bytes shown in FORMAT.md. The CRC was
// checked against an independent CRC32C implementation.
func TestHeaderExample(t *testing.T) {
	const want = "4c534d57414c3031000100000000000000000001e85678a9"
	if got := hex.EncodeToString(EncodeHeader(1)); got != want {
		t.Fatalf("header hex = %s, want %s", got, want)
	}
}

func TestHeaderRoundTrip(t *testing.T) {
	for _, id := range []int64{1, 9, 1<<63 - 1} {
		if reason := decodeHeader(EncodeHeader(id), id); reason != "" {
			t.Fatalf("id %d: %s", id, reason)
		}
	}
}

// TestHeaderEveryByteCorrupted flips each header byte. Every change must
// be detected; because the CRC is checked first, the reason is always
// the checksum (CP1-WAL-003 case d).
func TestHeaderEveryByteCorrupted(t *testing.T) {
	good := EncodeHeader(5)
	for i := 0; i < HeaderSize; i++ {
		b := bytes.Clone(good)
		b[i] ^= 0x01
		if reason := decodeHeader(b, 5); reason != "segment header checksum mismatch" {
			t.Fatalf("byte %d: reason = %q", i, reason)
		}
	}
}

// TestHeaderFieldChecks rebuilds a valid CRC after changing a field, so
// each field check is reached on its own.
func TestHeaderFieldChecks(t *testing.T) {
	cases := []struct {
		name   string
		edit   func(b []byte)
		reason string
	}{
		{"magic", func(b []byte) { b[7] = '2' }, "bad segment magic"},
		{"version", func(b []byte) { b[9] = 2 }, "unsupported segment format version"},
		{"reserved", func(b []byte) { b[11] = 1 }, "segment header reserved field not zero"},
		{"id zero", func(b []byte) { clear(b[12:20]) }, "segment id does not match file name"},
		{"id above int64", func(b []byte) { b[12] = 0x80 }, "segment id does not match file name"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := EncodeHeader(5)
			tc.edit(b)
			resealHeader(b)
			if reason := decodeHeader(b, 5); reason != tc.reason {
				t.Fatalf("reason = %q, want %q", reason, tc.reason)
			}
		})
	}
}

func TestHeaderIDMustMatchFileName(t *testing.T) {
	if reason := decodeHeader(EncodeHeader(5), 6); reason != "segment id does not match file name" {
		t.Fatalf("reason = %q", reason)
	}
}

func TestHeaderWrongLength(t *testing.T) {
	good := EncodeHeader(5)
	for _, n := range []int{0, 1, HeaderSize - 1} {
		if reason := decodeHeader(good[:n], 5); reason != "segment header incomplete" {
			t.Fatalf("len %d: reason = %q", n, reason)
		}
	}
}

func TestCorruptionErrorMessage(t *testing.T) {
	var err error = &CorruptionError{Offset: 24, Reason: "record checksum mismatch"}
	var ce *CorruptionError
	if !errors.As(err, &ce) || ce.Offset != 24 {
		t.Fatalf("errors.As failed: %v", err)
	}
	if got := err.Error(); got != "wal corruption at offset 24: record checksum mismatch" {
		t.Fatalf("message = %q", got)
	}
}

// resealHeader recomputes the header CRC after a test edited a field.
func resealHeader(b []byte) {
	binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
}
