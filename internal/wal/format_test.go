package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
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
	for _, walSegmentID := range []int64{1, 7, 1<<63 - 1} {
		got, ok := ParseSegmentFileName(SegmentFileName(walSegmentID))
		if !ok || got != walSegmentID {
			t.Fatalf("round trip %d: got %d, ok=%v", walSegmentID, got, ok)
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
	for _, walSegmentID := range []int64{1, 9, 1<<63 - 1} {
		if d := decodeHeader(EncodeHeader(walSegmentID), walSegmentID); d != (defect{}) {
			t.Fatalf("walSegmentID %d: %+v", walSegmentID, d)
		}
	}
}

// TestHeaderEveryByteCorrupted flips each header byte. Every change must
// be detected; because the CRC is checked first, the category is always
// CHECKSUM (CP1-WAL-003 case d, FORMAT.md).
func TestHeaderEveryByteCorrupted(t *testing.T) {
	good := EncodeHeader(5)
	for i := 0; i < HeaderSize; i++ {
		b := bytes.Clone(good)
		b[i] ^= 0x01
		want := defect{CategoryChecksum, "segment header checksum mismatch"}
		if d := decodeHeader(b, 5); d != want {
			t.Fatalf("byte %d: %+v, want %+v", i, d, want)
		}
	}
}

// TestHeaderFieldChecks rebuilds a valid CRC after changing a field, so
// each field check is reached on its own. Every field failure behind a
// valid CRC is WAL_FRAME (FORMAT.md).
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
			want := defect{CategoryWALFrame, tc.reason}
			if d := decodeHeader(b, 5); d != want {
				t.Fatalf("%+v, want %+v", d, want)
			}
		})
	}
}

func TestHeaderIDMustMatchFileName(t *testing.T) {
	want := defect{CategoryWALFrame, "segment id does not match file name"}
	if d := decodeHeader(EncodeHeader(5), 6); d != want {
		t.Fatalf("%+v, want %+v", d, want)
	}
}

func TestHeaderWrongLength(t *testing.T) {
	good := EncodeHeader(5)
	for _, n := range []int{0, 1, HeaderSize - 1} {
		want := defect{CategoryWALFrame, "segment header incomplete"}
		if d := decodeHeader(good[:n], 5); d != want {
			t.Fatalf("len %d: %+v, want %+v", n, d, want)
		}
	}
}

func TestCorruptionError(t *testing.T) {
	var err error = fmt.Errorf("recovery: %w",
		NewCorruption(3, 24, CategoryChecksum, "record checksum mismatch"))
	var ce *CorruptionError
	if !errors.As(err, &ce) || ce.WalSegmentID != 3 || ce.Offset != 24 ||
		ce.Category() != CategoryChecksum || ce.Reason != "record checksum mismatch" {
		t.Fatalf("errors.As: %+v", ce)
	}
	if got := ce.Error(); got != "wal segment 3 corrupt at offset 24: CHECKSUM: record checksum mismatch" {
		t.Fatalf("message = %q", got)
	}
	// The engine finds the category through this interface
	// (internal/engine/contracts.go, categorized).
	var c interface {
		error
		Category() string
	}
	if !errors.As(err, &c) || c.Category() != CategoryChecksum {
		t.Fatal("CorruptionError does not expose Category() through errors.As")
	}
}

// TestCategoryNames pins the stable names from spec §29.2 (WAL-003) and
// the team name WAL_SEQUENCE_ORDER (CLAUDE.md §10-G13). Tests and
// lastFatalError.code compare these strings, so they never change.
func TestCategoryNames(t *testing.T) {
	for got, want := range map[string]string{
		CategoryWALFrame:         "WAL_FRAME",
		CategoryWALLengthGuard:   "WAL_LENGTH_GUARD",
		CategoryChecksum:         "CHECKSUM",
		CategoryWALSequenceOrder: "WAL_SEQUENCE_ORDER",
	} {
		if got != want {
			t.Errorf("category %q, want %q", got, want)
		}
	}
}

// resealHeader recomputes the header CRC after a test edited a field.
func resealHeader(b []byte) {
	binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
}
