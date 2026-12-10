package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// buildSegment returns a header for walSegmentID followed by the frames,
// plus the start offset of each frame.
func buildSegment(t *testing.T, walSegmentID int64, frames ...Frame) ([]byte, []int64) {
	t.Helper()
	seg := EncodeHeader(walSegmentID)
	var starts []int64
	for _, f := range frames {
		b, err := EncodeFrame(f)
		if err != nil {
			t.Fatal(err)
		}
		starts = append(starts, int64(len(seg)))
		seg = append(seg, b...)
	}
	return seg, starts
}

func threeFrames(t *testing.T) ([]byte, []int64) {
	return buildSegment(t, 1,
		Frame{KindPut, 1, []byte("alpha"), []byte{0, 1, 2}, nil},
		Frame{KindDelete, 2, []byte("beta"), nil, nil},
		Frame{KindPut, 3, []byte("gamma"), []byte{}, nil},
	)
}

func scanBytes(t *testing.T, b []byte, walSegmentID int64) (ScanResult, []Frame) {
	t.Helper()
	var got []Frame
	res, err := scan(bytes.NewReader(b), int64(len(b)), walSegmentID, layoutV1, func(f Frame) error {
		got = append(got, f)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return res, got
}

func TestScanValid(t *testing.T) {
	seg, _ := threeFrames(t)
	res, frames := scanBytes(t, seg, 1)
	if res.Status != StatusValid || res.Records != 3 || len(frames) != 3 ||
		res.FirstSequence != 1 || res.LastSequence != 3 || res.ValidEnd != int64(len(seg)) {
		t.Fatalf("unexpected result: %+v", res)
	}
	if frames[1].Kind != KindDelete || frames[2].Kind != KindPut || len(frames[2].Value) != 0 {
		t.Fatalf("tombstone and empty value must stay distinct: %+v", frames)
	}
}

func TestScanEmptySegmentIsValid(t *testing.T) {
	res, _ := scanBytes(t, EncodeHeader(4), 4)
	if res.Status != StatusValid || res.Records != 0 || res.LastSequence != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}
}

// TestScanEveryCut truncates the segment at every possible length. Cuts
// on a frame boundary are VALID; every other cut after the header is a
// TORN_TAIL at the start of the cut frame. A cut never reads as CORRUPT.
// This covers the three cut points of CP1-WAL-002.
func TestScanEveryCut(t *testing.T) {
	seg, starts := threeFrames(t)
	boundaries := map[int64]int{HeaderSize: 0}
	for i, s := range starts[1:] {
		boundaries[s] = i + 1
	}
	boundaries[int64(len(seg))] = len(starts)

	for cut := int64(HeaderSize); cut <= int64(len(seg)); cut++ {
		res, frames := scanBytes(t, seg[:cut], 1)
		if n, ok := boundaries[cut]; ok {
			if res.Status != StatusValid || len(frames) != n {
				t.Fatalf("cut %d: want VALID with %d frames, got %+v", cut, n, res)
			}
			continue
		}
		var frameStart int64
		for _, s := range starts {
			if s < cut {
				frameStart = s
			}
		}
		if res.Status != StatusTornTail || res.ValidEnd != frameStart {
			t.Fatalf("cut %d: want TORN_TAIL at %d, got %+v", cut, frameStart, res)
		}
	}
}

// TestScanBadCRCOnLastFrameIsCorrupt is the classic mistake: a complete
// last frame with a bad checksum must not be treated as a torn tail.
func TestScanBadCRCOnLastFrameIsCorrupt(t *testing.T) {
	seg, starts := threeFrames(t)
	seg[len(seg)-1] ^= 0xff
	res, frames := scanBytes(t, seg, 1)
	if res.Status != StatusCorrupt || res.ValidEnd != starts[2] ||
		res.Category != CategoryChecksum || res.Reason != "record checksum mismatch" {
		t.Fatalf("unexpected result: %+v", res)
	}
	if len(frames) != 2 {
		t.Fatalf("frames before the bad one are reported, nothing after: got %d", len(frames))
	}
}

func TestScanBadComplementOnLastFrameIsCorrupt(t *testing.T) {
	seg, starts := threeFrames(t)
	seg[starts[2]+5] ^= 0x01
	res, _ := scanBytes(t, seg, 1)
	if res.Status != StatusCorrupt || res.ValidEnd != starts[2] || res.Category != CategoryWALLengthGuard {
		t.Fatalf("unexpected result: %+v", res)
	}
}

// TestScanLengthOutOfBoundsIsCorrupt ends the file right after a length
// prefix whose complement is valid but whose length no frame can have.
// The bounds are checked before the length is compared to EOF, so this
// is CORRUPT, never a TORN_TAIL that would truncate present bytes
// (spec §16.3.1).
func TestScanLengthOutOfBoundsIsCorrupt(t *testing.T) {
	for _, total := range []uint32{0, MinFrameLen - 1, MaxFrameLen + 1, 0xFFFFFFFF} {
		seg := EncodeHeader(1)
		seg = binary.BigEndian.AppendUint32(seg, total)
		seg = binary.BigEndian.AppendUint32(seg, ^total)
		res, frames := scanBytes(t, seg, 1)
		if res.Status != StatusCorrupt || res.ValidEnd != HeaderSize || res.Category != CategoryWALLengthGuard ||
			res.Reason != "frame length out of bounds" || len(frames) != 0 {
			t.Fatalf("total %d: unexpected result %+v", total, res)
		}
	}
}

func TestScanCorruptMiddleFrameStopsScan(t *testing.T) {
	seg, starts := threeFrames(t)
	seg[starts[1]+bodyOffset+5] ^= 0x01 // a sequence byte of frame 2
	res, frames := scanBytes(t, seg, 1)
	if res.Status != StatusCorrupt || res.ValidEnd != starts[1] || len(frames) != 1 {
		t.Fatalf("unexpected result: %+v, %d frames", res, len(frames))
	}
}

func TestScanSequenceMustIncrease(t *testing.T) {
	seg, starts := buildSegment(t, 1,
		Frame{KindPut, 5, []byte("a"), nil, nil},
		Frame{KindPut, 5, []byte("b"), nil, nil},
	)
	res, _ := scanBytes(t, seg, 1)
	if res.Status != StatusCorrupt || res.ValidEnd != starts[1] || res.Category != CategoryWALSequenceOrder ||
		res.Reason != "mutation sequence not strictly increasing" {
		t.Fatalf("unexpected result: %+v", res)
	}
}

// TestScanHeaderCorruption covers CP1-WAL-003 case (d) through the
// scanner: any changed header byte, a short header, and an ID that
// disagrees with the name all give CORRUPT at offset 0 with no frames.
// A changed byte is CHECKSUM (the header CRC is checked first); a short
// header and a wrong ID behind a valid CRC are WAL_FRAME (FORMAT.md).
func TestScanHeaderCorruption(t *testing.T) {
	seg, _ := threeFrames(t)
	for i := 0; i < HeaderSize; i++ {
		b := bytes.Clone(seg)
		b[i] ^= 0x01
		res, frames := scanBytes(t, b, 1)
		if res.Status != StatusCorrupt || res.ValidEnd != 0 || len(frames) != 0 ||
			res.Category != CategoryChecksum {
			t.Fatalf("header byte %d: unexpected result %+v", i, res)
		}
	}
	for cut := 0; cut < HeaderSize; cut++ {
		if res, _ := scanBytes(t, seg[:cut], 1); res.Status != StatusCorrupt || res.Category != CategoryWALFrame {
			t.Fatalf("header cut %d: want CORRUPT WAL_FRAME, got %+v", cut, res)
		}
	}
	if res, _ := scanBytes(t, seg, 2); res.Category != CategoryWALFrame ||
		res.Reason != "segment id does not match file name" {
		t.Fatalf("id mismatch: got %+v", res)
	}
}

// TestScanCategoryPerFrameRegion is CP1-WAL-003 (a)-(c) at unit level:
// one changed byte in a complete frame that has another complete frame
// after it, file length unchanged. The scan must stop at that frame with
// the category of the first failing check (FORMAT.md): the length and
// its complement are WAL_LENGTH_GUARD, the CRC is CHECKSUM, and a byte
// under the CRC is WAL_FRAME or CHECKSUM, never a torn tail.
func TestScanCategoryPerFrameRegion(t *testing.T) {
	seg, starts := threeFrames(t)
	start, end := starts[1], starts[2] // frame 2: DELETE "beta"
	for off := start; off < end; off++ {
		b := bytes.Clone(seg)
		b[off] ^= 0x01
		res, frames := scanBytes(t, b, 1)
		if res.Status != StatusCorrupt || res.ValidEnd != start || len(frames) != 1 {
			t.Fatalf("byte %d: want CORRUPT at %d after 1 frame, got %+v, %d frames", off, start, res, len(frames))
		}
		var ok bool
		switch rel := off - start; {
		case rel < lengthPrefixSize:
			ok = res.Category == CategoryWALLengthGuard
		case off >= end-4:
			ok = res.Category == CategoryChecksum
		default:
			ok = res.Category == CategoryWALFrame || res.Category == CategoryChecksum
		}
		if !ok {
			t.Fatalf("byte %d (frame offset %d): category %q", off, off-start, res.Category)
		}
	}
}

func TestScanCorruptionError(t *testing.T) {
	seg, starts := threeFrames(t)
	seg[len(seg)-1] ^= 0xff
	res, _ := scanBytes(t, seg, 1)
	ce := res.Corruption()
	if ce == nil || ce.WalSegmentID != 1 || ce.Offset != starts[2] ||
		ce.Category() != CategoryChecksum || ce.Reason != "record checksum mismatch" {
		t.Fatalf("Corruption() = %+v", ce)
	}
	valid, _ := scanBytes(t, EncodeHeader(1), 1)
	if valid.Corruption() != nil {
		t.Fatal("VALID segment reported corruption")
	}
}

func TestScanCallbackErrorStopsScan(t *testing.T) {
	seg, _ := threeFrames(t)
	stop := errors.New("stop")
	calls := 0
	_, err := scan(bytes.NewReader(seg), int64(len(seg)), 1, layoutV1, func(Frame) error {
		calls++
		return stop
	})
	if !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestScanSegmentFileDoesNotModify(t *testing.T) {
	seg, _ := threeFrames(t)
	torn := seg[:len(seg)-3]
	path := filepath.Join(t.TempDir(), SegmentFileName(1))
	if err := os.WriteFile(path, torn, 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := ScanSegment(path, nil)
	if err != nil || res.Status != StatusTornTail {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	after, _ := os.ReadFile(path)
	if !bytes.Equal(after, torn) {
		t.Fatal("scan modified the file")
	}
}

func TestScanSegmentRejectsBadName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal-1.log")
	if err := os.WriteFile(path, EncodeHeader(1), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ScanSegment(path, nil); !errors.Is(err, errNotSegmentName) {
		t.Fatalf("err = %v", err)
	}
}
