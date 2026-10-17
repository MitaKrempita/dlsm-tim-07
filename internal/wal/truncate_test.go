package wal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// writeSegment stores seg as a segment file for walSegmentID in a fresh
// directory and returns its path.
func writeSegment(t *testing.T, walSegmentID int64, seg []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), SegmentFileName(walSegmentID))
	if err := os.WriteFile(path, seg, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func scanFile(t *testing.T, path string) ScanResult {
	t.Helper()
	res, err := ScanSegment(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func fileBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestTruncateTail uses the three cut points of CP1-WAL-002: inside the
// protected length header, right after it, and one byte before the end
// of the frame. Each must be cut back to exactly the start of the torn
// frame, keep the earlier frames, and leave nothing for a second
// recovery to remove.
func TestTruncateTail(t *testing.T) {
	seg, starts := threeFrames(t)
	last := starts[2]
	cuts := map[string]int64{
		"inside protected length": last + 3,
		"right after length":      last + lengthPrefixSize,
		"one byte before end":     int64(len(seg)) - 1,
	}
	for name, cut := range cuts {
		t.Run(name, func(t *testing.T) {
			path := writeSegment(t, 1, seg[:cut])
			res := scanFile(t, path)
			if res.Status != StatusTornTail || res.ValidEnd != last {
				t.Fatalf("scan before truncate: %+v", res)
			}

			if err := TruncateTail(context.Background(), path, res); err != nil {
				t.Fatal(err)
			}
			if got := fileBytes(t, path); !bytes.Equal(got, seg[:last]) {
				t.Fatalf("after truncate: %d bytes, want the first %d bytes of the segment", len(got), last)
			}

			again := scanFile(t, path)
			if again.Status != StatusValid || again.Records != 2 || again.ValidEnd != last {
				t.Fatalf("scan after truncate: %+v", again)
			}
			// A second recovery sees VALID and must not truncate.
			if err := TruncateTail(context.Background(), path, again); !errors.Is(err, ErrNotTornTail) {
				t.Fatalf("second truncate: err = %v", err)
			}
			if got := fileBytes(t, path); int64(len(got)) != last {
				t.Fatalf("second truncate changed the file to %d bytes", len(got))
			}
		})
	}
}

// TestTruncateTailFirstFrame covers a torn tail right after the header:
// the segment is cut back to an empty, valid segment.
func TestTruncateTailFirstFrame(t *testing.T) {
	seg, _ := threeFrames(t)
	path := writeSegment(t, 1, seg[:HeaderSize+5])
	if err := TruncateTail(context.Background(), path, scanFile(t, path)); err != nil {
		t.Fatal(err)
	}
	if res := scanFile(t, path); res.Status != StatusValid || res.Records != 0 || res.FileSize != HeaderSize {
		t.Fatalf("after truncate: %+v", res)
	}
}

func TestTruncateTailRefusesCorrupt(t *testing.T) {
	seg, _ := threeFrames(t)
	seg[len(seg)-1] ^= 0xff // bad CRC on the last, complete frame
	path := writeSegment(t, 1, seg)
	res := scanFile(t, path)
	if res.Status != StatusCorrupt {
		t.Fatalf("scan: %+v", res)
	}
	if err := TruncateTail(context.Background(), path, res); !errors.Is(err, ErrNotTornTail) {
		t.Fatalf("err = %v, want ErrNotTornTail", err)
	}
	if got := fileBytes(t, path); !bytes.Equal(got, seg) {
		t.Fatal("corrupt segment was modified")
	}
}

func TestTruncateTailRefusesChangedFile(t *testing.T) {
	seg, _ := threeFrames(t)
	torn := seg[:len(seg)-1]
	path := writeSegment(t, 1, torn)
	res := scanFile(t, path)

	grown := append(bytes.Clone(torn), 0x00)
	if err := os.WriteFile(path, grown, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := TruncateTail(context.Background(), path, res); !errors.Is(err, ErrScanMismatch) {
		t.Fatalf("err = %v, want ErrScanMismatch", err)
	}
	if got := fileBytes(t, path); !bytes.Equal(got, grown) {
		t.Fatal("changed file was modified")
	}
}

func TestTruncateTailRefusesOtherSegment(t *testing.T) {
	seg, _ := threeFrames(t)
	torn := seg[:len(seg)-1]
	res := scanFile(t, writeSegment(t, 1, torn))

	other := writeSegment(t, 2, torn) // same bytes, different segment
	if err := TruncateTail(context.Background(), other, res); !errors.Is(err, ErrScanMismatch) {
		t.Fatalf("err = %v, want ErrScanMismatch", err)
	}
	if got := fileBytes(t, other); !bytes.Equal(got, torn) {
		t.Fatal("other segment was modified")
	}
}
