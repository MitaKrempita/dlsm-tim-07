package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/wal"
)

// walTestDir is a data directory with lsm/wal and lsm/tmp.
func walTestDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, d := range []string{"wal", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, "lsm", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// segmentBytes is a header for walSegmentID followed by the frames.
func segmentBytes(t *testing.T, walSegmentID int64, frames ...wal.Frame) []byte {
	t.Helper()
	b := wal.EncodeHeader(walSegmentID)
	for _, f := range frames {
		enc, err := wal.EncodeFrame(f)
		if err != nil {
			t.Fatal(err)
		}
		b = append(b, enc...)
	}
	return b
}

func writeSegment(t *testing.T, dir string, walSegmentID int64, b []byte) string {
	t.Helper()
	path := filepath.Join(dir, "lsm", "wal", wal.SegmentFileName(walSegmentID))
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func put(seq int64, key, value string) wal.Frame {
	return wal.Frame{Kind: wal.KindPut, MutationSequence: seq, Key: []byte(key), Value: []byte(value)}
}

func del(seq int64, key string) wal.Frame {
	return wal.Frame{Kind: wal.KindDelete, MutationSequence: seq, Key: []byte(key)}
}

func runInspectWAL(t *testing.T, dir string) (int, walInspection, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := runInspect([]string{"wal", "--data-dir=" + dir}, &out, &errOut, inspectors)
	for _, s := range []string{out.String(), errOut.String()} {
		if strings.Contains(s, dir) {
			t.Fatalf("output names the absolute data dir: %s", s)
		}
	}
	var got walInspection
	if out.Len() > 0 {
		dec := json.NewDecoder(&out)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&got); err != nil {
			t.Fatalf("stdout is not one inspection object: %v", err)
		}
	}
	return code, got, errOut.String()
}

// fileDigests maps every file under dir to its SHA-256, to prove the
// inspector changed nothing.
func fileDigests(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	m := map[string][32]byte{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		m[path] = sha256.Sum256(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestInspectWALValidSegments(t *testing.T) {
	dir := walTestDir(t)
	// IDs 9 and 10: lexical and numeric order agree for 20-digit names,
	// but the output must still follow the ID.
	writeSegment(t, dir, 10, segmentBytes(t, 10, put(4, "alpha", "\x00\xffA"), put(5, "beta", ""), del(6, "alpha")))
	writeSegment(t, dir, 9, segmentBytes(t, 9, put(1, ".", "x"), put(3, "..", "yy")))
	writeSegment(t, dir, 11, segmentBytes(t, 11))
	if err := os.WriteFile(filepath.Join(dir, "lsm", "tmp", wal.TempSegmentFileName(12)), wal.EncodeHeader(12), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "lsm", "wal", "notes.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	before := fileDigests(t, dir)

	code, got, stderr := runInspectWAL(t, dir)
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if got.Format != "LSMWAL01" || got.FormatVersion != 1 || got.RecordVersion != 1 {
		t.Fatalf("format %q v%d r%d", got.Format, got.FormatVersion, got.RecordVersion)
	}
	if len(got.Segments) != 3 || got.Segments[0].WalSegmentID != 9 || got.Segments[1].WalSegmentID != 10 || got.Segments[2].WalSegmentID != 11 {
		t.Fatalf("segments not in ID order: %+v", got.Segments)
	}
	s := got.Segments[1]
	if s.Status != "VALID" || s.File != "wal/"+wal.SegmentFileName(10) || s.HeaderChecksum != "OK" || s.FrameChecksums != "OK" ||
		s.FormatVersion == nil || *s.FormatVersion != 1 || s.RecordCount != 3 || *s.MinSequence != 4 || *s.MaxSequence != 6 ||
		s.ValidEnd != s.FileSize || s.TornTail != nil || s.Corruption != nil {
		t.Fatalf("segment 10: %+v", s)
	}
	want := []walRecordInspect{
		{Offset: 24, MutationSequence: 4, Kind: "PUT", Key: "alpha", ValueLength: 3},
		{Offset: 24 + 38, MutationSequence: 5, Kind: "PUT", Key: "beta", ValueLength: 0},
		{Offset: 24 + 38 + 34, MutationSequence: 6, Kind: "DELETE", Tombstone: true, Key: "alpha", ValueLength: 0},
	}
	if len(s.Records) != len(want) {
		t.Fatalf("records %+v", s.Records)
	}
	for i := range want {
		if s.Records[i] != want[i] {
			t.Fatalf("record %d = %+v, want %+v", i, s.Records[i], want[i])
		}
	}
	empty := got.Segments[2]
	if empty.Status != "VALID" || empty.RecordCount != 0 || empty.MinSequence != nil || empty.MaxSequence != nil || empty.Records == nil {
		t.Fatalf("empty segment: %+v", empty)
	}
	if len(got.TemporaryFiles) != 1 || got.TemporaryFiles[0] != "tmp/"+wal.TempSegmentFileName(12) {
		t.Fatalf("temporary files %v", got.TemporaryFiles)
	}
	if len(got.UnrecognizedFiles) != 1 || got.UnrecognizedFiles[0] != "wal/notes.txt" {
		t.Fatalf("unrecognized files %v", got.UnrecognizedFiles)
	}

	var first, second bytes.Buffer
	runInspect([]string{"wal", "--data-dir=" + dir}, &first, &bytes.Buffer{}, inspectors)
	runInspect([]string{"wal", "--data-dir=" + dir}, &second, &bytes.Buffer{}, inspectors)
	if !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Fatal("output is not deterministic")
	}
	assertUnchanged(t, dir, before)
}

func assertUnchanged(t *testing.T, dir string, before map[string][32]byte) {
	t.Helper()
	after := fileDigests(t, dir)
	if len(after) != len(before) {
		t.Fatalf("file set changed: %d -> %d files", len(before), len(after))
	}
	for p, d := range before {
		if after[p] != d {
			t.Fatalf("%s changed", p)
		}
	}
}

func TestInspectWALTornTail(t *testing.T) {
	full := segmentBytes(t, 1, put(1, "a", "1"), put(2, "b", "22"))
	firstEnd := int64(24 + 32)
	for name, size := range map[string]int{
		"inside length prefix": int(firstEnd) + 5,
		"frame past EOF":       len(full) - 1,
	} {
		t.Run(name, func(t *testing.T) {
			dir := walTestDir(t)
			writeSegment(t, dir, 1, full[:size])
			before := fileDigests(t, dir)
			code, got, stderr := runInspectWAL(t, dir)
			if code != exitOK {
				t.Fatalf("exit %d: %s", code, stderr)
			}
			s := got.Segments[0]
			if s.Status != "TORN_TAIL" || s.TornTail == nil || s.TornTail.FrameOffset != firstEnd || s.TornTail.EOF != int64(size) ||
				s.ValidEnd != firstEnd || s.RecordCount != 1 || s.Corruption != nil {
				t.Fatalf("segment: %+v tail %+v", s, s.TornTail)
			}
			assertUnchanged(t, dir, before)
		})
	}
}

// withHeaderCRC rewrites bytes 20..23 so a changed header field still has
// a valid CRC, which isolates the field check.
func withHeaderCRC(b []byte) []byte {
	binary.BigEndian.PutUint32(b[20:24], crc32.Checksum(b[:20], crc32.MakeTable(crc32.Castagnoli)))
	return b
}

func TestInspectWALCorrupt(t *testing.T) {
	frames := []wal.Frame{put(1, "a", "1"), put(2, "b", "22")}
	second := int64(24 + 32)
	cases := []struct {
		name     string
		mutate   func(b []byte) []byte
		offset   int64
		category string
		header   string
		frames   string
		version  bool
	}{
		{"short header", func(b []byte) []byte { return b[:20] }, 0, wal.CategoryWALFrame, "NOT_CHECKED", "NOT_CHECKED", false},
		{"header CRC", func(b []byte) []byte { b[15] ^= 1; return b }, 0, wal.CategoryChecksum, "MISMATCH", "NOT_CHECKED", false},
		{"header version 2", func(b []byte) []byte { b[9] = 2; return withHeaderCRC(b) }, 0, wal.CategoryWALFrame, "OK", "NOT_CHECKED", false},
		{"header ID differs from name", func(b []byte) []byte { b[19] = 7; return withHeaderCRC(b) }, 0, wal.CategoryWALFrame, "OK", "NOT_CHECKED", false},
		{"length complement", func(b []byte) []byte { b[second+4] ^= 1; return b }, second, wal.CategoryWALLengthGuard, "OK", "OK", true},
		{"unknown kind", func(b []byte) []byte { b[second+10] = 3; return b }, second, wal.CategoryWALFrame, "OK", "OK", true},
		{"frame CRC of last frame", func(b []byte) []byte { b[len(b)-1] ^= 1; return b }, second, wal.CategoryChecksum, "OK", "MISMATCH", true},
		{"value byte", func(b []byte) []byte { b[second+27] ^= 1; return b }, second, wal.CategoryChecksum, "OK", "MISMATCH", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := walTestDir(t)
			writeSegment(t, dir, 1, tc.mutate(segmentBytes(t, 1, frames...)))
			before := fileDigests(t, dir)
			code, got, stderr := runInspectWAL(t, dir)
			if code != exitFail {
				t.Fatalf("exit %d, want 1: %s", code, stderr)
			}
			s := got.Segments[0]
			if s.Status != "CORRUPT" || s.Corruption == nil || s.Corruption.Offset != tc.offset || s.Corruption.Category != tc.category ||
				s.Corruption.Reason == "" || s.HeaderChecksum != tc.header || s.FrameChecksums != tc.frames ||
				(s.FormatVersion != nil) != tc.version || s.TornTail != nil {
				t.Fatalf("segment: %+v corruption %+v", s, s.Corruption)
			}
			assertUnchanged(t, dir, before)
		})
	}
}

func TestInspectWALSequenceOrderAcrossSegments(t *testing.T) {
	dir := walTestDir(t)
	writeSegment(t, dir, 1, segmentBytes(t, 1, put(1, "a", "1"), put(5, "b", "2")))
	writeSegment(t, dir, 2, segmentBytes(t, 2))
	// Not above 5, the highest of all earlier segments, even though the
	// empty segment 2 sits in between.
	writeSegment(t, dir, 3, segmentBytes(t, 3, put(5, "c", "3")))
	code, got, stderr := runInspectWAL(t, dir)
	if code != exitFail {
		t.Fatalf("exit %d, want 1: %s", code, stderr)
	}
	if got.Segments[0].Status != "VALID" || got.Segments[1].Status != "VALID" {
		t.Fatalf("earlier segments: %+v", got.Segments[:2])
	}
	s := got.Segments[2]
	if s.Status != "CORRUPT" || s.Corruption == nil || s.Corruption.Offset != 24 || s.Corruption.Category != wal.CategoryWALSequenceOrder || s.ValidEnd != 24 {
		t.Fatalf("segment 3: %+v corruption %+v", s, s.Corruption)
	}
}

func TestInspectWALMissingAndEmpty(t *testing.T) {
	dir := t.TempDir()
	code, _, stderr := runInspectWAL(t, dir)
	if code != exitFail || !strings.Contains(stderr, `"code":"NOT_FOUND"`) {
		t.Fatalf("missing wal/: exit %d: %s", code, stderr)
	}

	// No segment yet is a partial first initialization (§14.2), not a
	// missing object.
	dir = walTestDir(t)
	code, got, stderr := runInspectWAL(t, dir)
	if code != exitOK || got.Segments == nil || len(got.Segments) != 0 || got.TemporaryFiles == nil || got.UnrecognizedFiles == nil {
		t.Fatalf("empty wal/: exit %d %+v: %s", code, got, stderr)
	}
}
