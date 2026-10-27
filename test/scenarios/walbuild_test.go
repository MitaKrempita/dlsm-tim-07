package scenarios

import (
	"bytes"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCRC32CCheckValue(t *testing.T) {
	if got := crc32c([]byte("123456789")); got != 0xE3069283 {
		t.Fatalf("crc32c = %#x", got)
	}
}

// The examples of FORMAT.md "WAL", byte for byte.
func TestWALHeaderFormatExample(t *testing.T) {
	want := unhex(t, "4c534d57414c3031 0001 0000 0000000000000001 e85678a9")
	if got := walHeader(1); !bytes.Equal(got, want) {
		t.Fatalf("header\n got %x\nwant %x", got, want)
	}
}

func TestWALFrameFormatExample(t *testing.T) {
	want := unhex(t, "00000020 ffffffdf 0001 01 00 0000000000000001 0001 00000001 61 31 625d07cf")
	got, err := walFrame(builtRecord{Sequence: 1, Kind: "PUT", Key: "a", Value: []byte("1")})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("frame\n got %x\nwant %x", got, want)
	}
}

func TestWALFrameBounds(t *testing.T) {
	small, err := walFrame(builtRecord{Sequence: 1, Kind: "PUT", Key: "a", Value: []byte{}})
	if err != nil || len(small) != walMinFrame || walMinFrame != 31 {
		t.Fatalf("smallest frame %d B, %v", len(small), err)
	}
	big, err := walFrame(builtRecord{Sequence: 2, Kind: "PUT", Key: strings.Repeat("k", 128), Value: make([]byte, 262144)})
	if err != nil || len(big) != walMaxFrame || walMaxFrame != 262302 {
		t.Fatalf("largest frame %d B, %v", len(big), err)
	}
	// A DELETE has kind 2 and value length 0, even if a value is passed.
	del, err := walFrame(builtRecord{Sequence: 3, Kind: "DELETE", Key: "a", Value: []byte("x")})
	if err != nil || len(del) != 31 || del[10] != walKindDelete || !bytes.Equal(del[22:26], []byte{0, 0, 0, 0}) {
		t.Fatalf("delete %x, %v", del, err)
	}
	// An empty PUT is kind 1 with value length 0, not a tombstone.
	if small[10] != walKindPut {
		t.Fatalf("empty PUT kind %d", small[10])
	}
	for _, bad := range []builtRecord{
		{Sequence: 0, Kind: "PUT", Key: "a"},
		{Sequence: 1, Kind: "PUT", Key: ""},
		{Sequence: 1, Kind: "PUT", Key: strings.Repeat("k", 129)},
		{Sequence: 1, Kind: "PUT", Key: "a", Value: make([]byte, 262145)},
		{Sequence: 1, Kind: "MERGE", Key: "a"},
	} {
		if _, err := walFrame(bad); err == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
}

func TestBuildVolumeLayout(t *testing.T) {
	dir := t.TempDir()
	segs := []builtSegment{
		{WalSegmentID: 2, Records: []builtRecord{{Sequence: 1, Kind: "PUT", Key: "a", Value: []byte("1")}}},
		{WalSegmentID: 5},
	}
	if err := buildVolume(dir, "standalone", segs); err != nil {
		t.Fatal(err)
	}
	node, err := os.ReadFile(filepath.Join(dir, "node.json"))
	if err != nil {
		t.Fatal(err)
	}
	// FORMAT.md "node.json": 41 bytes, the hex dump of the example.
	wantNode := unhex(t, "7b22666f726d617456657273696f6e22 3a312c226e6f64654964223a22737461 6e64616c6f6e65227d")
	if !bytes.Equal(node, wantNode) || len(node) != 41 {
		t.Fatalf("node.json %q", node)
	}
	d, err := readDirState(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if d.ManifestErr != nil || d.Manifest.FormatVersion != 1 || d.Manifest.Generation != 0 || d.Manifest.NextTableID != 1 || d.Manifest.FlushedThrough != 0 || len(d.Manifest.Tables) != 0 {
		t.Fatalf("manifest %+v %v", d.Manifest, d.ManifestErr)
	}
	frame, _ := walFrame(segs[0].Records[0])
	if got := d.Files[walRel(2)]; got.Size != int64(walSegmentHeaderBytes+len(frame)) {
		t.Fatalf("segment 2: %d B", got.Size)
	}
	if got := d.Files[walRel(5)]; got.Size != walSegmentHeaderBytes {
		t.Fatalf("empty segment 5: %d B", got.Size)
	}
	for _, sub := range []string{"lsm/sst", "lsm/tmp"} {
		if fi, err := os.Stat(filepath.Join(dir, sub)); err != nil || !fi.IsDir() {
			t.Errorf("%s: %v", sub, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "LOCK")); !os.IsNotExist(err) {
		t.Error("builder created LOCK")
	}
	if err := buildVolume(dir, "standalone", segs); err == nil {
		t.Error("second build over the same directory accepted")
	}
}
