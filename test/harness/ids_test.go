package harness

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRequestIDsFormatAndLimits(t *testing.T) {
	g, err := NewRequestIDs("CP1-WAL-005", 12345)
	if err != nil {
		t.Fatal(err)
	}
	for want := range 3 {
		id, index, err := g.nextID()
		if err != nil || index != want || id != "CP1-WAL-005.12345."+string(rune('0'+want)) {
			t.Fatalf("id %q index %d err %v", id, index, err)
		}
	}
	// The largest seed still leaves room for 10 index digits.
	g, err = NewRequestIDs("CP1-WAL-005", ^uint64(0))
	if err != nil {
		t.Fatal(err)
	}
	if id, _, _ := g.nextID(); !ValidRequestID(id) {
		t.Fatalf("invalid id %q", id)
	}
	if _, err := NewRequestIDs(strings.Repeat("A", 40), ^uint64(0)); err == nil {
		t.Fatal("case id that cannot fit accepted")
	}
	if _, err := NewRequestIDs("CP1 bad", 1); err == nil {
		t.Fatal("case id with a space accepted")
	}
	for _, bad := range []string{"", strings.Repeat("a", 65), "a/b", "a b", "ä"} {
		if ValidRequestID(bad) {
			t.Errorf("ValidRequestID(%q)", bad)
		}
	}
	if !ValidRequestID("CP1-API-005-scan") || !ValidRequestID("a.b_c:d-e") {
		t.Fatal("valid ids rejected")
	}
}

func TestRequestIDsAutomaticIDsStayOutOfMaps(t *testing.T) {
	g, err := NewRequestIDs("CP1-MDL-001", 7)
	if err != nil {
		t.Fatal(err)
	}
	for range 1000 {
		if _, _, err := g.nextID(); err != nil {
			t.Fatal(err)
		}
	}
	if len(g.reserved) != 0 || len(g.used) != 0 {
		t.Fatalf("automatic ids stored: reserved %d used %d", len(g.reserved), len(g.used))
	}
	// An automatic ID can never be claimed again, as a fixed or reserved one.
	if _, err := g.claim("CP1-MDL-001.7.5"); err == nil {
		t.Fatal("automatic id claimed again")
	}
	// A fixed ID that looks like a future automatic one is caught when the
	// counter reaches it.
	if _, err := g.claim("CP1-MDL-001.7.1001"); err != nil {
		t.Fatal(err)
	}
	if _, index, err := g.nextID(); err != nil || index != 1000 {
		t.Fatalf("index %d err %v", index, err)
	}
	if _, _, err := g.nextID(); err == nil {
		t.Fatal("automatic id equal to a fixed one accepted")
	}
	// Non-canonical spellings are distinct IDs, not automatic ones.
	for _, id := range []string{"CP1-MDL-001.7.05", "CP1-MDL-001.7.", "CP1-MDL-001.7.+5"} {
		if _, err := g.claim(id); err != nil {
			t.Fatalf("claim %q: %v", id, err)
		}
	}
	// A reserved ID is claimed once with its index and is then dropped
	// from the reservations.
	id, index := g.Reserve()
	if got, err := g.claim(id); err != nil || got != index {
		t.Fatalf("reserved claim index %d err %v", got, err)
	}
	if _, ok := g.reserved[id]; ok {
		t.Fatal("claimed reservation kept")
	}
	if _, err := g.claim(id); err == nil {
		t.Fatal("reserved id claimed twice")
	}
}

func TestSameSeedSameKeysAndValues(t *testing.T) {
	a, b := NewGen(42), NewGen(42)
	for range 50 {
		ka, kb := a.Key(1, 128), b.Key(1, 128)
		if ka != kb {
			t.Fatalf("keys differ: %q %q", ka, kb)
		}
		for i := 0; i < len(ka); i++ {
			if !strings.ContainsRune(keyAlphabet, rune(ka[i])) {
				t.Fatalf("key %q has %q", ka, ka[i])
			}
		}
		n := a.Rand().IntN(300)
		if m := b.Rand().IntN(300); m != n {
			t.Fatal("schedule draws differ")
		}
		va, vb := a.Value(n), b.Value(n)
		if !bytes.Equal(va, vb) || len(va) != n {
			t.Fatal("values differ")
		}
		if n > 0 && !hasNonText(va) {
			t.Fatalf("value without a non-text byte: % x", va)
		}
	}
	if NewGen(42).Key(8, 8) == NewGen(43).Key(8, 8) {
		t.Fatal("different seeds gave the same key")
	}
	if v := NewGen(1).Value(0); len(v) != 0 {
		t.Fatal("Value(0) not empty")
	}
}

// TestValueDrawsEightBytesPerUint64 pins the byte layout of Gen.Value: the
// value is filled from one Uint64 per 8 bytes (little-endian, last chunk
// truncated), then exactly one byte is replaced by a non-text byte. Drawing
// one Uint32 per byte would discard most of the stream and change every
// generated value for a seed.
func TestValueDrawsEightBytesPerUint64(t *testing.T) {
	for _, n := range []int{1, 7, 8, 9, 64, 1000} {
		v := NewGen(12345).Value(n)
		r := NewRand(12345)
		want := make([]byte, 0, n+8)
		for len(want) < n {
			want = binary.LittleEndian.AppendUint64(want, r.Uint64())
		}
		want = want[:n]
		diff := 0
		for i := range v {
			if v[i] != want[i] {
				diff++
			}
		}
		if len(v) != n || diff > 1 {
			t.Fatalf("Value(%d): %d bytes differ from the Uint64 stream", n, diff)
		}
	}
}

func hasNonText(v []byte) bool {
	for _, c := range v {
		if c < 0x20 || c >= 0x7f {
			return true
		}
	}
	return false
}

func TestSeedRoundTrip(t *testing.T) {
	s, err := ParseSeed("18446744073709551615")
	if err != nil || FormatSeed(s) != "18446744073709551615" {
		t.Fatalf("%d %v", s, err)
	}
	if _, err := ParseSeed("-1"); err == nil {
		t.Fatal("negative seed accepted")
	}
}

func TestTraceWriteFile(t *testing.T) {
	tr := NewTrace("CP1-WAL-005", 12345, "run-1")
	tr.Note("main", "before crash")
	edit := FileEdit{File: "lsm/wal/x", Edit: EditPatchByte, Offset: 0}
	tr.add(Event{Kind: EventFileEdit, File: &edit})
	path := filepath.Join(t.TempDir(), "a", "trace.json")
	if err := tr.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc TraceFile
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Seed != "12345" || len(doc.Events) != 2 || doc.Events[1].N != 1 || doc.Events[0].Note != "before crash" {
		t.Fatalf("doc = %+v", doc)
	}
	// Offset 0 is a real offset and must be written.
	if !bytes.Contains(data, []byte(`"offset": 0`)) {
		t.Fatalf("offset 0 dropped: %s", data)
	}
}

func TestBootstrapValue(t *testing.T) {
	v, err := BootstrapValue([]FailpointRule{{Token: "t1", Name: "recovery.after-manifest-load", Action: ActionCrash,
		Filters: &FailpointFilters{PartitionID: Int64(0)}}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(v)
	if err != nil || !bytes.HasPrefix(raw, []byte(`[{"token":"t1"`)) {
		t.Fatalf("bootstrap value %q: %s %v", v, raw, err)
	}
	if _, err := BootstrapValue([]FailpointRule{{Name: "x", Action: ActionCrash}}); err == nil {
		t.Fatal("rule without token accepted")
	}
	body, _ := json.Marshal(FailpointRule{Name: "n", Action: ActionPause, Filters: &FailpointFilters{PartitionID: Int64(0)}})
	if !bytes.Contains(body, []byte(`"partitionId":0`)) || bytes.Contains(body, []byte(`"token"`)) {
		t.Fatalf("rule body %s", body)
	}
}
