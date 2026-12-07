package replog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// rec gradi ispravan zapis tipa t za operaciju p13-e1-s<seq> nad ključem
// k<seq>; APPLIED dobija lokalni redni broj 100+seq.
func rec(t *testing.T, typ Type, seq uint64) Record {
	t.Helper()
	id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: seq}
	key, val := []byte(fmt.Sprintf("k%d", seq)), []byte{byte(seq), 0x00, 0xff}
	d, err := protocol.MutationDigest(id, record.KindPut, key, val)
	if err != nil {
		t.Fatal(err)
	}
	r := Record{Type: typ, OperationID: id, Digest: d}
	switch typ {
	case TypePrepare:
		r.Kind, r.Key, r.Value, r.RequestID = record.KindPut, key, val, fmt.Sprintf("req-%d", seq)
	case TypeApplied:
		r.LocalEngineSequence = int64(100 + seq)
	}
	return r
}

func enc(t *testing.T, r Record) []byte {
	t.Helper()
	b, err := EncodeRecord(r)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// writeLog upisuje zaglavlje iz FORMAT.md primera i date okvire.
func writeLog(t *testing.T, frames ...[]byte) string {
	t.Helper()
	b := mustHex(t, headerHex)
	for _, f := range frames {
		b = append(b, f...)
	}
	path := filepath.Join(t.TempDir(), FileName)
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func scanOK(t *testing.T, path string) ScanResult {
	t.Helper()
	res, err := Scan(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// Dve primenjene operacije i treća samo pripremljena: indeksi, tabela
// operacija i klasa UNRESOLVED_PREPARE (CP2 §13.1, §16.2).
func TestScanRecoversState(t *testing.T) {
	path := writeLog(t,
		enc(t, rec(t, TypePrepare, 1)), enc(t, rec(t, TypeCommit, 1)), enc(t, rec(t, TypeApplied, 1)),
		enc(t, rec(t, TypePrepare, 2)), enc(t, rec(t, TypeCommit, 2)), enc(t, rec(t, TypeApplied, 2)),
		enc(t, rec(t, TypePrepare, 3)))
	var offsets []int64
	res, err := Scan(path, func(off int64, _ Record) error { offsets = append(offsets, off); return nil })
	if err != nil {
		t.Fatal(err)
	}
	s := res.State
	if res.Status != StatusValid || res.Records != 7 || res.ValidEnd != res.FileSize {
		t.Fatalf("status %s records %d end %d size %d", res.Status, res.Records, res.ValidEnd, res.FileSize)
	}
	if s.PreparedIndex != 3 || s.CommitIndex != 2 || s.AppliedIndex != 2 {
		t.Fatalf("indexes P%d C%d A%d", s.PreparedIndex, s.CommitIndex, s.AppliedIndex)
	}
	if res.Header != exampleHeader() || len(offsets) != 7 || offsets[0] != int64(len(mustHex(t, headerHex))) {
		t.Fatalf("header %+v offsets %v", res.Header, offsets)
	}
	if got := s.Unresolved(); len(got) != 1 || got[0].String() != "p13-e1-s3" {
		t.Fatalf("unresolved %v", got)
	}
	if res.Classification() != "UNRESOLVED_PREPARE" {
		t.Fatalf("classification %s", res.Classification())
	}
	op1, _ := s.Lookup(rec(t, TypeCommit, 1).OperationID)
	op3, _ := s.Lookup(rec(t, TypeCommit, 3).OperationID)
	if op1.State != OpApplied || op1.LocalEngineSequence != 101 || op1.Key != nil || op1.Digest != rec(t, TypeCommit, 1).Digest {
		t.Fatalf("op1 %+v", op1)
	}
	if op3.State != OpPrepared || !bytes.Equal(op3.Key, []byte("k3")) || !bytes.Equal(op3.Value, []byte{3, 0, 0xff}) || op3.RequestID != "req-3" {
		t.Fatalf("op3 %+v", op3)
	}
	if _, ok := s.Lookup(protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 4}); ok {
		t.Fatal("lookup past the log succeeded")
	}
}

func TestScanEmptyLogIsValid(t *testing.T) {
	res := scanOK(t, writeLog(t))
	if res.Status != StatusValid || res.Records != 0 || res.Classification() != "VALID" {
		t.Fatalf("%+v", res)
	}
}

// Nepotpun kraj na svakom preseku poslednjeg okvira: TORN_TAIL na početku
// tog okvira; odsecanje daje VALID, ponovljeno ne odseca ništa, a dnevnik se
// zatim nastavlja istim fajlom (CLAUDE.md §10-B11, B13).
func TestTornTailTruncateAndContinue(t *testing.T) {
	good := enc(t, rec(t, TypePrepare, 1))
	next := enc(t, rec(t, TypeCommit, 1))
	for _, cut := range []int{1, 7, 8, 30, len(next) - 1} {
		path := writeLog(t, good, next[:cut])
		res := scanOK(t, path)
		wantEnd := int64(len(mustHex(t, headerHex)) + len(good))
		if res.Status != StatusTornTail || res.ValidEnd != wantEnd || res.Classification() != "UNRESOLVED_PREPARE" {
			t.Fatalf("cut %d: %s end %d, want TORN_TAIL at %d", cut, res.Status, res.ValidEnd, wantEnd)
		}
		if err := TruncateTail(context.Background(), path, res); err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		again := scanOK(t, path)
		if again.Status != StatusValid || again.FileSize != wantEnd {
			t.Fatalf("cut %d: after truncate %s size %d", cut, again.Status, again.FileSize)
		}
		if err := TruncateTail(context.Background(), path, again); !errors.Is(err, ErrNotTornTail) {
			t.Fatalf("cut %d: second truncate %v", cut, err)
		}
		w, err := OpenWriter(path, again)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Append(context.Background(), rec(t, TypeCommit, 1)); err != nil {
			t.Fatal(err)
		}
		w.Close()
		final := scanOK(t, path)
		if final.Status != StatusValid || final.State.CommitIndex != 1 || final.Classification() != "VALID" {
			t.Fatalf("cut %d: after append %s C%d", cut, final.Status, final.State.CommitIndex)
		}
	}
}

// Kompletan poslednji okvir sa lošim CRC-om i loša zaštićena dužina na
// kraju su oštećenje, nikad nepotpun kraj; ništa se ne odseca.
func TestCorruptTailIsNotTorn(t *testing.T) {
	good := enc(t, rec(t, TypePrepare, 1))
	badCRC := enc(t, rec(t, TypeCommit, 1))
	badCRC[len(badCRC)-1] ^= 1
	badGuard := slices.Clone(badCRC[:8])
	badGuard[7] ^= 1
	cases := []struct {
		name string
		last []byte
		want string
	}{
		{"bad crc on last frame", badCRC, CategoryChecksum},
		{"bad length guard at EOF", badGuard, CategoryLengthGuard},
	}
	for _, c := range cases {
		path := writeLog(t, good, c.last)
		before, _ := os.ReadFile(path)
		res := scanOK(t, path)
		wantOff := int64(len(mustHex(t, headerHex)) + len(good))
		if res.Status != StatusCorrupt || res.Category != c.want || res.ValidEnd != wantOff || res.Classification() != "CORRUPT" {
			t.Fatalf("%s: %s %s at %d", c.name, res.Status, res.Category, res.ValidEnd)
		}
		if ce := res.Corruption(); ce == nil || ce.Category() != c.want || ce.Offset != wantOff || ce.PartitionID != 13 {
			t.Fatalf("%s: corruption %v", c.name, ce)
		}
		if err := TruncateTail(context.Background(), path, res); !errors.Is(err, ErrNotTornTail) {
			t.Fatalf("%s: truncate %v", c.name, err)
		}
		if _, err := OpenWriter(path, res); err == nil {
			t.Fatalf("%s: OpenWriter accepted a corrupt log", c.name)
		}
		if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
			t.Fatalf("%s: file changed", c.name)
		}
	}
}

// Ispravno uokviren zapis koji krši protokol je REPLOG_PROTOCOL na svom
// offset-u (CP2 §16.1: praznina, nemoguć prelaz, konflikt, duplikat).
func TestProtocolViolations(t *testing.T) {
	p1, c1, a1 := enc(t, rec(t, TypePrepare, 1)), enc(t, rec(t, TypeCommit, 1)), enc(t, rec(t, TypeApplied, 1))
	p2, c2 := enc(t, rec(t, TypePrepare, 2)), enc(t, rec(t, TypeCommit, 2))

	conflict := rec(t, TypeCommit, 1)
	conflict.Digest[0] ^= 1
	otherEpoch := rec(t, TypePrepare, 1)
	otherEpoch.OperationID.Epoch = 2
	otherEpoch.Digest, _ = protocol.MutationDigest(otherEpoch.OperationID, otherEpoch.Kind, otherEpoch.Key, otherEpoch.Value)
	otherPart := rec(t, TypePrepare, 1)
	otherPart.OperationID.PartitionID = 12
	otherPart.Digest, _ = protocol.MutationDigest(otherPart.OperationID, otherPart.Kind, otherPart.Key, otherPart.Value)
	a2low := rec(t, TypeApplied, 2)
	a2low.LocalEngineSequence = 101

	cases := []struct {
		name   string
		frames [][]byte
	}{
		{"gap: first PREPARE is s2", [][]byte{p2}},
		{"duplicate PREPARE", [][]byte{p1, p1}},
		{"COMMIT without PREPARE", [][]byte{c1}},
		{"COMMIT skips s1", [][]byte{p1, p2, c2}},
		{"APPLIED without COMMIT", [][]byte{p1, a1}},
		{"duplicate COMMIT", [][]byte{p1, c1, c1}},
		{"COMMIT digest conflict", [][]byte{p1, enc(t, conflict)}},
		{"epoch differs from header", [][]byte{enc(t, otherEpoch)}},
		{"partition differs from header", [][]byte{enc(t, otherPart)}},
		{"local sequence not increasing", [][]byte{p1, c1, a1, p2, c2, enc(t, a2low)}},
	}
	for _, c := range cases {
		res := scanOK(t, writeLog(t, c.frames...))
		last := int64(len(mustHex(t, headerHex)))
		for _, f := range c.frames[:len(c.frames)-1] {
			last += int64(len(f))
		}
		if res.Status != StatusCorrupt || res.Category != CategoryProtocol || res.ValidEnd != last {
			t.Fatalf("%s: %s %s at %d, want REPLOG_PROTOCOL at %d (%s)", c.name, res.Status, res.Category, res.ValidEnd, last, res.Reason)
		}
	}
}

func TestShortHeaderIsCorrupt(t *testing.T) {
	full := mustHex(t, headerHex)
	for _, n := range []int{0, 10, HeaderPrefixSize, len(full) - 1} {
		path := filepath.Join(t.TempDir(), FileName)
		if err := os.WriteFile(path, full[:n], 0o644); err != nil {
			t.Fatal(err)
		}
		res := scanOK(t, path)
		if res.Status != StatusCorrupt || res.Category != CategoryHeader {
			t.Fatalf("%d bytes: %s %s", n, res.Status, res.Category)
		}
	}
}

// OpenWriter i TruncateTail odbijaju zastareo rezultat skeniranja.
func TestStaleScanRejected(t *testing.T) {
	good := enc(t, rec(t, TypePrepare, 1))
	path := writeLog(t, good, good[:5])
	torn := scanOK(t, path)
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	f.Write([]byte{1})
	f.Close()
	if err := TruncateTail(context.Background(), path, torn); !errors.Is(err, ErrScanMismatch) {
		t.Fatalf("truncate with stale scan: %v", err)
	}

	path = writeLog(t, good)
	valid := scanOK(t, path)
	f, _ = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	f.Write([]byte{1})
	f.Close()
	if _, err := OpenWriter(path, valid); !errors.Is(err, ErrScanMismatch) {
		t.Fatalf("OpenWriter with stale scan: %v", err)
	}
}
