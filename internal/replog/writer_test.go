package replog

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"dlsm/internal/fsio"
)

var errInjected = errors.New("injected")

// hookOn postavlja fsio hook i zamenu za hit koji beleže svako dostizanje i
// vraćaju grešku na imenovanom failpoint-u ("" = nigde).
func hookOn(t *testing.T, failAt string) *[]string {
	t.Helper()
	var seen []string
	h := func(_ context.Context, fp string) error {
		seen = append(seen, fp)
		if fp == failAt {
			return errInjected
		}
		return nil
	}
	fsio.SetHook(h)
	old := hit
	hit = h
	t.Cleanup(func() { fsio.SetHook(nil); hit = old })
	return &seen
}

func fileBytes(t *testing.T, dir string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, FileName))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newLog(t *testing.T) (string, *Writer) {
	t.Helper()
	dir := t.TempDir()
	w, err := Create(context.Background(), dir, exampleHeader())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return dir, w
}

// Na disku su tačno bajtovi iz FORMAT.md, redom kojim su dopisani, a
// privremenog fajla više nema.
func TestCreateAndAppendBytes(t *testing.T) {
	dir, w := newLog(t)
	recs := exampleRecords(t)
	want := mustHex(t, headerHex)
	for _, h := range []string{prepareHex, commitHex, appliedHex} {
		if err := w.Append(context.Background(), recs[h]); err != nil {
			t.Fatal(err)
		}
		want = append(want, mustHex(t, h)...)
	}
	if got := fileBytes(t, dir); !bytes.Equal(got, want) {
		t.Fatalf("file\n got %x\nwant %x", got, want)
	}
	if w.SizeBytes() != int64(len(want)) {
		t.Fatalf("SizeBytes %d, want %d", w.SizeBytes(), len(want))
	}
	if _, err := os.Stat(filepath.Join(dir, TempFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temp file left: %v", err)
	}
}

// Postojeći dnevnik ili zaostali privremeni fajl se nikad ne prepisuju.
func TestCreateNeverOverwrites(t *testing.T) {
	dir, w := newLog(t)
	if err := w.Append(context.Background(), exampleRecords(t)[prepareHex]); err != nil {
		t.Fatal(err)
	}
	before := fileBytes(t, dir)
	if _, err := Create(context.Background(), dir, exampleHeader()); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second Create: %v, want ErrExist", err)
	}
	if !bytes.Equal(fileBytes(t, dir), before) {
		t.Fatal("existing log changed")
	}

	dir2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir2, TempFileName), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(context.Background(), dir2, exampleHeader()); !errors.Is(err, os.ErrExist) {
		t.Fatalf("Create over temp: %v, want ErrExist", err)
	}
}

// Jedno dopisivanje prolazi tri hook-a ovim redom (CP2 §29.1).
func TestAppendHookOrder(t *testing.T) {
	_, w := newLog(t)
	seen := hookOn(t, "")
	if err := w.Append(context.Background(), exampleRecords(t)[commitHex]); err != nil {
		t.Fatal(err)
	}
	want := []string{FPBeforeRecordAppend, FPAfterAppendBeforeSync, FPAfterSyncBeforePublish}
	if !slices.Equal(*seen, want) {
		t.Fatalf("hooks %v, want %v", *seen, want)
	}
}

// Greška na bilo kom hook-u: Append je ne prijavljuje kao uspeh, pisac
// ostaje pokvaren i sledeće dopisivanje ne piše nijedan bajt (CP2 §29.2).
func TestAppendFailureBreaksWriter(t *testing.T) {
	hdr := len(mustHex(t, headerHex))
	commit := len(mustHex(t, commitHex))
	cases := []struct {
		failAt   string
		wantSize int // bajtova na disku posle neuspeha
	}{
		{FPBeforeRecordAppend, hdr},
		{FPAfterAppendBeforeSync, hdr + commit},
		{FPAfterSyncBeforePublish, hdr + commit},
	}
	for _, c := range cases {
		dir, w := newLog(t)
		hookOn(t, c.failAt)
		rec := exampleRecords(t)[commitHex]
		if err := w.Append(context.Background(), rec); !errors.Is(err, errInjected) {
			t.Fatalf("%s: Append err %v", c.failAt, err)
		}
		if got := len(fileBytes(t, dir)); got != c.wantSize || w.SizeBytes() != int64(c.wantSize) {
			t.Fatalf("%s: size %d / SizeBytes %d, want %d", c.failAt, got, w.SizeBytes(), c.wantSize)
		}
		if err := w.Append(context.Background(), rec); !errors.Is(err, ErrWriterBroken) {
			t.Fatalf("%s: second Append err %v, want ErrWriterBroken", c.failAt, err)
		}
		if got := len(fileBytes(t, dir)); got != c.wantSize {
			t.Fatalf("%s: broken writer wrote, size %d", c.failAt, got)
		}
	}
}

// Neispravan zapis je greška pozivaoca: bez bajta, pisac ostaje upotrebljiv.
func TestAppendRejectsBadRecordWithoutBreaking(t *testing.T) {
	dir, w := newLog(t)
	recs := exampleRecords(t)
	bad := recs[prepareHex]
	bad.Digest[0] ^= 1
	other := recs[commitHex]
	other.OperationID.PartitionID = 12
	for _, r := range []Record{bad, other} {
		if err := w.Append(context.Background(), r); err == nil {
			t.Fatalf("accepted %+v", r)
		}
	}
	if len(fileBytes(t, dir)) != len(mustHex(t, headerHex)) {
		t.Fatal("rejected record wrote bytes")
	}
	if err := w.Append(context.Background(), recs[commitHex]); err != nil {
		t.Fatalf("writer unusable after rejected record: %v", err)
	}
}

func TestClosedWriterRefuses(t *testing.T) {
	_, w := newLog(t)
	w.Close()
	if err := w.Append(context.Background(), exampleRecords(t)[commitHex]); !errors.Is(err, ErrWriterBroken) {
		t.Fatalf("Append after Close: %v", err)
	}
}
