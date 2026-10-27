package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/sstable"
)

// writeInspectTable builds table tableID in dir/lsm/sst and returns its
// manifest entry.
func writeInspectTable(t *testing.T, dir string, tableID int64, recs ...record.Record) manifest.Table {
	t.Helper()
	for _, d := range []string{"sst", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, "lsm", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	b, err := sstable.NewBuilder(filepath.Join(dir, "lsm"), tableID, int64(len(recs)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, r := range recs {
		if err := b.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := b.Finalize(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return manifest.Table{TableID: meta.TableID, File: meta.File, MinKey: meta.MinKey, MaxKey: meta.MaxKey,
		MinSequence: meta.MinSequence, MaxSequence: meta.MaxSequence, EntryCount: meta.EntryCount, SizeBytes: meta.SizeBytes}
}

func TestInspectSSTableValidAndTargets(t *testing.T) {
	dir := t.TempDir()
	entry := writeInspectTable(t, dir, 7,
		record.Record{Key: []byte("a"), MutationSequence: 3, Kind: record.KindPut, Value: []byte("alpha")},
		record.Record{Key: []byte("b"), MutationSequence: 4, Kind: record.KindDelete},
		record.Record{Key: []byte("c"), MutationSequence: 1, Kind: record.KindPut, Value: []byte{}})
	var out, errOut bytes.Buffer
	run := func(target string) int {
		out.Reset()
		errOut.Reset()
		return runInspect([]string{"sstable", "--data-dir=" + dir, target}, &out, &errOut, inspectors)
	}
	for _, target := range []string{"7", entry.File, filepath.Join("lsm", "sst", entry.File)} {
		if code := run(target); code != 0 {
			t.Fatalf("target %q exit %d: %s", target, code, errOut.String())
		}
		var insp sstable.Inspection
		if err := json.Unmarshal(out.Bytes(), &insp); err != nil {
			t.Fatal(err)
		}
		if insp.Status != "VALID" || insp.TableID != 7 || insp.FormatVersion != 1 || len(insp.Records) != 3 {
			t.Fatalf("%s", out.String())
		}
		if insp.Records[1].Value != nil || insp.Records[2].Value == nil || *insp.Records[2].Value != "" {
			t.Fatalf("tombstone and empty value not distinct: %s", out.String())
		}
		if insp.Bloom == nil || insp.Bloom.K != 7 || insp.Bloom.Hash != "SHA256-BE64-ODD" || insp.Bloom.BitOrder != "LSB0" {
			t.Fatalf("bloom: %s", out.String())
		}
	}
	first := out.String()
	if run("7"); out.String() != first {
		t.Fatal("output is not deterministic")
	}
	if code := run("8"); code != 1 || !strings.Contains(errOut.String(), "NOT_FOUND") {
		t.Fatalf("missing table exit %d: %s", code, errOut.String())
	}
	if code := run("not-a-table"); code != 2 {
		t.Fatalf("bad target exit %d", code)
	}
	if code := run("0"); code != 2 {
		t.Fatalf("tableId 0 exit %d", code)
	}
}

func TestInspectSSTableCorruptUsesManifestSize(t *testing.T) {
	dir := t.TempDir()
	entry := writeInspectTable(t, dir, 2,
		record.Record{Key: []byte("a"), MutationSequence: 1, Kind: record.KindPut, Value: []byte("x")},
		record.Record{Key: []byte("b"), MutationSequence: 2, Kind: record.KindPut, Value: []byte("y")})
	m := manifest.Manifest{FormatVersion: 1, ManifestGeneration: 1, NextTableID: 3, FlushedThroughSequence: 2, SSTables: []manifest.Table{entry}}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "lsm", "MANIFEST.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "lsm", "sst", entry.File)
	var out, errOut bytes.Buffer
	// inspect manifest with the real validator passes on a valid table.
	if code := runInspect([]string{"manifest", "--data-dir=" + dir}, &out, &errOut, inspectors); code != 0 {
		t.Fatalf("manifest exit %d: %s", code, errOut.String())
	}
	if err := os.Truncate(path, entry.SizeBytes-50); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(path)
	out.Reset()
	errOut.Reset()
	if code := runInspect([]string{"sstable", "--data-dir=" + dir, "2"}, &out, &errOut, inspectors); code != 1 {
		t.Fatalf("truncated exit %d: %s", code, errOut.String())
	}
	var insp sstable.Inspection
	if err := json.Unmarshal(out.Bytes(), &insp); err != nil {
		t.Fatal(err)
	}
	if insp.Status != "CORRUPT" || insp.Corruption == nil || insp.Corruption.Category != "TRUNCATED_REGION" || insp.ExpectedSizeBytes != entry.SizeBytes {
		t.Fatalf("%s", out.String())
	}
	out.Reset()
	errOut.Reset()
	if code := runInspect([]string{"manifest", "--data-dir=" + dir}, &out, &errOut, inspectors); code != 1 || !strings.Contains(errOut.String(), `"code":"TRUNCATED_REGION"`) {
		t.Fatalf("manifest over truncated table exit %d: %s", code, errOut.String())
	}
	after, _ := os.ReadFile(path)
	if !bytes.Equal(before, after) {
		t.Fatal("inspect changed the file")
	}
}
