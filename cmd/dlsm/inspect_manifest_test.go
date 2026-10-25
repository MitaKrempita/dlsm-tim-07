package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/manifest"
)

func writeInspectManifest(t *testing.T, m manifest.Manifest) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "lsm", "sst"), 0o755); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "lsm", "MANIFEST.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestInspectManifestEmptyAndCorrupt(t *testing.T) {
	dir := writeInspectManifest(t, manifest.Manifest{FormatVersion: 1, NextTableID: 1, SSTables: []manifest.Table{}})
	var out, errOut bytes.Buffer
	args := []string{"manifest", "--data-dir=" + dir}
	if code := runInspect(args, &out, &errOut, inspectors); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), `"sstables":[]`) {
		t.Fatal(out.String())
	}
	bad := []byte(`{"formatVersion":1,"generation":0,"nextTableId":1,"flushedThroughSequence":0}`)
	path := filepath.Join(dir, "lsm", "MANIFEST.json")
	if err := os.WriteFile(path, bad, 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errOut.Reset()
	if code := runInspect(args, &out, &errOut, inspectors); code != 1 || !strings.Contains(errOut.String(), "MANIFEST_INVALID") {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(after, bad) {
		t.Fatalf("inspector changed input: %v", err)
	}
}

func TestInspectManifestRejectsHighWaterWithoutTables(t *testing.T) {
	dir := writeInspectManifest(t, manifest.Manifest{FormatVersion: 1, ManifestGeneration: 1, NextTableID: 2, FlushedThroughSequence: 7, SSTables: []manifest.Table{}})
	var out, errOut bytes.Buffer
	if code := runInspect([]string{"manifest", "--data-dir=" + dir}, &out, &errOut, inspectors); code != 1 || !strings.Contains(errOut.String(), "MANIFEST_INVALID") || out.Len() != 0 {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out.String(), errOut.String())
	}
}

func TestInspectManifestReferenceValidation(t *testing.T) {
	table := manifest.Table{TableID: 2, File: manifest.TableFileName(2), MinKey: "a", MaxKey: "z", MinSequence: 1, MaxSequence: 4, EntryCount: 2, SizeBytes: 4}
	m := manifest.Manifest{FormatVersion: 1, ManifestGeneration: 1, NextTableID: 3, FlushedThroughSequence: 4, SSTables: []manifest.Table{table}}
	dir := writeInspectManifest(t, m)
	path := filepath.Join(dir, "lsm", "sst", table.File)
	var out, errOut bytes.Buffer
	call := func() int {
		out.Reset()
		errOut.Reset()
		return runInspect([]string{"manifest", "--data-dir=" + dir}, &out, &errOut, inspectors)
	}
	if code := call(); code != 1 || !strings.Contains(errOut.String(), "REFERENCED_FILE_MISSING") {
		t.Fatalf("missing exit %d: %s", code, errOut.String())
	}
	if err := os.WriteFile(path, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	saved := manifestTableValidator
	manifestTableValidator = nil
	t.Cleanup(func() { manifestTableValidator = saved })
	// The real validator runs on "data": 4 bytes, the declared size, no
	// footer (FORMAT.md "SSTable").
	if code := call(); code != 1 || !strings.Contains(errOut.String(), `"code":"FOOTER"`) {
		t.Fatalf("real validator exit %d: %s", code, errOut.String())
	}
	manifestTableValidator = func(gotPath string) (manifest.Table, error) {
		if gotPath != path {
			t.Errorf("path %s", gotPath)
		}
		return table, nil
	}
	if code := call(); code != 0 {
		t.Fatalf("valid exit %d: %s", code, errOut.String())
	}
	first := out.String()
	if code := call(); code != 0 || out.String() != first {
		t.Fatalf("unstable output: %d %s", code, out.String())
	}
	table.EntryCount++
	if code := call(); code != 1 || !strings.Contains(errOut.String(), "MANIFEST_TABLE_MISMATCH") {
		t.Fatalf("mismatch exit %d: %s", code, errOut.String())
	}
	after, err := os.ReadFile(path)
	if err != nil || string(after) != "data" {
		t.Fatalf("input changed: %v", err)
	}
}

func TestInspectManifestSortAndSourceError(t *testing.T) {
	high := manifest.Table{TableID: 9, File: manifest.TableFileName(9), MinKey: "a", MaxKey: "b", MinSequence: 1, MaxSequence: 3, EntryCount: 2, SizeBytes: 4}
	low := high
	low.TableID, low.File = 2, manifest.TableFileName(2)
	dir := writeInspectManifest(t, manifest.Manifest{FormatVersion: 1, ManifestGeneration: 2, NextTableID: 10, FlushedThroughSequence: 3, SSTables: []manifest.Table{high, low}})
	for _, table := range []manifest.Table{high, low} {
		if err := os.WriteFile(filepath.Join(dir, "lsm", "sst", table.File), []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	manifestPath := filepath.Join(dir, "lsm", "MANIFEST.json")
	before, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	saved := manifestTableValidator
	t.Cleanup(func() { manifestTableValidator = saved })
	manifestTableValidator = func(path string) (manifest.Table, error) {
		if filepath.Base(path) == high.File {
			return high, nil
		}
		return low, nil
	}
	var out, errOut bytes.Buffer
	if code := inspectManifestFile(InspectRequest{DataDir: dir, Stdout: &out, Stderr: &errOut}); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	var decoded manifest.Manifest
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.SSTables) != 2 || decoded.SSTables[0].TableID != 2 || decoded.SSTables[1].TableID != 9 {
		t.Fatal(out.String())
	}
	after, err := os.ReadFile(manifestPath)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("sort changed manifest on disk: %v", err)
	}
	manifestTableValidator = func(string) (manifest.Table, error) {
		return manifest.Table{}, &manifest.ValidationError{Code: "DATA_BLOCK", Field: "block", File: "lsm/sst/" + high.File, TableID: 9, Reason: "checksum mismatch"}
	}
	out.Reset()
	errOut.Reset()
	if code := inspectManifestFile(InspectRequest{DataDir: dir, Stdout: &out, Stderr: &errOut}); code != 1 || !strings.Contains(errOut.String(), `"code":"DATA_BLOCK"`) {
		t.Fatalf("source error lost: %d %s", code, errOut.String())
	}
}
