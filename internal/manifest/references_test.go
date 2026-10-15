package manifest

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReferenceValidationRequiresValidator(t *testing.T) {
	dir := dataDir(t)
	if err := ValidateReferences(dir, emptyManifest(), nil); !errors.Is(err, ErrValidatorRequired) {
		t.Fatalf("nil validator: %v", err)
	}
	if err := ValidateReferences(dir, emptyManifest(), func(string) (Table, error) {
		t.Fatal("empty manifest must not call a table validator")
		return Table{}, nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestReferenceMissingAndNonregularBeforeCallback(t *testing.T) {
	dir := dataDir(t)
	m := testManifest()
	path := filepath.Join(dir, "lsm", "sst", m.SSTables[0].File)
	callback := func(string) (Table, error) {
		t.Fatal("validator called for a missing or nonregular file")
		return Table{}, nil
	}
	requireValidation(t, ValidateReferences(dir, m, callback), ReferencedFileMissing, "file")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	requireValidation(t, ValidateReferences(dir, m, callback), ManifestTableMismatch, "file")
}

func TestReferenceEveryMetadataFieldAndActualSize(t *testing.T) {
	dir := dataDir(t)
	m := testManifest()
	path := filepath.Join(dir, "lsm", "sst", m.SSTables[0].File)
	contents := []byte("fixture")
	putFile(t, path, contents)
	for _, tc := range []struct {
		field  string
		change func(*Table)
	}{
		{"tableId", func(t *Table) { t.TableID++ }},
		{"file", func(t *Table) { t.File = TableFileName(6) }},
		{"minKey", func(t *Table) { t.MinKey = "a" }},
		{"maxKey", func(t *Table) { t.MaxKey = "b" }},
		{"minSequence", func(t *Table) { t.MinSequence++ }},
		{"maxSequence", func(t *Table) { t.MaxSequence-- }},
		{"entryCount", func(t *Table) { t.EntryCount++ }},
		{"sizeBytes", func(t *Table) { t.SizeBytes++ }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			err := ValidateReferences(dir, m, func(gotPath string) (Table, error) {
				if gotPath != path {
					t.Fatalf("path = %s, want %s", gotPath, path)
				}
				actual := m.SSTables[0]
				tc.change(&actual)
				return actual, nil
			})
			requireValidation(t, err, ManifestTableMismatch, tc.field)
		})
	}
	full := func(string) (Table, error) { return m.SSTables[0], nil }
	if err := ValidateReferences(dir, m, full); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readFile(t, path), contents) {
		t.Fatal("validation changed input bytes")
	}
	putFile(t, path, []byte("longer fixture"))
	requireValidation(t, ValidateReferences(dir, m, full), ManifestTableMismatch, "sizeBytes")
}

func TestReferenceValidatorErrorsAreUnchanged(t *testing.T) {
	dir := dataDir(t)
	m := testManifest()
	putFile(t, filepath.Join(dir, "lsm", "sst", m.SSTables[0].File), []byte("fixture"))
	want := errors.New("SST validator: DATA_BLOCK at offset 4096")
	err := ValidateReferences(dir, m, func(string) (Table, error) { return Table{}, want })
	if err != want {
		t.Fatalf("validator error changed: %v", err)
	}
}

func TestReferenceDoesNotFollowSymlinks(t *testing.T) {
	dir := dataDir(t)
	m := testManifest()
	outside := filepath.Join(t.TempDir(), "outside")
	putFile(t, outside, []byte("fixture"))
	if err := os.Symlink(outside, filepath.Join(dir, "lsm", "sst", m.SSTables[0].File)); err != nil {
		t.Fatal(err)
	}
	err := ValidateReferences(dir, m, func(string) (Table, error) {
		t.Fatal("validator followed a symlink")
		return Table{}, nil
	})
	requireValidation(t, err, ManifestTableMismatch, "file")
}
