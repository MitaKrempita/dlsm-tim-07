package manifest

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// TableValidator fully validates SSTable regions and returns actual metadata, including filename and size.
type TableValidator func(path string) (Table, error)

var ErrValidatorRequired = errors.New("manifest: full SSTable validator is required")

func ValidateReferences(dataDir string, m Manifest, validateTable TableValidator) error {
	if err := Validate(m); err != nil {
		return err
	}
	if validateTable == nil {
		return ErrValidatorRequired
	}
	for _, dir := range []string{filepath.Join(dataDir, "lsm"), filepath.Join(dataDir, "lsm", "sst")} {
		if err := checkDirectory(dir); err != nil {
			return err
		}
	}
	for _, expected := range m.SSTables {
		path := filepath.Join(dataDir, "lsm", "sst", expected.File)
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			return &ValidationError{Category: ReferencedFileMissing, Field: "file", File: "lsm/sst/" + expected.File, TableID: expected.TableID, Reason: "referenced file is missing"}
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return mismatch(expected, "file", "referenced file is not a regular file")
		}
		actual, err := validateTable(path)
		if err != nil {
			return err
		}
		for _, f := range []struct {
			name string
			same bool
		}{
			{"tableId", actual.TableID == expected.TableID}, {"file", actual.File == expected.File},
			{"minKey", actual.MinKey == expected.MinKey}, {"maxKey", actual.MaxKey == expected.MaxKey},
			{"minSequence", actual.MinSequence == expected.MinSequence}, {"maxSequence", actual.MaxSequence == expected.MaxSequence},
			{"entryCount", actual.EntryCount == expected.EntryCount},
			{"sizeBytes", actual.SizeBytes == expected.SizeBytes && info.Size() == expected.SizeBytes},
		} {
			if !f.same {
				return mismatch(expected, f.name, "manifest metadata differs from validated SSTable")
			}
		}
	}
	return nil
}

func mismatch(t Table, field, reason string) error {
	return &ValidationError{Category: ManifestTableMismatch, Field: field, File: "lsm/sst/" + t.File, TableID: t.TableID, Reason: reason}
}
