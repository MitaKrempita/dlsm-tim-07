package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const (
	ManifestInvalid       = "MANIFEST_INVALID"
	ReferencedFileMissing = "REFERENCED_FILE_MISSING"
	ManifestTableMismatch = "MANIFEST_TABLE_MISMATCH"
)

type Manifest struct {
	FormatVersion          int64   `json:"formatVersion"`
	ManifestGeneration     int64   `json:"generation"`
	NextTableID            int64   `json:"nextTableId"`
	FlushedThroughSequence int64   `json:"flushedThroughSequence"`
	SSTables               []Table `json:"sstables"`
}

type Table struct {
	TableID     int64  `json:"tableId"`
	File        string `json:"file"`
	MinKey      string `json:"minKey"`
	MaxKey      string `json:"maxKey"`
	MinSequence int64  `json:"minSequence"`
	MaxSequence int64  `json:"maxSequence"`
	EntryCount  int64  `json:"entryCount"`
	SizeBytes   int64  `json:"sizeBytes"`
}

type ValidationError struct {
	Code    string
	Field   string
	File    string
	TableID int64
	Reason  string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("%s: %s field %s tableId %d: %s", e.Code, e.File, e.Field, e.TableID, e.Reason)
}

func (e *ValidationError) Category() string { return e.Code }

func invalid(field string, tableID int64, reason string) error {
	return &ValidationError{Code: ManifestInvalid, Field: field, File: "lsm/MANIFEST.json", TableID: tableID, Reason: reason}
}

type wireManifest struct {
	FormatVersion          *int64             `json:"formatVersion"`
	ManifestGeneration     *int64             `json:"generation"`
	NextTableID            *int64             `json:"nextTableId"`
	FlushedThroughSequence *int64             `json:"flushedThroughSequence"`
	SSTables               *[]json.RawMessage `json:"sstables"`
}

type wireTable struct {
	TableID     *int64  `json:"tableId"`
	File        *string `json:"file"`
	MinKey      *string `json:"minKey"`
	MaxKey      *string `json:"maxKey"`
	MinSequence *int64  `json:"minSequence"`
	MaxSequence *int64  `json:"maxSequence"`
	EntryCount  *int64  `json:"entryCount"`
	SizeBytes   *int64  `json:"sizeBytes"`
}

func Decode(data []byte) (Manifest, error) {
	var wire wireManifest
	if err := decodeExactFields(data, &wire, "formatVersion", "generation", "nextTableId", "flushedThroughSequence", "sstables"); err != nil {
		field := "$"
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) && typeErr.Field != "" {
			field = typeErr.Field
		}
		return Manifest{}, invalid(field, 0, err.Error())
	}
	for _, f := range []struct {
		name    string
		missing bool
	}{
		{"formatVersion", wire.FormatVersion == nil},
		{"generation", wire.ManifestGeneration == nil},
		{"nextTableId", wire.NextTableID == nil},
		{"flushedThroughSequence", wire.FlushedThroughSequence == nil},
		{"sstables", wire.SSTables == nil},
	} {
		if f.missing {
			return Manifest{}, invalid(f.name, 0, "required field is missing or null")
		}
	}
	m := Manifest{
		FormatVersion: *wire.FormatVersion, ManifestGeneration: *wire.ManifestGeneration,
		NextTableID: *wire.NextTableID, FlushedThroughSequence: *wire.FlushedThroughSequence,
		SSTables: make([]Table, 0, len(*wire.SSTables)),
	}
	for i, raw := range *wire.SSTables {
		var t wireTable
		if err := decodeExactFields(raw, &t, "tableId", "file", "minKey", "maxKey", "minSequence", "maxSequence", "entryCount", "sizeBytes"); err != nil {
			field := fmt.Sprintf("sstables[%d]", i)
			var tableID int64
			if t.TableID != nil {
				tableID = *t.TableID
			}
			var typeErr *json.UnmarshalTypeError
			if errors.As(err, &typeErr) && typeErr.Field != "" {
				field += "." + typeErr.Field
			}
			return Manifest{}, invalid(field, tableID, err.Error())
		}
		var tableID int64
		if t.TableID != nil {
			tableID = *t.TableID
		}
		for _, f := range []struct {
			name    string
			missing bool
		}{
			{"tableId", t.TableID == nil}, {"file", t.File == nil},
			{"minKey", t.MinKey == nil}, {"maxKey", t.MaxKey == nil},
			{"minSequence", t.MinSequence == nil}, {"maxSequence", t.MaxSequence == nil},
			{"entryCount", t.EntryCount == nil}, {"sizeBytes", t.SizeBytes == nil},
		} {
			if f.missing {
				return Manifest{}, invalid(fmt.Sprintf("sstables[%d].%s", i, f.name), tableID, "required field is missing or null")
			}
		}
		m.SSTables = append(m.SSTables, Table{
			TableID: *t.TableID, File: *t.File, MinKey: *t.MinKey, MaxKey: *t.MaxKey,
			MinSequence: *t.MinSequence, MaxSequence: *t.MaxSequence,
			EntryCount: *t.EntryCount, SizeBytes: *t.SizeBytes,
		})
	}
	if err := Validate(m); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// encoding/json matches struct fields case-insensitively; unknown aliases must not supply required fields.
func decodeExactFields(data []byte, target any, names ...string) error {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return err
	}
	selected := make(map[string]json.RawMessage, len(names))
	for _, name := range names {
		if value, ok := object[name]; ok {
			selected[name] = value
		}
	}
	exact, err := json.Marshal(selected)
	if err != nil {
		return err
	}
	return json.Unmarshal(exact, target)
}

// Load validates the manifest structure; ValidateReferences checks its SSTables.
func Load(dataDir string) (Manifest, error) {
	if err := checkDirectory(filepath.Join(dataDir, "lsm")); err != nil {
		return Manifest{}, err
	}
	path := filepath.Join(dataDir, "lsm", "MANIFEST.json")
	info, err := os.Lstat(path)
	if err != nil {
		return Manifest{}, err
	}
	if !info.Mode().IsRegular() {
		return Manifest{}, invalid("$", 0, "manifest is not a regular file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, err
	}
	return Decode(data)
}

func Validate(m Manifest) error {
	switch {
	case m.FormatVersion != 1:
		return invalid("formatVersion", 0, "unsupported format version")
	case m.ManifestGeneration < 0:
		return invalid("generation", 0, "must be nonnegative")
	case m.NextTableID < 1:
		return invalid("nextTableId", 0, "must be positive")
	case m.FlushedThroughSequence < 0:
		return invalid("flushedThroughSequence", 0, "must be nonnegative")
	case m.SSTables == nil:
		return invalid("sstables", 0, "must be an array, not null")
	case len(m.SSTables) == 0 && m.FlushedThroughSequence > 0:
		return invalid("flushedThroughSequence", 0, "a positive high-water mark requires published tables, including tombstones")
	}
	tableIDs := make(map[int64]bool, len(m.SSTables))
	files := make(map[string]bool, len(m.SSTables))
	for i, t := range m.SSTables {
		field, reason := "", ""
		switch {
		case t.TableID < 1:
			field, reason = "tableId", "must be positive"
		case t.TableID >= m.NextTableID:
			return invalid("nextTableId", t.TableID, "must exceed every tableId")
		case tableIDs[t.TableID]:
			field, reason = "tableId", "duplicate tableId"
		case files[t.File]:
			field, reason = "file", "duplicate file"
		case t.File != TableFileName(t.TableID):
			field, reason = "file", "must be the canonical filename for tableId"
		case !validKey(t.MinKey):
			field, reason = "minKey", "invalid key"
		case !validKey(t.MaxKey) || t.MaxKey < t.MinKey:
			field, reason = "maxKey", "invalid key or key range"
		case t.MinSequence < 1:
			field, reason = "minSequence", "must be positive"
		case t.MaxSequence < t.MinSequence || t.MaxSequence > m.FlushedThroughSequence:
			field, reason = "maxSequence", "must be between minSequence and flushedThroughSequence"
		case t.EntryCount < 1:
			field, reason = "entryCount", "must be positive"
		case t.SizeBytes < 1:
			field, reason = "sizeBytes", "must be positive"
		}
		if field != "" {
			return invalid(fmt.Sprintf("sstables[%d].%s", i, field), t.TableID, reason)
		}
		tableIDs[t.TableID], files[t.File] = true, true
	}
	return nil
}

func validKey(key string) bool {
	if len(key) < 1 || len(key) > 128 {
		return false
	}
	for i := range len(key) {
		c := key[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '~' || c == '-') {
			return false
		}
	}
	return true
}

func checkDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return &os.PathError{Op: "open", Path: path, Err: errors.New("not a directory")}
	}
	return nil
}
