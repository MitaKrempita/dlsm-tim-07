package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func emptyManifest() Manifest {
	return Manifest{FormatVersion: 1, NextTableID: 1, SSTables: []Table{}}
}

func testManifest() Manifest {
	return Manifest{FormatVersion: 1, ManifestGeneration: 3, NextTableID: 8, FlushedThroughSequence: 19,
		SSTables: []Table{{TableID: 7, File: TableFileName(7), MinKey: ".", MaxKey: "z~", MinSequence: 2, MaxSequence: 19, EntryCount: 3, SizeBytes: 7}}}
}

func encode(t *testing.T, value any) []byte {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func dataDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, child := range []string{"sst", "tmp", "wal"} {
		if err := os.MkdirAll(filepath.Join(dir, "lsm", child), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func putFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func requireValidation(t *testing.T, err error, category, field string) *ValidationError {
	t.Helper()
	var validation *ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("error = %v, want ValidationError", err)
	}
	if validation.Category() != category || validation.Field != field || validation.Reason == "" || validation.File == "" {
		t.Fatalf("error = %+v, want category %s field %s and diagnostics", validation, category, field)
	}
	return validation
}

func TestDecodeValidAndExactIntegers(t *testing.T) {
	for _, m := range []Manifest{emptyManifest(), testManifest()} {
		got, err := Decode(encode(t, m))
		if err != nil || !reflect.DeepEqual(got, m) {
			t.Fatalf("Decode = %+v, %v; want %+v", got, err, m)
		}
	}
	m := testManifest()
	m.ManifestGeneration = 1<<53 + 1
	m.NextTableID = math.MaxInt64
	m.FlushedThroughSequence = math.MaxInt64
	m.SSTables[0].MaxSequence = math.MaxInt64
	got, err := Decode(encode(t, m))
	if err != nil || !reflect.DeepEqual(got, m) {
		t.Fatalf("large integers changed: %+v, %v", got, err)
	}
	input := bytes.TrimSuffix(encode(t, m), []byte("}"))
	input = append(input, []byte(`,"additionalField":true}`)...)
	if _, err := Decode(input); err != nil {
		t.Fatalf("schema allows additional fields: %v", err)
	}
}

func TestDecodeEveryRequiredField(t *testing.T) {
	for _, table := range []bool{false, true} {
		fields := []string{"formatVersion", "generation", "nextTableId", "flushedThroughSequence", "sstables"}
		if table {
			fields = []string{"tableId", "file", "minKey", "maxKey", "minSequence", "maxSequence", "entryCount", "sizeBytes"}
		}
		for _, field := range fields {
			for _, null := range []bool{false, true} {
				t.Run(strings.Join([]string{field, map[bool]string{true: "table", false: "manifest"}[table], map[bool]string{true: "null", false: "missing"}[null]}, "/"), func(t *testing.T) {
					var raw map[string]json.RawMessage
					if err := json.Unmarshal(encode(t, testManifest()), &raw); err != nil {
						t.Fatal(err)
					}
					target := raw
					var tables []map[string]json.RawMessage
					if table {
						if err := json.Unmarshal(raw["sstables"], &tables); err != nil {
							t.Fatal(err)
						}
						target = tables[0]
					}
					if null {
						target[field] = json.RawMessage("null")
					} else {
						delete(target, field)
					}
					wantField := field
					if table {
						raw["sstables"] = encode(t, tables)
						wantField = "sstables[0]." + field
					}
					_, err := Decode(encode(t, raw))
					requireValidation(t, err, ManifestInvalid, wantField)
				})
			}
		}
	}
}

func TestDecodeRejectsMalformedTypesAndTrailingData(t *testing.T) {
	for _, input := range []string{
		`null`, `{}`, `[]`, `{"formatVersion":`,
		string(encode(t, emptyManifest())) + `{}`,
		strings.Replace(string(encode(t, emptyManifest())), `"generation":0`, `"generation":0.5`, 1),
		strings.Replace(string(encode(t, emptyManifest())), `"generation":0`, `"generation":9223372036854775808`, 1),
		strings.Replace(string(encode(t, testManifest())), `"entryCount":3`, `"entryCount":"3"`, 1),
		strings.Replace(string(encode(t, emptyManifest())), `"sstables":[]`, `"sstables":[null]`, 1),
	} {
		_, err := Decode([]byte(input))
		var validation *ValidationError
		if !errors.As(err, &validation) || validation.Category() != ManifestInvalid {
			t.Fatalf("Decode(%q) = %v, want MANIFEST_INVALID", input, err)
		}
	}
}

func TestDecodeRequiresExactFieldNamesAndIgnoresAliases(t *testing.T) {
	m := testManifest()
	for _, field := range []string{"formatVersion", "generation", "nextTableId", "flushedThroughSequence", "sstables", "tableId", "file", "minKey", "maxKey", "minSequence", "maxSequence", "entryCount", "sizeBytes"} {
		t.Run(field, func(t *testing.T) {
			input := strings.Replace(string(encode(t, m)), `"`+field+`":`, `"`+strings.ToUpper(field)+`":`, 1)
			if _, err := Decode([]byte(input)); err == nil {
				t.Fatalf("case-insensitive alias supplied required field %s", field)
			}
		})
	}
	input := strings.Replace(string(encode(t, m)), `"formatVersion":1`, `"formatVersion":1,"FormatVersion":999`, 1)
	input = strings.Replace(input, `"entryCount":3`, `"entryCount":3,"EntryCount":0`, 1)
	got, err := Decode([]byte(input))
	if err != nil || !reflect.DeepEqual(got, m) {
		t.Fatalf("unknown aliases changed known fields: %+v, %v", got, err)
	}
}

func TestDecodeTypeErrorIdentifiesTableAndField(t *testing.T) {
	input := strings.Replace(string(encode(t, testManifest())), `"entryCount":3`, `"entryCount":"three"`, 1)
	_, err := Decode([]byte(input))
	validation := requireValidation(t, err, ManifestInvalid, "sstables[0].entryCount")
	if validation.TableID != 7 {
		t.Fatalf("missing table identity in type error: %+v", validation)
	}
}

func TestValidateRangesAndIdentity(t *testing.T) {
	cases := []struct {
		name, field string
		change      func(*Manifest)
	}{
		{"version", "formatVersion", func(m *Manifest) { m.FormatVersion = 2 }},
		{"generation", "generation", func(m *Manifest) { m.ManifestGeneration = -1 }},
		{"next zero", "nextTableId", func(m *Manifest) { m.NextTableID = 0 }},
		{"next reserved", "nextTableId", func(m *Manifest) { m.NextTableID = 7 }},
		{"negative H", "flushedThroughSequence", func(m *Manifest) { m.FlushedThroughSequence = -1 }},
		{"null tables", "sstables", func(m *Manifest) { m.SSTables = nil }},
		{"positive H without tables", "flushedThroughSequence", func(m *Manifest) { m.SSTables = []Table{} }},
		{"zero tableId", "sstables[0].tableId", func(m *Manifest) { m.SSTables[0].TableID = 0 }},
		{"duplicate id", "sstables[1].tableId", func(m *Manifest) { m.SSTables = append(m.SSTables, m.SSTables[0]) }},
		{"duplicate file", "sstables[1].file", func(m *Manifest) {
			other := m.SSTables[0]
			other.TableID = 6
			m.SSTables = append(m.SSTables, other)
		}},
		{"traversal", "sstables[0].file", func(m *Manifest) { m.SSTables[0].File = "../sst/" + m.SSTables[0].File }},
		{"wrong identity", "sstables[0].file", func(m *Manifest) { m.SSTables[0].File = TableFileName(6) }},
		{"short filename", "sstables[0].file", func(m *Manifest) { m.SSTables[0].File = "sst-7.sst" }},
		{"empty key", "sstables[0].minKey", func(m *Manifest) { m.SSTables[0].MinKey = "" }},
		{"colon key", "sstables[0].minKey", func(m *Manifest) { m.SSTables[0].MinKey = "a:b" }},
		{"non ASCII", "sstables[0].minKey", func(m *Manifest) { m.SSTables[0].MinKey = "č" }},
		{"long key", "sstables[0].maxKey", func(m *Manifest) { m.SSTables[0].MaxKey = strings.Repeat("z", 129) }},
		{"reverse keys", "sstables[0].maxKey", func(m *Manifest) { m.SSTables[0].MaxKey = "-" }},
		{"zero sequence", "sstables[0].minSequence", func(m *Manifest) { m.SSTables[0].MinSequence = 0 }},
		{"reverse sequences", "sstables[0].maxSequence", func(m *Manifest) { m.SSTables[0].MaxSequence = 1 }},
		{"above H", "sstables[0].maxSequence", func(m *Manifest) { m.SSTables[0].MaxSequence = 20 }},
		{"empty table", "sstables[0].entryCount", func(m *Manifest) { m.SSTables[0].EntryCount = 0 }},
		{"empty file", "sstables[0].sizeBytes", func(m *Manifest) { m.SSTables[0].SizeBytes = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := testManifest()
			tc.change(&m)
			requireValidation(t, Validate(m), ManifestInvalid, tc.field)
		})
	}
	m := testManifest()
	m.FlushedThroughSequence = 31
	m.SSTables[0].MinKey, m.SSTables[0].MaxKey = ".", ".."
	if err := Validate(m); err != nil {
		t.Fatalf("gaps and dot keys are valid: %v", err)
	}
}

func TestLoadDoesNotInitializeOrModify(t *testing.T) {
	dir := dataDir(t)
	path := filepath.Join(dir, "lsm", "MANIFEST.json")
	if _, err := Load(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing manifest: %v", err)
	}
	for _, contents := range [][]byte{encode(t, testManifest()), []byte(`{"formatVersion":`)} {
		putFile(t, path, contents)
		_, _ = Load(dir)
		if !bytes.Equal(readFile(t, path), contents) {
			t.Fatal("Load modified the manifest")
		}
	}
}
