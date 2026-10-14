// Owner: Fića.
//
// mdl002_disk.go reads a data directory for the physical oracle of
// CP1-MDL-002: every file with its size and SHA-256, the bytes of the WAL
// segments (to prove they only grew by appending and that a torn tail was
// cut exactly), and MANIFEST.json parsed on its own (spec §14, §18; spec
// §29 "Zajednička pravila": physical checks use status, failpoint evidence
// and the files). Nothing here decodes WAL frames or SSTables, and nothing
// imports production code (CLAUDE.md §0.9): the layout facts it uses are
// the file names of spec §14 and the fixed sizes of the WAL format in
// CLAUDE.md §6 (Paja), named below.
//
// Reading a running node's directory is allowed (it only lists and reads);
// files may then disappear between the listing and the read, which a
// listing of a running directory tolerates.

package scenarios

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// WAL format sizes from CLAUDE.md §6 (recommended format, team baseline;
// owner Paja). Proposal for the physical checks, awaiting Paja: a change
// of the format changes these two numbers.
const (
	walSegmentHeaderBytes = 24 // LSMWAL01 | version | reserved | segmentId | CRC32C
	walFrameOverhead      = 30 // totalFrameLength = 30 + len(key) + len(value)
)

// maxWALBytesKept bounds the WAL bytes one listing keeps in memory.
const maxWALBytesKept = 64 << 20

// Paths of spec §14, relative to the data directory.
const (
	pathNodeJSON = "node.json"
	pathManifest = "lsm/MANIFEST.json"
	dirWAL       = "lsm/wal"
	dirSST       = "lsm/sst"
	dirTmp       = "lsm/tmp"
)

// walFrameLength is the frame length of m in the WAL format of CLAUDE.md
// §6 (a DELETE has value length 0).
func walFrameLength(m mutation) int64 {
	return walFrameOverhead + int64(len(m.Key)) + int64(len(m.Value))
}

// fileState is one regular file of a listing.
type fileState struct {
	Size int64  `json:"size"`
	SHA  string `json:"sha256"`
	data []byte // WAL segments only
}

// dirState is a listing of a data directory.
type dirState struct {
	Files       map[string]fileState
	Manifest    *manifestFile
	ManifestErr error
	walBytes    int64
}

// readDirState lists dataDir. running tolerates files that vanish
// between the directory read and the file read.
func readDirState(dataDir string, running bool) (*dirState, error) {
	d := &dirState{Files: map[string]fileState{}}
	err := filepath.WalkDir(dataDir, func(path string, e fs.DirEntry, err error) error {
		if err != nil {
			if running && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if e.IsDir() || !e.Type().IsRegular() {
			return nil
		}
		rel, err := filepath.Rel(dataDir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		data, err := os.ReadFile(path)
		if err != nil {
			if running && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		sum := sha256.Sum256(data)
		fsx := fileState{Size: int64(len(data)), SHA: hex.EncodeToString(sum[:])}
		if _, ok := walSegmentID(rel); ok && d.walBytes+fsx.Size <= maxWALBytesKept {
			fsx.data = data
			d.walBytes += fsx.Size
		}
		d.Files[rel] = fsx
		if rel == pathManifest {
			d.Manifest, d.ManifestErr = parseManifest(data)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", filepath.Base(dataDir), err)
	}
	return d, nil
}

// parseID parses "<prefix><20 digits><suffix>" in dir.
func parseID(rel, dir, prefix, suffix string) (int64, bool) {
	name, ok := strings.CutPrefix(rel, dir+"/")
	if !ok || strings.Contains(name, "/") {
		return 0, false
	}
	digits, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return 0, false
	}
	digits, ok = strings.CutSuffix(digits, suffix)
	if !ok || len(digits) != 20 {
		return 0, false
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	return n, err == nil && n >= 0
}

func walSegmentID(rel string) (int64, bool) { return parseID(rel, dirWAL, "wal-", ".log") }
func sstTableID(rel string) (int64, bool)   { return parseID(rel, dirSST, "sst-", ".sst") }

// walRel and sstRel are the names of spec §14.
func walRel(id int64) string { return fmt.Sprintf("%s/wal-%020d.log", dirWAL, id) }
func sstRel(id int64) string { return fmt.Sprintf("%s/sst-%020d.sst", dirSST, id) }

// walSegments returns segment ID → file.
func (d *dirState) walSegments() map[int64]fileState {
	out := map[int64]fileState{}
	for rel, f := range d.Files {
		if id, ok := walSegmentID(rel); ok {
			out[id] = f
		}
	}
	return out
}

// sstFiles returns table ID → file for lsm/sst.
func (d *dirState) sstFiles() map[int64]fileState {
	out := map[int64]fileState{}
	for rel, f := range d.Files {
		if id, ok := sstTableID(rel); ok {
			out[id] = f
		}
	}
	return out
}

// tmpFiles returns the names in lsm/tmp, sorted.
func (d *dirState) tmpFiles() []string {
	var out []string
	for rel := range d.Files {
		if name, ok := strings.CutPrefix(rel, dirTmp+"/"); ok {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// tmpTableIDs returns the IDs of sst-<id>.sst.tmp in lsm/tmp.
func (d *dirState) tmpTableIDs() []int64 {
	var out []int64
	for rel := range d.Files {
		if id, ok := parseID(rel, dirTmp, "sst-", ".sst.tmp"); ok {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// tmpManifestGenerations returns the generations of MANIFEST-<g>.tmp.
func (d *dirState) tmpManifestGenerations() []int64 {
	var out []int64
	for rel := range d.Files {
		if g, ok := parseID(rel, dirTmp, "MANIFEST-", ".tmp"); ok {
			out = append(out, g)
		}
	}
	slices.Sort(out)
	return out
}

// maxWALID is the largest WAL segment ID in wal/ or tmp/ (B17).
func (d *dirState) maxWALID() int64 {
	var m int64
	for rel := range d.Files {
		id, ok := walSegmentID(rel)
		if !ok {
			id, ok = parseID(rel, dirTmp, "wal-", ".log.tmp")
		}
		if ok && id > m {
			m = id
		}
	}
	return m
}

// maxTableID is the largest table ID in sst/ or tmp/ (E3).
func (d *dirState) maxTableID() int64 {
	var m int64
	for id := range d.sstFiles() {
		m = max(m, id)
	}
	for _, id := range d.tmpTableIDs() {
		m = max(m, id)
	}
	return m
}

// walTotal is the sum of the WAL segment sizes.
func (d *dirState) walTotal() int64 {
	var n int64
	for _, f := range d.walSegments() {
		n += f.Size
	}
	return n
}

// unreferencedTables returns the IDs in sst/ that the listing's manifest
// does not reference.
func (d *dirState) unreferencedTables() []int64 {
	ref := map[int64]bool{}
	if d.Manifest != nil {
		for _, t := range d.Manifest.Tables {
			ref[t.TableID] = true
		}
	}
	var out []int64
	for id := range d.sstFiles() {
		if !ref[id] {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// sortedIDs returns the keys of m in order.
func sortedIDs[V any](m map[int64]V) []int64 {
	return slices.Sorted(maps.Keys(m))
}

// manifestFile is MANIFEST.json as the oracle reads it (spec §18).
type manifestFile struct {
	FormatVersion  int64           `json:"formatVersion"`
	Generation     int64           `json:"generation"`
	NextTableID    int64           `json:"nextTableId"`
	FlushedThrough int64           `json:"flushedThroughSequence"`
	Tables         []manifestTable `json:"sstables"`
}

type manifestTable struct {
	TableID int64  `json:"tableId"`
	File    string `json:"file"`
}

// parseManifest decodes the fields the oracle uses; each must be present
// (pointers, CLAUDE.md §10-E14). Further validation is the engine's job:
// the oracle needs the generation, the high-water mark and the table set.
func parseManifest(data []byte) (*manifestFile, error) {
	var raw struct {
		FormatVersion  *int64 `json:"formatVersion"`
		Generation     *int64 `json:"generation"`
		NextTableID    *int64 `json:"nextTableId"`
		FlushedThrough *int64 `json:"flushedThroughSequence"`
		SSTables       *[]struct {
			TableID *int64  `json:"tableId"`
			File    *string `json:"file"`
		} `json:"sstables"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("MANIFEST.json: %w", err)
	}
	if raw.FormatVersion == nil || raw.Generation == nil || raw.NextTableID == nil ||
		raw.FlushedThrough == nil || raw.SSTables == nil {
		return nil, errors.New("MANIFEST.json: a required field is missing")
	}
	m := &manifestFile{FormatVersion: *raw.FormatVersion, Generation: *raw.Generation,
		NextTableID: *raw.NextTableID, FlushedThrough: *raw.FlushedThrough, Tables: []manifestTable{}}
	for i, t := range *raw.SSTables {
		if t.TableID == nil || t.File == nil {
			return nil, fmt.Errorf("MANIFEST.json: sstables[%d] lacks tableId or file", i)
		}
		m.Tables = append(m.Tables, manifestTable{TableID: *t.TableID, File: *t.File})
	}
	return m, nil
}

// tableIDs returns the referenced IDs, sorted.
func (m *manifestFile) tableIDs() []int64 {
	out := make([]int64, 0, len(m.Tables))
	for _, t := range m.Tables {
		out = append(out, t.TableID)
	}
	slices.Sort(out)
	return out
}

// sameFiles compares two listings by name, size and SHA-256, ignoring the
// names in skip, and describes the first differences.
func sameFiles(a, b *dirState, skip ...string) error {
	var diffs []string
	names := map[string]bool{}
	for n := range a.Files {
		names[n] = true
	}
	for n := range b.Files {
		names[n] = true
	}
	for _, n := range slices.Sorted(maps.Keys(names)) {
		if slices.Contains(skip, n) {
			continue
		}
		fa, inA := a.Files[n]
		fb, inB := b.Files[n]
		switch {
		case inA && !inB:
			diffs = append(diffs, n+" uklonjen")
		case !inA && inB:
			diffs = append(diffs, n+" nastao")
		case fa.SHA != fb.SHA:
			diffs = append(diffs, fmt.Sprintf("%s promenjen (%d → %d B)", n, fa.Size, fb.Size))
		}
	}
	if len(diffs) == 0 {
		return nil
	}
	if len(diffs) > 6 {
		diffs = append(diffs[:6], fmt.Sprintf("… još %d", len(diffs)-6))
	}
	return errors.New(strings.Join(diffs, "; "))
}

// isPrefix reports whether cur holds exactly the first len(cur) bytes of
// prev; it needs the kept bytes of both.
func isPrefix(prev, cur fileState) (bool, error) {
	if prev.data == nil || cur.data == nil {
		return false, errors.New("WAL bytes were not kept (listing above the memory bound)")
	}
	return len(cur.data) <= len(prev.data) && bytes.Equal(prev.data[:len(cur.data)], cur.data), nil
}
