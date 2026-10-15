package manifest

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"dlsm/internal/wal"
)

var ErrTableIDExhausted = errors.New("manifest: tableId range exhausted")

func TableFileName(tableID int64) string { return fmt.Sprintf("sst-%020d.sst", tableID) }

func TempManifestFileName(manifestGeneration int64) string {
	return fmt.Sprintf("MANIFEST-%020d.tmp", manifestGeneration)
}

func ParseTableFileName(name string) (int64, bool) {
	return parseFileNumber(name, "sst-", ".sst", 1)
}

func parseFileNumber(name, prefix, suffix string, minimum int64) (int64, bool) {
	digits, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return 0, false
	}
	digits, ok = strings.CutSuffix(digits, suffix)
	if !ok || len(digits) != 20 {
		return 0, false
	}
	for i := range len(digits) {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	return n, err == nil && n >= minimum
}

type Allocator struct {
	mu          sync.Mutex
	nextTableID int64
}

func NewAllocator(nextTableID int64) (*Allocator, error) {
	if nextTableID < 1 {
		return nil, invalid("nextTableId", 0, "must be positive")
	}
	return &Allocator{nextTableID: nextTableID}, nil
}

func (a *Allocator) Reserve() (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.nextTableID < 1 {
		return 0, invalid("nextTableId", 0, "allocator is not initialized")
	}
	if a.nextTableID == math.MaxInt64 {
		return 0, ErrTableIDExhausted
	}
	tableID := a.nextTableID
	a.nextTableID++
	return tableID, nil
}

func (a *Allocator) Next() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.nextTableID
}

type Files struct {
	Referenced   []string
	Temporary    []string
	Orphan       []string
	Unrecognized []string
	NextTableID  int64
}

// Classify is read-only; callers validate all references before deleting any returned path.
func Classify(dataDir string, m Manifest) (Files, error) {
	if err := Validate(m); err != nil {
		return Files{}, err
	}
	if err := checkDirectory(filepath.Join(dataDir, "lsm")); err != nil {
		return Files{}, err
	}
	result := Files{Referenced: []string{}, Temporary: []string{}, Orphan: []string{}, Unrecognized: []string{}, NextTableID: m.NextTableID}
	referenced := make(map[string]bool, len(m.SSTables))
	for _, t := range m.SSTables {
		referenced[t.File] = true
	}
	for _, dir := range []string{"sst", "tmp"} {
		path := filepath.Join(dataDir, "lsm", dir)
		if err := checkDirectory(path); err != nil {
			return Files{}, err
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return Files{}, err
		}
		for _, entry := range entries {
			name := entry.Name()
			tableID, isTable := ParseTableFileName(strings.TrimSuffix(name, ".tmp"))
			if isTable {
				if tableID == math.MaxInt64 {
					return Files{}, ErrTableIDExhausted
				}
				result.NextTableID = max(result.NextTableID, tableID+1)
			}
			rel := "lsm/" + dir + "/" + name
			info, err := entry.Info()
			if err != nil {
				return Files{}, err
			}
			if !info.Mode().IsRegular() {
				result.Unrecognized = append(result.Unrecognized, rel)
				continue
			}
			switch {
			case dir == "sst" && referenced[name]:
				result.Referenced = append(result.Referenced, rel)
			case dir == "sst" && isTable && name == TableFileName(tableID):
				result.Orphan = append(result.Orphan, rel)
			case dir == "tmp" && temporaryName(name):
				result.Temporary = append(result.Temporary, rel)
			default:
				result.Unrecognized = append(result.Unrecognized, rel)
			}
		}
	}
	return result, nil
}

func temporaryName(name string) bool {
	if name == "node.json.tmp" {
		return true
	}
	if _, ok := parseFileNumber(name, "MANIFEST-", ".tmp", 0); ok {
		return true
	}
	base, ok := strings.CutSuffix(name, ".tmp")
	if !ok {
		return false
	}
	if _, ok := ParseTableFileName(base); ok {
		return true
	}
	_, ok = wal.ParseSegmentFileName(base)
	return ok
}
