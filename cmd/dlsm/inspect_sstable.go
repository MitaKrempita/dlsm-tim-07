// Owner: Dimi.
//
// inspect_sstable.go is "dlsm inspect sstable [--partition=<p>]
// <file-or-tableId>" (spec §25): a read-only report of one table through
// sstable.Format.Inspect, and the SSTable validator inspect manifest uses
// for its references. A target of digits only is a tableId and names
// lsm/sst/sst-<20 digits>.sst; any other target is a file name looked up
// in lsm/sst/ and then lsm/tmp/, or a path (relative to the data directory
// unless absolute). When MANIFEST.json loads and references the table, its
// sizeBytes is the expected size, so a truncated file is TRUNCATED_REGION
// as at startup (CLAUDE.md §10-G13).
//
// Without --partition the data directory is --data-dir and the table is
// read as format version 1, the standalone table; the report is the CP1
// one. With --partition=<p> (CP2 §28.2, CLAUDE.md §5) the data directory
// is the engine of partitions/p-NN/ on a cluster volume and the table is
// read as version 2, so every record shows its replication identity; a
// version 1 table there is CORRUPT, like a version 2 table in a standalone
// volume (FORMAT.md, "Identitet operacije u SSTable zapisu").
//
// Exit 0 for VALID, 1 for CORRUPT or a missing object, 2 for a target that
// is neither a tableId nor a file name.

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"dlsm/internal/manifest"
	"dlsm/internal/sstable"
)

func init() {
	registerInspector(inspectSSTable, inspectSSTableFile)
}

func inspectSSTableFile(req InspectRequest) int {
	dataDir, format := req.DataDir, sstable.Standalone
	if req.Partition >= 0 {
		dataDir = filepath.Join(req.DataDir, "partitions", fmt.Sprintf("p-%02d", req.Partition), "engine")
		format = sstable.Replicated
	}
	path, code := resolveSSTableTarget(dataDir, req.Target)
	if code != exitOK {
		fmt.Fprintf(req.Stderr, "dlsm inspect sstable: %q is neither a tableId nor a file\n", req.Target)
		return code
	}
	out, err := format.Inspect(path, expectedTableSize(dataDir, filepath.Base(path)))
	if err != nil {
		code := "STORAGE_IO"
		if errors.Is(err, fs.ErrNotExist) {
			code = "NOT_FOUND"
		}
		_ = json.NewEncoder(req.Stderr).Encode(struct {
			Status  string `json:"status"`
			Code    string `json:"code"`
			Message string `json:"message"`
		}{"ERROR", code, relativeError("inspect "+filepath.Base(path), err).Error()})
		return exitFail
	}
	if err := json.NewEncoder(req.Stdout).Encode(out); err != nil {
		fmt.Fprintln(req.Stderr, err)
		return exitFail
	}
	if out.Status != sstable.StatusValid {
		return exitFail
	}
	return exitOK
}

// resolveSSTableTarget maps the target to a path. It returns exitUsage
// for a target that cannot name a table; a missing file is reported by
// the open that follows.
func resolveSSTableTarget(dataDir, target string) (string, int) {
	if id, err := strconv.ParseInt(target, 10, 64); err == nil {
		if id < 1 {
			return "", exitUsage
		}
		return filepath.Join(dataDir, "lsm", "sst", sstable.TableFileName(id)), exitOK
	}
	if filepath.IsAbs(target) {
		return target, exitOK
	}
	if strings.ContainsRune(target, filepath.Separator) {
		return filepath.Join(dataDir, target), exitOK
	}
	if _, ok := sstable.ParseTableFileName(target); !ok {
		return "", exitUsage
	}
	for _, dir := range []string{"sst", "tmp"} {
		p := filepath.Join(dataDir, "lsm", dir, target)
		if _, err := os.Lstat(p); err == nil {
			return p, exitOK
		}
	}
	return filepath.Join(dataDir, "lsm", "sst", target), exitOK
}

// expectedTableSize returns the manifest's sizeBytes for file, 0 when the
// manifest cannot be loaded or does not reference it. Loading is read-only.
func expectedTableSize(dataDir, file string) int64 {
	m, err := manifest.Load(dataDir)
	if err != nil {
		return 0
	}
	for _, t := range m.SSTables {
		if t.File == file {
			return t.SizeBytes
		}
	}
	return 0
}

// manifestTableValidatorFor returns the validator inspect manifest uses
// for the references of m: the full streaming validation of startup, with
// each file checked against its own manifest entry. It reads version 1,
// the standalone table; an inspect manifest of a partition engine (CP2,
// Mita) passes sstable.Replicated instead.
func manifestTableValidatorFor(m manifest.Manifest) manifest.TableValidator {
	return manifestTableValidatorFormat(m, sstable.Standalone)
}

// manifestTableValidatorFormat is manifestTableValidatorFor for tables of
// the given format.
func manifestTableValidatorFormat(m manifest.Manifest, format sstable.Format) manifest.TableValidator {
	return func(path string) (manifest.Table, error) {
		var expected int64
		for _, t := range m.SSTables {
			if t.File == filepath.Base(path) {
				expected = t.SizeBytes
				break
			}
		}
		meta, err := format.Validate(path, expected, nil)
		if err != nil {
			return manifest.Table{}, err
		}
		return manifest.Table{
			TableID: meta.TableID, File: meta.File, MinKey: meta.MinKey, MaxKey: meta.MaxKey,
			MinSequence: meta.MinSequence, MaxSequence: meta.MaxSequence, EntryCount: meta.EntryCount, SizeBytes: meta.SizeBytes,
		}, nil
	}
}
