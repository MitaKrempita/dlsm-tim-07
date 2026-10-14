// Owner: Fića.
//
// snapshot.go keeps the data of a failed case for review. Cleanup removes
// the case work directory, and ./dbctl test then removes the whole per-run
// volume, so without a copy a failure could not be looked at with the
// inspector (CLAUDE.md §6, "Izveštaj"; docs/tim/fica.md, item 7). For a
// case marked failed (or whose cleanup already failed), Cleanup first
// writes, once all processes have exited:
//
//	<artifact dir>/data-snapshot.json   every file of the work directory
//	                                    with its size and SHA-256
//	<artifact dir>/data-snapshot/...    a copy of the work directory
//
// The copy is bounded by CaseConfig.MaxSnapshotBytes (default 64 MiB): a
// file that would exceed the bound is listed and hashed but not copied
// ("copied": false), and smaller files after it are still copied. Paths in
// the index are relative to the case work directory, with "/". A case that
// created no subcase has no data, and nothing is written for it.

package harness

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
)

// DefaultMaxSnapshotBytes bounds the data copied for one failed case.
const DefaultMaxSnapshotBytes int64 = 64 << 20

// SnapshotIndexSchemaVersion is the version of the data-snapshot.json layout.
const SnapshotIndexSchemaVersion = 1

// SnapshotIndex is data-snapshot.json.
type SnapshotIndex struct {
	SchemaVersion int            `json:"schemaVersion"`
	CaseID        string         `json:"caseId"`
	Seed          string         `json:"seed"`
	RunID         string         `json:"runId"`
	Source        string         `json:"source"` // the case work directory
	LimitBytes    int64          `json:"limitBytes"`
	CopiedBytes   int64          `json:"copiedBytes"`
	SkippedFiles  int            `json:"skippedFiles"`
	Files         []SnapshotFile `json:"files"`
}

// SnapshotFile is one entry of the work directory other than a directory.
type SnapshotFile struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256,omitempty"`
	Copied bool   `json:"copied"`
	// Mode is set for an entry that is not a regular file; it is not copied.
	Mode string `json:"mode,omitempty"`
}

// SnapshotDir returns where a failed case's work directory is copied.
func (c *Case) SnapshotDir() string { return filepath.Join(c.artifactDir, "data-snapshot") }

// SnapshotIndexPath returns where the file list of a failed case is written.
func (c *Case) SnapshotIndexPath() string {
	return filepath.Join(c.artifactDir, "data-snapshot.json")
}

// MarkFailed tells Cleanup to save the case's data before removing it.
func (c *Case) MarkFailed() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failed = true
}

// saveWorkDir copies the stopped work directory into the artifact
// directory and writes the index. Both are listed in ArtifactPaths.
func (c *Case) saveWorkDir() error {
	limit := c.cfg.MaxSnapshotBytes
	if limit <= 0 {
		limit = DefaultMaxSnapshotBytes
	}
	idx := SnapshotIndex{
		SchemaVersion: SnapshotIndexSchemaVersion,
		CaseID:        c.cfg.CaseID,
		Seed:          strconv.FormatUint(c.cfg.Seed, 10),
		RunID:         c.cfg.RunID,
		Source:        c.workDir,
		LimitBytes:    limit,
		Files:         []SnapshotFile{},
	}
	entries, err := os.ReadDir(c.workDir)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil // no subcase was created: there is no data to keep
	}
	dst := c.SnapshotDir()
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	c.addArtifact(dst)
	// WalkDir visits entries in lexical order, so the index is deterministic.
	walkErr := filepath.WalkDir(c.workDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(c.workDir, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		f := SnapshotFile{Path: filepath.ToSlash(rel), Size: info.Size()}
		if !info.Mode().IsRegular() {
			f.Mode = info.Mode().String()
			idx.SkippedFiles++
			idx.Files = append(idx.Files, f)
			return nil
		}
		f.Copied = idx.CopiedBytes+info.Size() <= limit
		if !f.Copied {
			target = ""
			idx.SkippedFiles++
		}
		n, sum, err := hashCopy(path, target)
		if err != nil {
			return err
		}
		f.Size, f.SHA256 = n, sum
		if f.Copied {
			idx.CopiedBytes += n
		}
		idx.Files = append(idx.Files, f)
		return nil
	})
	data, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(c.SnapshotIndexPath(), append(data, '\n'), 0o644); err != nil {
		return err
	}
	c.addArtifact(c.SnapshotIndexPath())
	c.Trace.Note("", fmt.Sprintf("data saved: %d files, %d bytes copied, %d not copied (limit %d bytes)",
		len(idx.Files), idx.CopiedBytes, idx.SkippedFiles, limit))
	return walkErr
}

// hashCopy returns the length and SHA-256 of src and, unless dst is "",
// copies it to dst, which must not exist.
func hashCopy(src, dst string) (int64, string, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, "", err
	}
	defer in.Close()
	h := sha256.New()
	var w io.Writer = h
	var out *os.File
	if dst != "" {
		out, err = os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return 0, "", err
		}
		w = io.MultiWriter(h, out)
	}
	n, err := io.Copy(w, in)
	if out != nil {
		if cerr := out.Close(); err == nil {
			err = cerr
		}
	}
	return n, hex.EncodeToString(h.Sum(nil)), err
}
