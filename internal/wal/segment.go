// Owner: Paja.
//
// segment.go creates new WAL segments and computes where the WAL ID
// allocator starts (spec §16.1). A segment is published like any durable
// file: the header goes to lsm/tmp/wal-<id>.log.tmp, the file is synced,
// renamed to lsm/wal/wal-<id>.log without replacing anything, and wal/ is
// synced. Only then may the engine bind the segment to a MemTable or
// append a mutation. First initialization, recovery step 12 (Boki) and
// rotation (rotate.go) all use CreateSegment. Creating a segment is not a
// mutation append, so it touches no WAL counter (DESIGN.md, "WAL
// brojači").

package wal

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	"dlsm/internal/fsio"
)

// ErrSegmentIDExhausted: the greatest WAL ID on disk is 2^63-1, so no new
// segment can get a larger one. IDs are never reused.
var ErrSegmentIDExhausted = errors.New("wal: segment IDs exhausted")

const tempSuffix = ".tmp"

// TempSegmentFileName returns "wal-<20 digits>.log.tmp", the name a new
// segment has in lsm/tmp/ before it is renamed into wal/ (FORMAT.md).
func TempSegmentFileName(walSegmentID int64) string {
	return SegmentFileName(walSegmentID) + tempSuffix
}

// ParseTempSegmentFileName is ParseSegmentFileName for the temporary name.
func ParseTempSegmentFileName(name string) (walSegmentID int64, ok bool) {
	final, found := strings.CutSuffix(name, tempSuffix)
	if !found {
		return 0, false
	}
	return ParseSegmentFileName(final)
}

// NextSegmentID returns max(1, 1 + the greatest syntactically valid WAL
// ID in walDir or tmpDir) (spec §16.1). Recovery calls it before it
// deletes temporary files (§21.1 step 5), so an ID that a crash left
// only in tmp/ is never handed out again. A name counts in either
// directory and in either form, final or temporary: a larger start is
// always safe because gaps between IDs are allowed. Other names are
// ignored here; recovery classifies them.
func NextSegmentID(walDir, tmpDir string) (int64, error) {
	var greatest int64
	for _, dir := range []string{walDir, tmpDir} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return 0, err
		}
		for _, e := range entries {
			walSegmentID, ok := ParseSegmentFileName(e.Name())
			if !ok {
				walSegmentID, ok = ParseTempSegmentFileName(e.Name())
			}
			if ok && walSegmentID > greatest {
				greatest = walSegmentID
			}
		}
	}
	if greatest == math.MaxInt64 {
		return 0, ErrSegmentIDExhausted
	}
	return greatest + 1, nil
}

// CreateSegment publishes a new, empty segment walSegmentID under lsmDir
// and returns it open for writing, positioned right after the header.
// The steps are the four of every durable publication, in this order:
// write the whole header to tmp/, sync the file, rename into wal/ (an
// existing final segment is an error, never overwritten), sync wal/.
//
// On any error no segment is returned and nothing is retried: a failed
// sync is final (CLAUDE.md §10-A7), and the caller decides the outcome
// (rotation and recovery go to FAILED). A temporary file may remain; the
// next recovery removes it. A final segment may remain only if the error
// was the wal/ sync; it is empty, and recovery retires it.
//
// No failpoint guards these steps. rotation.after-new-wal-sync.before-switch
// runs in rotate.go after this returns.
func CreateSegment(ctx context.Context, lsmDir string, walSegmentID int64) (*os.File, error) {
	if walSegmentID < 1 {
		return nil, fmt.Errorf("wal: invalid segment id %d", walSegmentID)
	}
	tmpPath := filepath.Join(lsmDir, "tmp", TempSegmentFileName(walSegmentID))
	walDir := filepath.Join(lsmDir, "wal")
	finalPath := filepath.Join(walDir, SegmentFileName(walSegmentID))

	f, err := fsio.CreateExclusive(tmpPath)
	if err != nil {
		return nil, err
	}
	if err := publishSegment(ctx, f, tmpPath, walDir, finalPath, walSegmentID); err != nil {
		// The segment is abandoned; a Close error adds nothing the
		// caller can act on.
		f.Close()
		return nil, err
	}
	return f, nil
}

func publishSegment(ctx context.Context, f *os.File, tmpPath, walDir, finalPath string, walSegmentID int64) error {
	if _, err := fsio.WriteFull(ctx, f, EncodeHeader(walSegmentID), ""); err != nil {
		return err
	}
	if err := fsio.Sync(ctx, f, ""); err != nil {
		return err
	}
	if err := fsio.RenameNoReplace(ctx, tmpPath, finalPath, ""); err != nil {
		return err
	}
	return fsio.SyncDir(ctx, walDir, "")
}
