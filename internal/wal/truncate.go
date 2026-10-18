// Owner: Paja.
//
// truncate.go removes a torn tail: the incomplete final frame a crash
// during append can leave behind (spec §16.4, §21 step 9). It cuts the
// segment back to the end of the last valid frame and syncs it. It only
// accepts a TORN_TAIL scan result for the same file at the same size, so
// a CORRUPT segment or a stale scan can never be truncated by mistake.
// Recovery counts walTornTailsTruncated and runs the
// recovery.after-wal-tail-truncate hook after this returns.

package wal

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"dlsm/internal/fsio"
)

var (
	// ErrNotTornTail: only a TORN_TAIL segment may be truncated.
	ErrNotTornTail = errors.New("wal: segment is not a torn tail")
	// ErrScanMismatch: the scan result does not describe this file as it
	// is now, so its ValidEnd cannot be trusted.
	ErrScanMismatch = errors.New("wal: scan result does not match segment file")
)

// TruncateTail cuts the segment at path to res.ValidEnd and syncs it.
// res must be the TORN_TAIL result of scanning this file, and the file
// must still have the size the scan saw. After it returns nil, a new scan
// of the file is VALID, so running recovery again truncates nothing.
func TruncateTail(ctx context.Context, path string, res ScanResult) error {
	if res.Status != StatusTornTail {
		return ErrNotTornTail
	}
	walSegmentID, ok := ParseSegmentFileName(filepath.Base(path))
	if !ok || walSegmentID != res.WalSegmentID ||
		res.ValidEnd < HeaderSize || res.ValidEnd >= res.FileSize {
		return ErrScanMismatch
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	if st.Size() != res.FileSize {
		f.Close()
		return ErrScanMismatch
	}
	if err := fsio.Truncate(ctx, f, res.ValidEnd, ""); err != nil {
		f.Close()
		return err
	}
	if err := fsio.Sync(ctx, f, ""); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
