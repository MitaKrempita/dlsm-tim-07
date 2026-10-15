package manifest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"dlsm/internal/fsio"
	"dlsm/internal/stats"
)

type PublicationError struct {
	Renamed bool
	Err     error
}

func (e *PublicationError) Error() string {
	return fmt.Sprintf("manifest publication (renamed=%t): %v", e.Renamed, e.Err)
}
func (e *PublicationError) Unwrap() error { return e.Err }

// Publish requires serialized callers; they validate references and publish the runtime view after success.
func Publish(ctx context.Context, dataDir string, candidate Manifest, counters *stats.Counters) error {
	if counters == nil {
		return errors.New("manifest: counters are required")
	}
	if err := Validate(candidate); err != nil {
		return err
	}
	data, err := json.Marshal(candidate)
	if err != nil {
		return err
	}
	lsmDir := filepath.Join(dataDir, "lsm")
	tmpDir := filepath.Join(lsmDir, "tmp")
	for _, dir := range []string{lsmDir, tmpDir} {
		if err := checkDirectory(dir); err != nil {
			return &PublicationError{Err: err}
		}
	}
	tmpPath := filepath.Join(tmpDir, TempManifestFileName(candidate.ManifestGeneration))
	if info, err := os.Lstat(tmpPath); err == nil && !info.Mode().IsRegular() {
		return &PublicationError{Err: &os.PathError{Op: "remove", Path: tmpPath, Err: errors.New("temporary manifest is not a regular file")}}
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return &PublicationError{Err: err}
	}
	if err := fsio.Remove(ctx, tmpPath, ""); err == nil {
		counters.Inc(stats.TemporaryFilesRemoved)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return &PublicationError{Err: err}
	}
	f, err := fsio.CreateExclusive(tmpPath)
	if err != nil {
		return &PublicationError{Err: err}
	}
	if _, err := fsio.WriteFull(ctx, f, data, ""); err != nil {
		return &PublicationError{Err: errors.Join(err, f.Close())}
	}
	if err := fsio.Sync(ctx, f, ""); err != nil {
		return &PublicationError{Err: errors.Join(err, f.Close())}
	}
	if err := f.Close(); err != nil {
		return &PublicationError{Err: err}
	}
	if err := fsio.RenameReplace(ctx, tmpPath, filepath.Join(lsmDir, "MANIFEST.json"), "manifest.after-temp-sync.before-rename"); err != nil {
		return &PublicationError{Err: err}
	}
	if err := fsio.SyncDir(ctx, lsmDir, "manifest.after-rename.before-directory-sync"); err != nil {
		return &PublicationError{Renamed: true, Err: err}
	}
	return nil
}
