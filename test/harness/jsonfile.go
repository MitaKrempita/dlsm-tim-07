// Owner: Fića.
//
// jsonfile.go is the one atomic JSON writer of the test tooling: the
// trace (trace.json) and the runner report (reports/checkpoint-1-<seed>.json)
// both go through it, so a reader never sees half a document.

package harness

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// WriteJSONFile writes v as indented JSON to path: the bytes go to a new
// temporary file with a unique name in the same directory, which is then
// renamed over path. Concurrent writers of one path never share a
// temporary file, so each rename publishes one whole document; which one
// stays is the caller's to order (Trace.WriteFile serializes its writes).
// The temporary file is removed when any step fails.
func WriteJSONFile(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("directory: %w", err)
	}
	f, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary file: %w", err)
	}
	tmp := f.Name()
	published := false
	defer func() {
		if !published {
			os.Remove(tmp)
		}
	}()
	if _, err := f.Write(append(data, '\n')); err != nil {
		f.Close()
		return fmt.Errorf("write: %w", err)
	}
	// CreateTemp makes the file 0600; keep the mode the files always had.
	if err := f.Chmod(0o644); err != nil {
		f.Close()
		return fmt.Errorf("chmod: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	published = true
	return nil
}
