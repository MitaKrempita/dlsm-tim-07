package harness

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// Two cleanups of the same case may write its trace at the same time (a
// scenario calls Case.Cleanup and the runner does too after the budget).
// Every write must succeed, no temporary file may stay behind, and the
// file must hold the trace as of the last write.
func TestTraceConcurrentWriteFile(t *testing.T) {
	const writers, steps = 32, 4
	tr := NewTrace("CP1-WAL-005", 12345, "run-1")
	dir := t.TempDir()
	path := filepath.Join(dir, "trace.json")

	var wg sync.WaitGroup
	errs := make(chan error, writers*steps)
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range steps {
				tr.Note("main", fmt.Sprintf("writer %d step %d", w, i))
				if err := tr.WriteFile(path); err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent WriteFile: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc TraceFile
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("trace.json is not one JSON document: %v", err)
	}
	if len(doc.Events) != writers*steps {
		t.Fatalf("trace.json has %d events, want %d (an older snapshot replaced a newer one)", len(doc.Events), writers*steps)
	}
	assertOnlyEntry(t, dir, "trace.json")
}

// WriteJSONFile is the one atomic JSON writer of the harness and the
// runner report: concurrent writers of one path do not collide.
func TestWriteJSONFileConcurrent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sub")
	path := filepath.Join(dir, "doc.json")
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- WriteJSONFile(path, map[string]int{"writer": i})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]int
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("not one JSON document: %v: %s", err, data)
	}
	if w, ok := doc["writer"]; !ok || (w != 0 && w != 1) {
		t.Fatalf("doc = %v", doc)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("mode %v, want 0644", info.Mode().Perm())
	}
	assertOnlyEntry(t, dir, "doc.json")
}

func assertOnlyEntry(t *testing.T, dir, name string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != name {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("directory holds %v, want only %s", names, name)
	}
}
