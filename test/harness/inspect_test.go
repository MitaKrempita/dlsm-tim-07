//go:build unix

package harness

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInspectConfiguredBinaryAndArtifacts(t *testing.T) {
	c := newTestCase(t, "CP1-TST-INSPECT")
	s, err := c.Subcase("offline")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "inspector")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\"\nprintf 'corrupt\\n' >&2\nexit 7\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	c.cfg.DlsmBinary = bin
	r, err := c.Inspect(context.Background(), s, "sstable", "123")
	if err != nil || r.ExitCode != 7 || r.Stderr != "corrupt\n" || !strings.Contains(r.Stdout, "--data-dir="+s.DataDir+"\n123\n") {
		t.Fatalf("result %+v, error %v", r, err)
	}
	if len(c.ArtifactPaths()) != 2 {
		t.Fatalf("artifacts: %v", c.ArtifactPaths())
	}
	release := markBusy(s.DataDir)
	defer release()
	if _, err := c.Inspect(context.Background(), s, "manifest", ""); !errors.Is(err, ErrDirBusy) {
		t.Fatalf("busy: %v", err)
	}
}
