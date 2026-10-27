//go:build unix

package harness

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// inspectCase returns a case whose inspector binary is a shell script with
// the given body, and its first subcase.
func inspectCase(t *testing.T, body string) (*Case, *Subcase) {
	t.Helper()
	c := newTestCase(t, "CP1-TST-INSPECT")
	s, err := c.Subcase("offline")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "inspector")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	c.cfg.DlsmBinary = bin
	return c, s
}

// The argument order is the dispatcher's contract (DESIGN.md, "dlsm
// inspect"): kind, then flags, then the target, which only sstable has.
func TestInspectArgumentOrder(t *testing.T) {
	c, s := inspectCase(t, "exit 0\n")
	for _, tc := range []struct{ kind, target string }{{"manifest", ""}, {"wal", ""}, {"sstable", "sst-00000000000000000001.sst"}} {
		r, err := c.Inspect(context.Background(), s, tc.kind, tc.target)
		if err != nil || r.ExitCode != 0 {
			t.Fatalf("%s: %+v, %v", tc.kind, r, err)
		}
		want := []string{"inspect", tc.kind, "--data-dir=" + s.DataDir}
		if tc.target != "" {
			want = append(want, tc.target)
		}
		if !slices.Equal(r.Arguments, want) {
			t.Errorf("%s: arguments %v, want %v", tc.kind, r.Arguments, want)
		}
	}
}

func TestInspectRejectsInvalidKindOrTarget(t *testing.T) {
	c, s := inspectCase(t, "exit 0\n")
	before := len(c.ArtifactPaths())
	for _, tc := range []struct{ kind, target string }{
		{"unknown", ""}, {"", ""}, {"sstable", ""}, {"manifest", "1"}, {"wal", "1"},
	} {
		if _, err := c.Inspect(context.Background(), s, tc.kind, tc.target); err == nil {
			t.Errorf("kind %q target %q accepted", tc.kind, tc.target)
		}
	}
	if got := len(c.ArtifactPaths()); got != before {
		t.Errorf("rejected calls left %d artifacts", got-before)
	}
}

func TestInspectRefusesForeignSubcaseAndClosedCase(t *testing.T) {
	c, s := inspectCase(t, "exit 0\n")
	other := newTestCase(t, "CP1-TST-INSPECT-2")
	foreign, err := other.Subcase("offline")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Inspect(context.Background(), foreign, "manifest", ""); err == nil {
		t.Error("subcase of another case accepted")
	}
	if _, err := c.Inspect(context.Background(), nil, "manifest", ""); err == nil {
		t.Error("nil subcase accepted")
	}
	if err := c.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Inspect(context.Background(), s, "manifest", ""); !errors.Is(err, ErrCaseClosed) {
		t.Fatalf("closed case: %v", err)
	}
}

// An inspector that does not finish is killed when the deadline of ctx
// passes, and the call returns the deadline error, not an exit code.
func TestInspectDeadlineKillsInspector(t *testing.T) {
	c, s := inspectCase(t, "exec sleep 30\n")
	before := len(c.ArtifactPaths())
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	r, err := c.Inspect(ctx, s, "wal", "")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("result %+v, error %v", r, err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("inspector was not stopped by the deadline: %v", d)
	}
	if r.ExitCode != -1 {
		t.Errorf("a killed inspector has no exit code, got %d", r.ExitCode)
	}
	if got := len(c.ArtifactPaths()); got != before+1 {
		t.Errorf("artifacts: %d new, want 1", got-before)
	}
}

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
