// Owner: Boki.
//
// deps_test.go checks the independence of the oracle (CLAUDE.md §0.9;
// spec §28.3): the model depends, directly or transitively, on none of the
// production storage packages. It asks the go command for the dependency
// graph of the production package, so the test binary's own imports do
// not count.

package model_test

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestModelDependsOnNoStorage(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go command not found: %v", err)
	}
	const root = "dlsm/test/model"
	out, err := exec.Command(goBin, "list", "-deps", root).Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	deps := strings.Fields(string(out))
	if !slices.Contains(deps, root) {
		t.Fatalf("go list -deps output lacks %s, cannot judge it:\n%s", root, out)
	}
	for _, pkg := range []string{"record", "engine", "wal", "sstable", "manifest", "memtable"} {
		if forbidden := "dlsm/internal/" + pkg; slices.Contains(deps, forbidden) {
			t.Errorf("%s depends on %s (CLAUDE.md §0.9)", root, forbidden)
		}
	}
}
