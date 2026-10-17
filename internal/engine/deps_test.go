// Owner: Boki.
//
// deps_test.go checks the reuse boundary of CLAUDE.md §1: the engine core
// knows nothing of HTTP. It asks the go command for the dependency graph
// of the production packages, so the test binary's own imports (httpapi in
// store_test.go) do not count.

package engine_test

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestCoreImportsNoHTTP(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go command not found: %v", err)
	}
	roots := []string{"dlsm/internal/engine", "dlsm/internal/record"}
	out, err := exec.Command(goBin, append([]string{"list", "-deps"}, roots...)...).Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	deps := strings.Fields(string(out))
	for _, root := range roots {
		if !slices.Contains(deps, root) {
			t.Fatalf("go list -deps output lacks %s, cannot judge it:\n%s", root, out)
		}
	}
	for _, forbidden := range []string{"net/http", "dlsm/internal/httpapi"} {
		if slices.Contains(deps, forbidden) {
			t.Errorf("%v depend on %s (CLAUDE.md §1)", roots, forbidden)
		}
	}
}
