package scenarios

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestOracleImportsNoProductionStorage keeps the scenarios' oracles
// independent of the code they test (CLAUDE.md §0.9; spec §28.3): no file
// of this package imports the engine or its storage packages. Only
// internal/failpoint (catalog names, CrashExitCode) is allowed.
func TestOracleImportsNoProductionStorage(t *testing.T) {
	forbidden := []string{"engine", "wal", "memtable", "sstable", "manifest", "record", "fsio"}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			rest, ok := strings.CutPrefix(path, "dlsm/internal/")
			if !ok {
				continue
			}
			pkg, _, _ := strings.Cut(rest, "/")
			for _, bad := range forbidden {
				if pkg == bad {
					t.Errorf("%s imports %s", name, path)
				}
			}
		}
	}
}
