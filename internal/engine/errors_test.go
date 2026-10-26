// Owner: Boki.
//
// errors_test.go checks that the error types work without a cause: an
// error built for a corruption the engine found itself has no Err. It also
// pins the fatal categories: tests compare them, so a name never changes
// (CLAUDE.md §10-G13, DESIGN.md "Oporavak i politika oštećenja").

package engine_test

import (
	"errors"
	"testing"

	"dlsm/internal/engine"
	"dlsm/internal/manifest"
	"dlsm/internal/wal"
)

func TestCategoryNames(t *testing.T) {
	for got, want := range map[string]string{
		engine.CategoryWALFrame:              "WAL_FRAME",
		engine.CategoryWALLengthGuard:        "WAL_LENGTH_GUARD",
		engine.CategoryChecksum:              "CHECKSUM",
		engine.CategoryWALSequenceOrder:      "WAL_SEQUENCE_ORDER",
		engine.CategoryManifestInvalid:       "MANIFEST_INVALID",
		engine.CategoryReferencedFileMissing: "REFERENCED_FILE_MISSING",
		engine.CategoryManifestTableMismatch: "MANIFEST_TABLE_MISMATCH",
		engine.CategoryDataBlock:             "DATA_BLOCK",
		engine.CategoryIndex:                 "INDEX",
		engine.CategoryBloom:                 "BLOOM",
		engine.CategoryFooter:                "FOOTER",
		engine.CategoryTruncatedRegion:       "TRUNCATED_REGION",
		engine.CategoryNodeIdentity:          "NODE_IDENTITY",
		engine.CategoryLayoutIncomplete:      "LAYOUT_INCOMPLETE",
		engine.CategoryRangeExhausted:        "RANGE_EXHAUSTED",
	} {
		if got != want {
			t.Errorf("category = %q, want %q", got, want)
		}
	}
}

// TestCategoriesDistinct: two causes never share a category by accident,
// and no category reuses a PI §18.7 code that lastFatalError carries for an
// uncategorized cause.
func TestCategoriesDistinct(t *testing.T) {
	seen := map[string]bool{"STORAGE_IO": true, "INTERNAL_ERROR": true}
	for _, c := range []string{
		engine.CategoryWALFrame, engine.CategoryWALLengthGuard, engine.CategoryChecksum,
		engine.CategoryWALSequenceOrder, engine.CategoryManifestInvalid,
		engine.CategoryReferencedFileMissing, engine.CategoryManifestTableMismatch,
		engine.CategoryDataBlock, engine.CategoryIndex, engine.CategoryBloom,
		engine.CategoryFooter, engine.CategoryTruncatedRegion, engine.CategoryNodeIdentity,
		engine.CategoryLayoutIncomplete, engine.CategoryRangeExhausted,
	} {
		if seen[c] {
			t.Errorf("category %q is used twice", c)
		}
		seen[c] = true
	}
}

// TestCategoriesMatchPackages: wal and manifest cannot import engine, so
// they define the same names; lastFatalError takes theirs via Category().
func TestCategoriesMatchPackages(t *testing.T) {
	for _, c := range []struct{ engine, pkg string }{
		{engine.CategoryWALFrame, wal.CategoryWALFrame},
		{engine.CategoryWALLengthGuard, wal.CategoryWALLengthGuard},
		{engine.CategoryChecksum, wal.CategoryChecksum},
		{engine.CategoryWALSequenceOrder, wal.CategoryWALSequenceOrder},
		{engine.CategoryManifestInvalid, manifest.ManifestInvalid},
		{engine.CategoryReferencedFileMissing, manifest.ReferencedFileMissing},
		{engine.CategoryManifestTableMismatch, manifest.ManifestTableMismatch},
	} {
		if c.engine != c.pkg {
			t.Errorf("engine category %q, package category %q", c.engine, c.pkg)
		}
	}
}

func TestErrorsWithoutCause(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{&engine.StorageIOError{Op: "sstable.read-block"}, "engine: sstable.read-block"},
		{&engine.FatalError{Code: engine.CategoryChecksum, Message: "wal-00000000000000000002.log offset 55"},
			"engine: CHECKSUM: wal-00000000000000000002.log offset 55"},
	} {
		if got := c.err.Error(); got != c.want {
			t.Errorf("Error() = %q, want %q", got, c.want)
		}
		if u := errors.Unwrap(c.err); u != nil {
			t.Errorf("Unwrap(%q) = %v, want nil", c.want, u)
		}
	}
}
