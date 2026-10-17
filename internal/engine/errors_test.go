// Owner: Boki.
//
// errors_test.go checks that the error types work without a cause: an
// error built for a corruption the engine found itself has no Err.

package engine_test

import (
	"errors"
	"testing"

	"dlsm/internal/engine"
)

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
