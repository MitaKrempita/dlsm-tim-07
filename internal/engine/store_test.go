// Owner: Boki.
//
// store_test.go checks that *Engine satisfies httpapi.Store and that both
// packages name the lifecycle values alike. It lives in a test file of the
// external test package, so the production engine never imports httpapi or
// net/http (CLAUDE.md §1).

package engine_test

import (
	"testing"

	"dlsm/internal/engine"
	"dlsm/internal/httpapi"
)

var _ httpapi.Store = (*engine.Engine)(nil)

// TestLifecycleNamesMatchHTTPAPI: the API layer compares Store.Lifecycle()
// with its own constants, so a difference would answer 503 in READY.
func TestLifecycleNamesMatchHTTPAPI(t *testing.T) {
	for _, c := range []struct{ engine, httpapi string }{
		{engine.LifecycleRecovering, httpapi.LifecycleRecovering},
		{engine.LifecycleReady, httpapi.LifecycleReady},
		{engine.LifecycleFailed, httpapi.LifecycleFailed},
	} {
		if c.engine != c.httpapi {
			t.Errorf("engine lifecycle %q != httpapi %q", c.engine, c.httpapi)
		}
	}
}
