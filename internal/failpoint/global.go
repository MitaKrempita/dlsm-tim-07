// Owner: Fića.
//
// global.go is the process-wide default registry. CLAUDE.md §1 allows it:
// the failpoint registry and the fsio hook are the only process-global
// state. cmd/dlsm builds the registry once at startup, before recovery,
// installs it with SetDefault and passes Hit to fsio.SetHook. Tests build
// their own registries with New.

package failpoint

import (
	"context"
	"sync/atomic"
)

var defaultRegistry atomic.Pointer[Registry]

// SetDefault installs r as the process registry; nil removes it.
func SetDefault(r *Registry) { defaultRegistry.Store(r) }

// Default returns the process registry, or nil before SetDefault.
func Default() *Registry { return defaultRegistry.Load() }

// Hit is the hook for every failpoint in the production flow. It has the
// type of fsio.Hook. Before SetDefault, outside TEST_MODE or with no rule
// armed it has no effect.
func Hit(ctx context.Context, name string) error {
	return defaultRegistry.Load().Hit(ctx, name)
}

// RecordPrefix asks the process registry whether this frame triggers
// wal.after-record-prefix; see Registry.RecordPrefix.
func RecordPrefix(ctx context.Context, frameLength int) (context.Context, int, bool) {
	return defaultRegistry.Load().RecordPrefix(ctx, frameLength)
}
