// Owner: Boki.
//
// engine.go is the engine's public surface: Config, New, Recover, Close and
// the methods the public API calls. They satisfy httpapi.Store
// structurally, so this package never imports httpapi or net/http
// (CLAUDE.md §1). Put and Delete share one mutation path (mutate.go,
// Paja); Get and Scan delegate to read.go and scan.go (Dimi). Only the
// signatures are agreed so far (task 0); every body is a stub.

package engine

import (
	"context"
	"log/slog"

	"dlsm/internal/stats"
)

// DefaultMemtableMaxBytes is the spec default for MEMTABLE_MAX_BYTES
// (§10). cmd/dlsm uses it when the variable is unset; the engine never
// reads the environment.
const DefaultMemtableMaxBytes = 1 << 20

// Lifecycle values reported by Engine.Lifecycle (spec §22, PI §20.1); the
// same strings as in httpapi. SERVING and BACKPRESSURED are both READY.
const (
	LifecycleRecovering = "RECOVERING"
	LifecycleReady      = "READY"
	LifecycleFailed     = "FAILED"
)

// Config is everything one engine instance needs (spec §2.1, CLAUDE.md
// §1). cmd/dlsm builds it from flags and environment; a later storage node
// builds one per partition replica, each with its own DataDir, Stats and
// Logger.
type Config struct {
	// DataDir is the root of this instance's state (LOCK, node.json,
	// lsm/). Absolute path; it may not exist yet (first initialization,
	// §14.2).
	DataDir string
	// NodeID must equal node.json nodeId once that file exists (§14.1).
	NodeID string
	// MemtableMaxBytes is the rotation threshold in logical bytes (§10),
	// > 0.
	MemtableMaxBytes int64
	// Stats receives the §24 counters of this instance. Required.
	Stats *stats.Counters
	// Logger receives this instance's events (DESIGN.md "Logovi").
	// Required, like Stats: New rejects nil instead of falling back to a
	// silent default logger, so no instance logs without its nodeId.
	Logger *slog.Logger
}

// Engine is one local LSM engine over one data directory. Locks, view,
// lifecycle, nextSequence, ID allocators and the LOCK file handle are
// fields of the instance, never package variables. It must not be copied.
type Engine struct {
	// Fields come with task 3.
}

// New validates cfg and returns an engine in lifecycle RECOVERING. It
// touches no file: not LOCK, not DataDir. An invalid cfg returns a
// *ConfigError and no engine; that is a startup error of the process, not
// lifecycle FAILED.
//
// It rejects an empty or relative DataDir, an empty NodeID,
// MemtableMaxBytes <= 0, a nil Stats and a nil Logger.
func New(cfg Config) (*Engine, error) {
	return nil, errNotImplemented
}

// Recover runs startup recovery (spec §21.1, steps 1-15), including first
// initialization (§14.2), exactly once. A second call returns an error and
// changes nothing.
//
// The production factory openEngine in cmd/dlsm is New followed by
// Recover, and both ports see httpapi.PendingEngine until it returns, so
// the engine's own status is not read during recovery. A bootstrap PAUSE
// on a recovery.* hook is observed and released through the failpoint
// registry, not through this status (§26.3).
//
// nil: lifecycle READY (engineMode SERVING); a recovered immutable
// MemTable, if any, is already queued for flush (CLAUDE.md §11).
// LOCK held by another process: an error matching ErrLockHeld; no file was
// touched. The factory returns it as its error and serve exits non-zero
// (CLAUDE.md §11, §10-G12).
// Corruption or storage I/O failure: a *FatalError; lifecycle is FAILED
// with lastFatalError set. The factory returns the live engine without an
// error, so the process stays alive in FAILED (CLAUDE.md §10-G8).
// ctx cancelled: ctx.Err(); lifecycle stays RECOVERING, never READY.
//
// ctx carries failpoint attributes to every recovery.* and fsio hook (a
// later storage node adds the partition with failpoint.WithPartitionID).
// serve cancels it on shutdown. Recover checks it only between steps:
// every step survives a crash and a rerun (CLAUDE.md §10-G7), so stopping
// there leaves nothing the next start cannot recover.
//
// The factory contract is aligned with Fića's proposal (cmd/dlsm/engine.go)
// and waits for confirmation in the PR.
func (e *Engine) Recover(ctx context.Context) error {
	return errNotImplemented
}

// Close stops the maintenance worker and releases LOCK (spec §3: graceful
// shutdown must work, but durability never depends on it).
func (e *Engine) Close() error {
	return errNotImplemented
}

// Lifecycle returns RECOVERING, READY or FAILED from the atomically
// published status snapshot. It never takes engineLock (CLAUDE.md
// §10-H3), so a PAUSE inside a critical section cannot block it.
func (e *Engine) Lifecycle() string {
	panic("engine: Lifecycle not implemented (task 3)")
}

// Put durably writes key=value (spec §9). It returns nil only after the
// whole WAL frame was synced and applied to the active MemTable (I1, I2).
// ctx is checked only before a sequence is assigned and while waiting on
// backpressure (CLAUDE.md §10-B9, C5); such an error wraps ctx.Err(). key
// and value are copied before they are kept (CLAUDE.md §10-A18).
//
// Errors: *StorageIOError when this request hit the I/O failure (the
// engine is then FAILED); *NotReadyError when the engine is not READY or
// became FAILED while the request waited; a ctx error; ErrInvalidArgument
// for a key or value the API layer should have rejected (no state is
// touched, CLAUDE.md §10-B1).
func (e *Engine) Put(ctx context.Context, key, value []byte) error {
	return errNotImplemented
}

// Delete writes a tombstone for key (spec §4). It is a full mutation also
// when key is absent or already deleted (API-002). Errors as Put.
func (e *Engine) Delete(ctx context.Context, key []byte) error {
	return errNotImplemented
}

// Get returns the newest version of key over the active and immutable
// MemTables and every published SSTable (spec §11, I3). A tombstone or an
// absent key is found == false; an empty value is found == true with
// len(value) == 0. value is a fresh copy. A bad block CRC or a short read
// is a *StorageIOError, never found == false (I7).
func (e *Engine) Get(ctx context.Context, key []byte) (value []byte, found bool, err error) {
	return nil, false, errNotImplemented
}

// Scan calls emit for each live key in [start, end), ascending, at most
// limit times, from one view held under engineLock.RLock for the whole
// call (spec §12, §13.1). key and value are valid only during emit. If
// Scan returns an error, the caller discards everything emitted (PI
// §18.6).
func (e *Engine) Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error {
	return errNotImplemented
}
