// Owner: Fića.
//
// engine.go is the seam between dlsm serve and the storage engine
// (internal/engine, Boki). serve hands the engine its whole configuration
// as values, so the engine never reads the environment (CLAUDE.md §1), and
// the HTTP layer reaches the engine only through the consumer-side
// interfaces of internal/httpapi. The seam is a proposal waiting for
// Boki's agreement (DESIGN.md, "cmd/dlsm").
//
// The types of the engine and of httpapi are translated by engineAdapter
// (engine_adapter.go), which wraps *engine.Engine and the instance's
// *engine.Maintenance; no shared package holds them.
//
// Until internal/engine has a constructor, openEngine reports
// errEngineUnavailable and the process stays in RECOVERING: the admin
// port answers (health, status, failpoints), the public port answers 503
// NODE_NOT_READY.

package main

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"

	"dlsm/internal/engine"
	"dlsm/internal/httpapi"
	"dlsm/internal/stats"
)

// EngineConfig is everything the engine gets from dlsm serve. It is the
// only source of these values: the engine reads no environment variable
// and no file of serve's (CLAUDE.md §1, §6 "Env").
type EngineConfig struct {
	// NodeID is --node-id; recovery compares it with node.json (spec §14).
	NodeID string
	// DataDir is --data-dir, the root that holds LOCK, node.json and lsm/.
	DataDir string
	// MemtableMaxBytes is MEMTABLE_MAX_BYTES, already validated > 0.
	MemtableMaxBytes int64
	// Stats is the counter set the admin port reports and resets; the
	// engine only increments it (DESIGN.md, "internal/stats").
	Stats *stats.Counters
	// Logger already carries nodeId.
	Logger *slog.Logger
}

// Engine is what serve needs from one open engine: the public API
// (httpapi.Store), health and status (httpapi.StatusSource), manual
// maintenance (httpapi.Maintenance) and Close for an orderly stop. Both
// Store and StatusSource have Lifecycle; it is one method.
//
// Close is called once, after both HTTP servers have stopped and every
// failpoint pause was released. Durability never depends on it
// (spec §3): every acknowledged mutation is already synced.
type Engine interface {
	httpapi.Store
	httpapi.StatusSource
	httpapi.Maintenance
	Close() error
}

// EngineFactory constructs the engine and runs recovery (spec §21.1). It
// returns when the engine is READY or FAILED. Corruption and storage I/O
// failures during recovery are not factory errors: the engine stays alive
// in FAILED with lastFatalError (CLAUDE.md §10-G8). The factory returns an
// error only when the process must not go on, e.g. LOCK held by another
// process (CLAUDE.md §11, §10-G12); serve then exits with 1 without
// touching anything else. ctx ends when serve is asked to stop; the engine
// may then abandon recovery, and nothing durable depends on it finishing.
type EngineFactory func(ctx context.Context, cfg EngineConfig) (Engine, error)

// errEngineUnavailable is returned by a factory without an engine; serve
// then stays in RECOVERING with health, status and failpoints working. Only
// the platform tests use it: openEngine never returns it.
var errEngineUnavailable = errors.New("the storage engine is not implemented in this build")

// openEngine is the production factory (body: Boki). It builds the engine
// with engine.New from cfg, runs Recover(ctx) and maps the outcomes:
//
//   - *engine.ConfigError from New, or an error matching engine.ErrLockHeld:
//     return it; nothing was touched and serve exits 1;
//   - nil, a *engine.FatalError, or any error once ctx is done: return the
//     adapter and a nil error, so the process stays alive READY or FAILED,
//     or serve closes the engine it is stopping;
//   - anything else is an unknown outcome and is returned as an error.
//
// The adapter is newEngineAdapter(e, e.Maintenance()). Recover creates the
// maintenance controller right before READY, so it is read only after
// Recover returns and is nil when Recover did not reach READY (FAILED or
// abandoned); the admin API calls Flush and Compact only in READY.
func openEngine(ctx context.Context, cfg EngineConfig) (Engine, error) {
	e, err := engine.New(engine.Config{
		DataDir: cfg.DataDir, NodeID: cfg.NodeID, MemtableMaxBytes: cfg.MemtableMaxBytes,
		Stats: cfg.Stats, Logger: cfg.Logger,
	})
	if err != nil {
		// *engine.ConfigError: nothing was touched, serve exits 1.
		return nil, err
	}
	err = e.Recover(ctx)
	var fatal *engine.FatalError
	switch {
	case errors.Is(err, engine.ErrLockHeld):
		// Another process owns the data directory; nothing was touched.
		return nil, err
	case err == nil, errors.As(err, &fatal), ctx.Err() != nil:
		// READY; FAILED with lastFatalError (the process stays alive); or
		// still RECOVERING because serve is stopping and will close it.
		return newEngineAdapter(e, e.Maintenance()), nil
	}
	// Recover returns nothing else; an unknown outcome is not served.
	return nil, err
}

// engineHolder is what both ports see: a PendingEngine until the factory
// returns, the engine afterwards. Every method reads one atomic pointer,
// so a port never waits for recovery and never takes an engine lock
// (CLAUDE.md §10-H3).
type engineHolder struct {
	pending *httpapi.PendingEngine
	engine  atomic.Pointer[Engine]
}

func newEngineHolder(nodeID string) *engineHolder {
	return &engineHolder{pending: httpapi.NewPendingEngine(nodeID)}
}

// set publishes the open engine. Called at most once.
func (h *engineHolder) set(e Engine) { h.engine.Store(&e) }

// current returns the open engine, or nil.
func (h *engineHolder) current() Engine {
	if p := h.engine.Load(); p != nil {
		return *p
	}
	return nil
}

func (h *engineHolder) Lifecycle() string {
	if e := h.current(); e != nil {
		return e.Lifecycle()
	}
	return h.pending.Lifecycle()
}

func (h *engineHolder) Status() httpapi.StatusSnapshot {
	if e := h.current(); e != nil {
		return e.Status()
	}
	return h.pending.Status()
}

// The data methods are reached only after Lifecycle reported READY, which
// a missing engine never does; errNotOpen covers the race anyway.

func (h *engineHolder) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if e := h.current(); e != nil {
		return e.Get(ctx, key)
	}
	return nil, false, errNotOpen{}
}

func (h *engineHolder) Put(ctx context.Context, key, value []byte) error {
	if e := h.current(); e != nil {
		return e.Put(ctx, key, value)
	}
	return errNotOpen{}
}

func (h *engineHolder) Delete(ctx context.Context, key []byte) error {
	if e := h.current(); e != nil {
		return e.Delete(ctx, key)
	}
	return errNotOpen{}
}

func (h *engineHolder) Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error {
	if e := h.current(); e != nil {
		return e.Scan(ctx, start, end, limit, emit)
	}
	return errNotOpen{}
}

func (h *engineHolder) Flush(ctx context.Context) (httpapi.FlushResult, error) {
	if e := h.current(); e != nil {
		return e.Flush(ctx)
	}
	return h.pending.Flush(ctx)
}

func (h *engineHolder) Compact(ctx context.Context) (httpapi.CompactResult, error) {
	if e := h.current(); e != nil {
		return e.Compact(ctx)
	}
	return h.pending.Compact(ctx)
}

// errNotOpen is an httpapi.NotReadyError: 503 NODE_NOT_READY.
type errNotOpen struct{}

func (errNotOpen) Error() string  { return "dlsm: the storage engine is not open" }
func (errNotOpen) NotReady() bool { return true }

var (
	_ httpapi.Store        = (*engineHolder)(nil)
	_ httpapi.StatusSource = (*engineHolder)(nil)
	_ httpapi.Maintenance  = (*engineHolder)(nil)
)
