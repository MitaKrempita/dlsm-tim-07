// Owner: Boki.
//
// engine.go is the engine's public surface: Config, New, Recover, Close and
// the methods the public API calls. They satisfy httpapi.Store
// structurally, so this package never imports httpapi or net/http
// (CLAUDE.md §1). Put and Delete share one mutation path (mutate.go,
// Paja); Get and Scan delegate to read.go and scan.go (Dimi). New, Close,
// Lifecycle and Maintenance are implemented (task 3); Recover runs
// recovery steps 1-15 (task 5, recover.go); Put and Delete validate and
// call mutate (mutate.go).

package engine

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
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
	// Replica marks the engine of a partition replica (CP2 §11). Its WAL
	// records carry the replication identity (record version 2) and
	// recovery accepts no other version; a standalone engine (false, the
	// CP1 profile) reads and writes version 1 only (FORMAT.md
	// "Identitet operacije u CP1 WAL zapisu").
	Replica bool
}

// walRecordVersion is the only WAL record version this engine reads.
func (e *Engine) walRecordVersion() uint16 {
	if e.cfg.Replica {
		return wal.RecordVersionReplicated
	}
	return wal.RecordVersion
}

// Engine is one local LSM engine over one data directory. Locks, view,
// lifecycle, nextSequence, ID allocators and the LOCK file handle are
// fields of the instance, never package variables. It must not be copied.
//
// Lock order: maintenanceLock (Maintenance) → engineLock → stateMu or
// Maintenance.mu. stateMu and Maintenance.mu are leaves: nothing else is
// taken, waited for or written to disk while one is held, and they are
// never held together (DESIGN.md, "Vlasništvo nad bravama i redosled
// brava"). Fields marked [Paja] are used by mutate.go and rotate.go.
type Engine struct {
	// cfg is the validated configuration, DataDir cleaned. Read-only after
	// New.
	cfg Config
	// openTable opens one published SSTable from its manifest entry and
	// validates it by streaming (CLAUDE.md §10-D11). It is the engine's only
	// way to open a table: recovery steps 4 and 14 and every view
	// publication (PublishMaintenanceLocked) go through it. Read-only after
	// New; tests replace it before the engine is shared.
	openTable func(manifest.Table) (Table, error)
	// tableIO builds and reads tables for flush and compaction; Recover hands
	// it to the maintenance controller (step 15). Read-only after New; tests
	// replace it before Recover.
	tableIO TableIO

	// engineLock is the §13.1 lock: PUT and DELETE hold it for writing
	// through the whole mutation path, GET and SCAN for reading from taking
	// the view to the end of the read, rotation and publications for
	// writing (CLAUDE.md §7, "Brave").
	engineLock sync.RWMutex

	// The fields below up to allocator are guarded by engineLock: changed
	// only under the write lock, read under the read or write lock.

	// view is the readers' set of sources, replaced only as a whole
	// (view.go).
	view *view
	// wal appends to the active segment; nil until recovery creates it. [Paja]
	wal *wal.Writer
	// walSegments are the live segments in ascending walSegmentId, each with
	// its §24 role. [Paja]
	walSegments []walSegment
	// nextSequence is the next sequence to assign; 0 while not known yet
	// (CLAUDE.md §11, question 4). [Paja]
	nextSequence int64
	// sequenceExhausted is set when no positive sequence remains (§6); the
	// status then shows nextSequence null. [Paja]
	sequenceExhausted bool
	// nextWALSegmentID is the ID the next rotation gives its segment. [Paja]
	nextWALSegmentID int64
	// lastDurableSequence is the highest sequence of a synced WAL frame
	// (set right after Sync, before the MemTable) or, after recovery, of a
	// valid WAL frame. [Paja]
	lastDurableSequence int64
	// backpressuredWriters counts writers waiting on backpressure. [Paja]
	backpressuredWriters int64
	// applied is what a replica engine knows of the last replicated
	// operation it applied (apply.go); zero in a standalone engine. [Paja]
	applied appliedState
	// maintenanceStatus is the last Maintenance.Status() the controller
	// reported through SetMaintenanceLocked.
	maintenanceStatus MaintenanceStatus

	// allocator, maintenance and lockFile are set by Recover before the
	// engine is handed to anyone (openEngine returns after Recover), then
	// only read; Close closes lockFile under engineLock.
	allocator   *manifest.Allocator // shared with Maintenance; has its own mutex
	maintenance *Maintenance
	lockFile    *os.File // LOCK, held for the life of the process (CLAUDE.md §10-A13)

	// recoverCalled makes a second Recover fail without changing anything.
	recoverCalled atomic.Bool
	closeOnce     sync.Once
	closeErr      error // result of the one Close, guarded by closeOnce

	// stateMu guards engineMode, lastFatalError and writerWake and orders
	// every status Store. It is always the last lock taken; nothing waits
	// and nothing does I/O under it, so the maintenance worker can go to
	// FAILED without engineLock (DESIGN.md, lock rule 6).
	stateMu sync.Mutex
	// engineMode is one of the EngineMode constants; only transition
	// changes it.
	engineMode string
	// lastFatalError is set once, on entering FAILED, and never changed.
	lastFatalError *FatalErrorStatus
	// writerWake is closed by every mode change, so writers waiting on
	// backpressure wake up and recheck (CLAUDE.md §10-C5). It is replaced by
	// a fresh channel except in FAILED, where it stays closed. [Paja]
	writerWake chan struct{}

	// status is the published snapshot. Stored only under stateMu, loaded
	// without any lock (CLAUDE.md §10-H3).
	status atomic.Pointer[Status]
}

// walSegment is one entry of Engine.walSegments.
type walSegment struct {
	walSegmentID int64
	role         string // WALRole constant
	// minSequence and maxSequence are 0 for an empty segment (null in the
	// status). For the ACTIVE segment the status takes them and sizeBytes
	// from the writer, so they are filled when rotation freezes it.
	minSequence, maxSequence int64
	sizeBytes                int64
}

// New validates cfg and returns an engine in lifecycle RECOVERING. It
// touches no file: not LOCK, not DataDir. An invalid cfg returns a
// *ConfigError and no engine; that is a startup error of the process, not
// lifecycle FAILED.
//
// It rejects an empty or relative DataDir, an empty NodeID,
// MemtableMaxBytes <= 0, a nil Stats and a nil Logger.
func New(cfg Config) (*Engine, error) {
	switch {
	case cfg.DataDir == "":
		return nil, &ConfigError{Field: "DataDir", Reason: "is empty"}
	case !filepath.IsAbs(cfg.DataDir):
		return nil, &ConfigError{Field: "DataDir", Reason: "is not an absolute path"}
	case cfg.NodeID == "":
		return nil, &ConfigError{Field: "NodeID", Reason: "is empty"}
	case cfg.MemtableMaxBytes <= 0:
		return nil, &ConfigError{Field: "MemtableMaxBytes", Reason: "must be > 0"}
	case cfg.Stats == nil:
		return nil, &ConfigError{Field: "Stats", Reason: "is nil"}
	case cfg.Logger == nil:
		return nil, &ConfigError{Field: "Logger", Reason: "is nil"}
	}
	cfg.DataDir = filepath.Clean(cfg.DataDir)
	tables := TableStore{DataDir: cfg.DataDir, Stats: cfg.Stats, Replica: cfg.Replica}
	e := &Engine{
		cfg:               cfg,
		openTable:         tables.OpenTable,
		tableIO:           tables,
		maintenanceStatus: idleMaintenanceStatus(),
		engineMode:        EngineModeRecovering,
		writerWake:        make(chan struct{}),
	}
	e.publishStatusLocked() // nobody else holds e yet
	return e, nil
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
// The steps are in recover.go; READY is reached only in step 15, after
// every other step succeeded (I9).
//
// The factory contract is aligned with Fića's proposal (cmd/dlsm/engine.go)
// and waits for confirmation in the PR.
func (e *Engine) Recover(ctx context.Context) error {
	if !e.recoverCalled.CompareAndSwap(false, true) {
		return errRecoverCalled
	}
	_, err := e.recoverThrough(ctx, 15)
	return err
}

// Close stops the maintenance worker and releases LOCK (spec §3: graceful
// shutdown must work, but durability never depends on it: every
// acknowledged mutation is already synced). It also closes the active WAL
// writer and the open tables. A second call does nothing and returns the
// result of the first. Lifecycle is not changed.
func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		var errs []error
		if e.maintenance != nil {
			// Without engineLock: the worker may be waiting for it to finish
			// its job (maintenanceLock → engineLock).
			errs = append(errs, e.maintenance.Close())
		}
		e.engineLock.Lock()
		defer e.engineLock.Unlock()
		if e.wal != nil {
			errs = append(errs, e.wal.Close())
		}
		if e.view != nil {
			for _, t := range e.view.tables {
				errs = append(errs, t.Close())
			}
		}
		if e.lockFile != nil {
			// Closing the descriptor releases the flock; the file stays
			// (CLAUDE.md §10-A13).
			errs = append(errs, e.lockFile.Close())
		}
		e.closeErr = errors.Join(errs...)
	})
	return e.closeErr
}

// Lifecycle returns RECOVERING, READY or FAILED from the atomically
// published status snapshot. It never takes engineLock (CLAUDE.md
// §10-H3), so a PAUSE inside a critical section cannot block it.
func (e *Engine) Lifecycle() string {
	return e.status.Load().Lifecycle
}

// Maintenance returns this instance's maintenance controller (flush and
// compaction, maintenance.go), the one Close stops. openEngine in cmd/dlsm
// passes it to newEngineAdapter after Recover returns. It is nil until
// Recover has created it (task 5).
func (e *Engine) Maintenance() *Maintenance {
	return e.maintenance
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
// touched, CLAUDE.md §10-B1); ErrWrongProfile in a replica engine, which
// is written only through ApplyCommitted (apply.go).
func (e *Engine) Put(ctx context.Context, key, value []byte) error {
	if !record.ValidKey(key) || len(value) > record.MaxValueLen {
		return ErrInvalidArgument
	}
	if e.cfg.Replica {
		return ErrWrongProfile
	}
	_, err := e.mutate(ctx, record.KindPut, key, value, nil, nil)
	return err
}

// Delete writes a tombstone for key (spec §4). It is a full mutation also
// when key is absent or already deleted (API-002). Errors as Put.
func (e *Engine) Delete(ctx context.Context, key []byte) error {
	if !record.ValidKey(key) {
		return ErrInvalidArgument
	}
	if e.cfg.Replica {
		return ErrWrongProfile
	}
	_, err := e.mutate(ctx, record.KindDelete, key, nil, nil, nil)
	return err
}

// Get returns the newest version of key over the active and immutable
// MemTables and every published SSTable (spec §11, I3). A tombstone or an
// absent key is found == false; an empty value is found == true with
// len(value) == 0. value is a fresh copy. A bad block CRC or a short read
// is a *StorageIOError, never found == false (I7).
func (e *Engine) Get(ctx context.Context, key []byte) (value []byte, found bool, err error) {
	if !record.ValidKey(key) {
		return nil, false, ErrInvalidArgument
	}
	e.engineLock.RLock()
	defer e.engineLock.RUnlock()
	if lifecycle := e.Lifecycle(); lifecycle != LifecycleReady {
		return nil, false, &NotReadyError{Lifecycle: lifecycle}
	}
	r, found, err := lookupView(e.view, key)
	if err != nil {
		return nil, false, e.readFailed("sstable.get", err)
	}
	if !found || r.Kind == record.KindDelete {
		return nil, false, nil
	}
	return append(make([]byte, 0, len(r.Value)), r.Value...), true, nil
}

// Scan calls emit for each live key in [start, end), ascending, at most
// limit times, from one view held under engineLock.RLock for the whole
// call (spec §12, §13.1). key and value are valid only during emit. If
// Scan returns an error, the caller discards everything emitted (PI
// §18.6).
func (e *Engine) Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error {
	if !record.ValidKey(start) || !record.ValidKey(end) || bytes.Compare(start, end) >= 0 || limit < 1 {
		return ErrInvalidArgument
	}
	e.engineLock.RLock()
	defer e.engineLock.RUnlock()
	if lifecycle := e.Lifecycle(); lifecycle != LifecycleReady {
		return &NotReadyError{Lifecycle: lifecycle}
	}
	err := scanView(ctx, e.view, start, end, limit, func(r record.Record) { emit(r.Key, r.Value) })
	if err != nil {
		return e.readFailed("sstable.scan", err)
	}
	return nil
}

// readFailed handles an error GET or SCAN met in a source. A deadline or
// cancellation of this request is returned as it is. Anything else is a
// table read that failed (bad block CRC, short read, I/O error): the
// engine goes FAILED and this request gets *StorageIOError, never
// NOT_FOUND (I7; DESIGN.md "Oštećenje bloka tokom rada"). The transition
// takes only stateMu, so the caller may hold engineLock.RLock.
func (e *Engine) readFailed(op string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	e.transition(EngineModeFailed, err)
	return &StorageIOError{Op: op, Err: err}
}
