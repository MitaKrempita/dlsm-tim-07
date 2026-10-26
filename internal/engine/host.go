// Owner: Boki.
//
// host.go makes *Engine the MaintenanceHost of Mita's controller
// (maintenance.go): the engine lock, the view handed to flush and
// compaction, the atomic view swap after a durable manifest, the
// maintenance part of the status and the fatal path. Every ...Locked method
// runs with engineLock held for writing (LockEngine).

package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"dlsm/internal/manifest"
	"dlsm/internal/record"
)

var _ MaintenanceHost = (*Engine)(nil)

// errTableOpenerUnavailable is what openTableUnavailable returns. Recovery
// step 4 turns it into FAILED for the first referenced table (recover.go);
// it is never a reason to skip validation.
var errTableOpenerUnavailable = fmt.Errorf("%w: no SSTable opener configured", errNotImplemented)

// openTableUnavailable is the production openTable until Dimi hands over
// sstable.Open. It never returns a table and never reports success.
//
// TODO(Dimi, Boki): New sets openTable to an adapter around sstable.Open
// inside internal/engine (the engine may import sstable); cmd/dlsm does
// not change.
func openTableUnavailable(manifest.Table) (Table, error) {
	return nil, errTableOpenerUnavailable
}

// errTableIOUnavailable is what tableIOUnavailable returns for every call.
var errTableIOUnavailable = fmt.Errorf("%w: sstable is not implemented (no TableIO configured)", errNotImplemented)

// tableIOUnavailable is the production TableIO until Dimi hands over the
// SSTable builder and iterator. Every flush and compaction then fails at
// NewBuilder, before any input is read, with maintenance.lastError set; the
// engine stays READY (the error is not an inputError). It never builds a
// table and never reports success.
//
// TODO(Dimi, Boki): New sets tableIO to an adapter around sstable.Build and
// the table iterator; cmd/dlsm does not change.
type tableIOUnavailable struct{}

func (tableIOUnavailable) NewBuilder(context.Context, int64, int64) (TableBuilder, error) {
	return nil, errTableIOUnavailable
}

func (tableIOUnavailable) Open(manifest.Table) (record.Iterator, error) {
	return nil, errTableIOUnavailable
}

// LockEngine takes engineLock for writing.
func (e *Engine) LockEngine() { e.engineLock.Lock() }

// UnlockEngine releases the write lock LockEngine took.
func (e *Engine) UnlockEngine() { e.engineLock.Unlock() }

// MaintenanceViewLocked is the state flush and compaction start from: the
// lifecycle, the published manifest, the highest visible sequence, the
// active WAL segment and the immutable generation with the WAL segments
// it protects. The immutable MemTable is frozen, so its records may be
// read after engineLock is released (§13.1). The caller holds engineLock
// for writing.
func (e *Engine) MaintenanceViewLocked() MaintenanceView {
	mv := MaintenanceView{Lifecycle: e.Lifecycle()}
	if e.wal != nil {
		mv.ActiveWALSegmentID = e.wal.WalSegmentID()
	}
	v := e.view
	if v == nil {
		return mv
	}
	mv.Manifest = v.manifest
	mv.Manifest.SSTables = slices.Clone(v.manifest.SSTables)
	mv.MaxSequence = v.maxSequence()
	if imm := v.immutable; imm != nil {
		_, maxSequence, _ := imm.SequenceRange()
		in := &FlushInput{
			MemtableGeneration: imm.MemtableGeneration(),
			EntryCount:         imm.EntryCount(),
			MaxSequence:        maxSequence,
			WALSegments:        make([]WALInput, 0, 1),
			OpenRecords:        func() (record.Iterator, error) { return imm.Iterator(nil, nil), nil },
		}
		for _, s := range e.walSegments {
			if s.role == WALRoleImmutable {
				in.WALSegments = append(in.WALSegments, WALInput{WALSegmentID: s.walSegmentID, MaxSequence: s.maxSequence})
			}
		}
		mv.Immutable = in
	}
	return mv
}

// RotateLocked belongs to Paja (rotate.go, §10.1); this stub is deleted
// when rotate.go defines it. Until then a flush that needs a rotation
// fails, and Mita's controller moves the engine to FAILED.
func (e *Engine) RotateLocked(context.Context) error {
	return errNotImplemented
}

// PublishMaintenanceLocked swaps in the view of next, a manifest that is
// already durable (§18.1 step 5, §19.1 step 11, §20.3 step 8). Tables of
// the current view are reused by tableId and file; new ones are opened
// with openTable. If any open fails, the tables this call opened are
// closed, the old view stays and the error is returned; whether that is
// FAILED is decided by the maintenance controller.
//
// flushedGeneration > 0 must be the immutable generation; it is retired
// with the swap, its WAL segments become COVERED_PENDING_DELETE and
// backpressure ends (BACKPRESSURED → SERVING wakes the writers, §22).
// flushedGeneration == 0 is compaction: the immutable generation stays.
// Retired tables are closed after the swap: the write lock excludes every
// reader, and no reader uses a view after RUnlock (view.go). A FAILED
// engine publishes nothing and is never brought back to SERVING.
//
// The caller holds engineLock for writing.
func (e *Engine) PublishMaintenanceLocked(next manifest.Manifest, flushedGeneration int64) error {
	if lifecycle := e.Lifecycle(); lifecycle != LifecycleReady {
		return &NotReadyError{Lifecycle: lifecycle}
	}
	old := e.view
	if old == nil {
		return errors.New("engine: no view to replace")
	}
	immutable := old.immutable
	switch {
	case flushedGeneration < 0:
		return fmt.Errorf("engine: invalid flushed generation %d", flushedGeneration)
	case flushedGeneration > 0:
		if immutable == nil || immutable.MemtableGeneration() != flushedGeneration {
			return fmt.Errorf("engine: flushed generation %d is not the immutable MemTable", flushedGeneration)
		}
		immutable = nil
	}

	entries := slices.Clone(next.SSTables)
	if entries == nil {
		entries = make([]manifest.Table, 0)
	}
	slices.SortFunc(entries, func(a, b manifest.Table) int { return cmp.Compare(a.TableID, b.TableID) })
	current := make(map[int64]Table, len(old.tables))
	for _, t := range old.tables {
		current[t.TableID()] = t
	}
	tables := make([]Table, 0, len(entries))
	var opened []Table
	for _, entry := range entries {
		if t, ok := current[entry.TableID]; ok && t.File() == entry.File {
			tables = append(tables, t)
			delete(current, entry.TableID)
			continue
		}
		t, err := e.openTable(entry)
		if err != nil {
			for _, o := range opened {
				e.closeTable(o)
			}
			return fmt.Errorf("engine: open table %d: %w", entry.TableID, err)
		}
		opened = append(opened, t)
		tables = append(tables, t)
	}
	next.SSTables = entries
	e.setViewLocked(&view{active: old.active, immutable: immutable, tables: tables, manifest: next})

	for _, t := range old.tables {
		if current[t.TableID()] == t {
			e.closeTable(t)
		}
	}
	if flushedGeneration > 0 {
		for i := range e.walSegments {
			if e.walSegments[i].role == WALRoleImmutable {
				e.walSegments[i].role = WALRoleCoveredPendingDelete
			}
		}
		e.transition(EngineModeServing, nil)
	}
	e.publishStatusLocked()
	return nil
}

// closeTable closes a table no view holds any more. A close error does
// not undo a publication; it is only logged.
func (e *Engine) closeTable(t Table) {
	if err := t.Close(); err != nil {
		e.cfg.Logger.Warn("engine.table.close.failed", "tableId", t.TableID(), "error", err.Error())
	}
}

// SetMaintenanceLocked records the controller's maintenance status
// (Maintenance.Status()) and republishes the snapshot. The caller holds
// engineLock for writing.
func (e *Engine) SetMaintenanceLocked(st MaintenanceStatus) {
	e.maintenanceStatus = cloneMaintenanceStatus(st)
	e.publishStatusLocked()
}

// WALRemovedLocked drops a deleted, covered WAL segment from walSegments
// and republishes the snapshot. The caller holds engineLock for writing.
func (e *Engine) WALRemovedLocked(walSegmentID int64) {
	e.walSegments = slices.DeleteFunc(e.walSegments, func(s walSegment) bool { return s.walSegmentID == walSegmentID })
	e.publishStatusLocked()
}

// FailLocked moves the engine to FAILED with err as lastFatalError
// (fatalStatus). The caller holds engineLock for writing; the transition
// itself does not need it.
func (e *Engine) FailLocked(err error) {
	e.transition(EngineModeFailed, err)
}
