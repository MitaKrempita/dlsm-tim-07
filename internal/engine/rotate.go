// Owner: Paja.
//
// rotate.go is the rotation of the active pair (spec §10.1, CLAUDE.md §7):
//
//	1  a new WAL segment through the full creation protocol (tmp, Sync,
//	   rename without replacing, Sync of wal/), then
//	   rotation.after-new-wal-sync.before-switch
//	2  freeze the active MemTable; its segment becomes IMMUTABLE
//	3  install the new empty MemTable with the new writer, both at once
//	   under the engineLock write lock; then
//	   rotation.after-switch.before-flush
//	4  hand the frozen generation to the flush worker without blocking
//
// Two callers: the mutation that finds rotationRequired (mutate.go, step 3
// of §9) and a manual flush that finds only a non-empty active MemTable
// (§19.2 step 1, flush.go). Both hold engineLock for writing.

package engine

import (
	"context"
	"errors"
	"math"
	"path/filepath"

	"dlsm/internal/failpoint"
	"dlsm/internal/memtable"
	"dlsm/internal/wal"
)

// Failpoints of the rotation (spec §26.1).
const (
	fpRotationBeforeSwitch = "rotation.after-new-wal-sync.before-switch"
	fpRotationBeforeFlush  = "rotation.after-switch.before-flush"
)

// RotateLocked rotates the active pair. The caller holds engineLock for
// writing; the engine is READY, the active MemTable holds at least one
// record and there is no immutable MemTable (at most one, CLAUDE.md
// §10-C1).
//
// Any error moves the engine to FAILED (CLAUDE.md §11: a failed new
// segment is a fatal storage I/O error) and is returned. Until step 3 the
// old pair stays the current generation, so recovery replays its segment;
// nothing more is appended to it because the engine is FAILED. A new
// segment left on disk is empty and recovery retires it. No step is
// retried (CLAUDE.md §10-A7).
func (e *Engine) RotateLocked(ctx context.Context) error {
	if err := e.rotateLocked(ctx); err != nil {
		e.transition(EngineModeFailed, err)
		e.publishStatusLocked()
		return err
	}
	return nil
}

func (e *Engine) rotateLocked(ctx context.Context) error {
	old := e.view
	switch {
	case old == nil || old.active == nil || e.wal == nil:
		return errors.New("engine: rotation without an active pair")
	case old.immutable != nil:
		return errors.New("engine: rotation while an immutable MemTable exists")
	case old.active.EntryCount() == 0:
		return errors.New("engine: rotation of an empty MemTable")
	case e.nextWALSegmentID < 1:
		return &FatalError{Code: CategoryRangeExhausted, Message: "walSegmentId exhausted", Err: wal.ErrSegmentIDExhausted}
	}

	// Step 1. The ID was computed above every ID in wal/ and tmp/ and is
	// never reused (CLAUDE.md §10-B17).
	walSegmentID := e.nextWALSegmentID
	f, err := wal.CreateSegment(ctx, filepath.Join(e.cfg.DataDir, "lsm"), walSegmentID)
	if err != nil {
		return err
	}
	writer, err := wal.NewWriter(f, walSegmentID, e.cfg.Stats)
	if err != nil {
		f.Close() // the empty segment is abandoned; recovery retires it
		return err
	}
	e.nextWALSegmentID = 0 // no ID left for the next rotation
	if walSegmentID < math.MaxInt64 {
		e.nextWALSegmentID = walSegmentID + 1
	}
	if err := failpoint.Hit(ctx, fpRotationBeforeSwitch); err != nil {
		writer.Close()
		return err
	}

	// Steps 2-3: the frozen table, its segment's role and the new pair
	// change in one critical section, so no writer can still append to the
	// old pair (CLAUDE.md §10-C4, C8).
	oldWriter := e.wal
	minSequence, maxSequence, _ := oldWriter.SequenceRange()
	for i := range e.walSegments {
		s := &e.walSegments[i]
		if s.walSegmentID == oldWriter.WalSegmentID() {
			s.role = WALRoleImmutable
			s.minSequence, s.maxSequence = minSequence, maxSequence
			s.sizeBytes = oldWriter.SizeBytes()
		}
	}
	e.walSegments = append(e.walSegments, walSegment{walSegmentID: walSegmentID, role: WALRoleActive})
	old.active.Freeze()
	active := memtable.New(old.active.MemtableGeneration() + 1)
	e.setViewLocked(&view{active: active, immutable: old.active, tables: old.tables, manifest: old.manifest})
	e.wal = writer
	e.publishStatusLocked()
	// Every frame of the old segment was synced, so closing it is not a
	// durability step; an error is only logged (CLAUDE.md §10-A3).
	if err := oldWriter.Close(); err != nil {
		e.cfg.Logger.Warn("wal.segment.close.failed", "walSegmentId", oldWriter.WalSegmentID(), "error", err.Error())
	}
	e.cfg.Logger.Info("rotation.completed", "walSegmentId", walSegmentID,
		"previousWalSegmentId", oldWriter.WalSegmentID(), "memtableGeneration", active.MemtableGeneration())

	if err := failpoint.Hit(ctx, fpRotationBeforeFlush); err != nil {
		return err
	}

	// Step 4. NotifyFlush never blocks (CLAUDE.md §10-H6); a manual flush
	// that called this flushes the generation itself, and the worker's
	// automatic flush then finds nothing to do.
	if e.maintenance != nil {
		e.maintenance.NotifyFlush()
	}
	return nil
}
