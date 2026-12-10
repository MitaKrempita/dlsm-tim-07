// Owner: Paja.
//
// mutate.go is the mutation path of PUT and DELETE (spec §9, CLAUDE.md
// §7), the same ten steps for both:
//
//	1   validate key and value, before any state is touched (Put, Delete)
//	2   take engineLock for writing; it is held through Sync and the
//	    MemTable apply, so sequence order, WAL order and visibility agree
//	3   admitLocked: refuse in FAILED; rotate first when the active MemTable
//	    reached the threshold and no immutable one exists; otherwise wait on
//	    backpressure until the deadline (CLAUDE.md §10-C3, C5)
//	4   assign nextSequence
//	5-7 wal.Writer.Append: encode the whole frame, write every byte, Sync
//	8   apply the record to the active MemTable
//	9   visible: readers take engineLock for reading, so they see the record
//	    once this mutation releases the write lock
//	10  release engineLock and return nil (200)
//
// The linearization point is the successful Sync inside Append (§9.2): the
// MemTable is never touched before it (I1, I2), and nothing is undone after
// it. ctx is checked only before a sequence is assigned (CLAUDE.md §10-B9).

package engine

import (
	"context"
	"fmt"
	"math"

	"dlsm/internal/failpoint"
	"dlsm/internal/record"
	"dlsm/internal/wal"
)

// Failpoints after the WAL Sync (spec §26.1). The three before it are in
// internal/wal/writer.go. Neither maps IO_ERROR, so Hit returns an error
// here only in a broken setup; it is still never ignored.
const (
	fpAfterSyncBeforeMemtable  = "wal.after-sync.before-memtable"
	fpAfterApplyBeforeResponse = "memtable.after-apply.before-response"
)

// mutate runs steps 2-10 for one validated record and returns its
// sequence. key and value belong to the caller; the MemTable copies them
// (memtable.Apply, CLAUDE.md §10-A18).
//
// id is the replication identity of a replica engine's record (apply.go),
// nil for Put and Delete; it goes into the WAL frame (record version 2)
// and the MemTable record unchanged, and must not be changed afterwards.
// check, when non-nil, runs after step 3 under the write lock, before a
// sequence is assigned: an error refuses the mutation and false ends it
// without a write, both with nothing touched (CLAUDE.md §10-B1). The
// sequence returned is then 0.
func (e *Engine) mutate(ctx context.Context, kind record.Kind, key, value []byte, id *record.Replication, check func() (bool, error)) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	e.engineLock.Lock()
	defer e.engineLock.Unlock()

	if err := e.admitLocked(ctx); err != nil {
		return 0, err
	}
	if check != nil {
		if write, err := check(); err != nil || !write {
			return 0, err
		}
	}

	// Step 4. From here the mutation runs to the end, whatever the deadline
	// (CLAUDE.md §10-B9). A panic would leave the WAL and the MemTable
	// apart, so it moves the engine to FAILED before it goes on to the
	// HTTP recover middleware (CLAUDE.md §10-H5).
	seq := e.nextSequence
	if seq == math.MaxInt64 {
		e.sequenceExhausted = true
	} else {
		e.nextSequence++
	}
	defer func() {
		if r := recover(); r != nil {
			e.transition(EngineModeFailed, fmt.Errorf("engine: panic in mutation %d: %v", seq, r))
			panic(r)
		}
	}()

	// Steps 5-7. Any failure breaks the writer for good; nothing is retried
	// or truncated by the live process (CLAUDE.md §10-A7, B7).
	if err := e.wal.Append(ctx, wal.Frame{Kind: wal.Kind(kind), MutationSequence: seq, Key: key, Value: value, Replication: id}); err != nil {
		e.transition(EngineModeFailed, err)
		e.publishStatusLocked()
		return 0, &StorageIOError{Op: "wal.append", Err: err}
	}
	e.lastDurableSequence = seq
	if id != nil {
		// The operation is durable from here on (§9.2); a retry must find
		// it, whatever happens before the response.
		e.applied = appliedState{known: true, last: id, mutationSequence: seq}
	}

	// The record is durable but not in the MemTable: carrying on would let
	// readers miss a linearized mutation, so a hook error here is FAILED.
	// Recovery replays the frame (§9.3).
	if err := failpoint.Hit(ctx, fpAfterSyncBeforeMemtable); err != nil {
		e.transition(EngineModeFailed, err)
		return 0, err
	}

	// Steps 8-9.
	e.view.active.Apply(record.Record{Key: key, MutationSequence: seq, Kind: kind, Value: value, Replication: id})
	if e.sequenceExhausted {
		// §6: the allocator has nothing left to assign; this mutation is
		// durable and stands, every later one is refused.
		e.transition(EngineModeFailed, &FatalError{Code: CategoryRangeExhausted, Message: "mutationSequence exhausted"})
	}
	e.publishStatusLocked()

	// The mutation is durable and visible; an error here only means the
	// client gets no success, which §9.3 allows. The state stays consistent.
	return seq, failpoint.Hit(ctx, fpAfterApplyBeforeResponse)
}

// admitLocked is step 3. It returns nil when the mutation may take a
// sequence: the engine is READY, and the active MemTable is below the
// threshold or was just rotated. When rotation is required but the one
// allowed immutable MemTable still waits for its flush, the writer waits
// on backpressure: it releases engineLock, waits for a mode change or the
// deadline, takes the lock again and rechecks everything, because several
// writers wake at once and a second immutable MemTable must never appear
// (CLAUDE.md §10-C1, C5). The caller holds engineLock for writing, and
// holds it again whenever admitLocked returns.
func (e *Engine) admitLocked(ctx context.Context) error {
	for {
		wake, mode := e.writerWakeLocked()
		switch mode {
		case EngineModeServing, EngineModeBackpressured:
		default:
			return &NotReadyError{Lifecycle: lifecycleOf(mode)}
		}
		if e.sequenceExhausted {
			// Only reachable if a transition to FAILED was refused, which
			// cannot happen from READY; kept so no sequence is ever reused.
			e.transition(EngineModeFailed, &FatalError{Code: CategoryRangeExhausted, Message: "mutationSequence exhausted"})
			return &NotReadyError{Lifecycle: LifecycleFailed}
		}
		if !e.rotationRequiredLocked() {
			return nil
		}
		if e.view.immutable == nil {
			if err := e.RotateLocked(ctx); err != nil {
				// §10.1, CLAUDE.md §11: the old pair stays the current
				// generation for recovery, nothing more is appended to it.
				e.transition(EngineModeFailed, err)
				e.publishStatusLocked()
				return &StorageIOError{Op: "wal.rotate", Err: err}
			}
			continue
		}

		// Backpressure (§10, §13.2). The deadline is checked before the
		// wait and on every wakeup; no sequence is assigned yet, so a
		// timeout leaves no trace (CLAUDE.md §10-B9).
		if err := ctx.Err(); err != nil {
			return err
		}
		if mode == EngineModeServing {
			e.transition(EngineModeBackpressured, nil)
			continue // the transition replaced the wake channel
		}
		e.backpressuredWriters++
		e.publishStatusLocked()
		e.engineLock.Unlock()
		var err error
		select {
		case <-wake:
		case <-ctx.Done():
			err = ctx.Err()
		}
		e.engineLock.Lock()
		e.backpressuredWriters--
		e.publishStatusLocked()
		if err != nil {
			return err
		}
	}
}
