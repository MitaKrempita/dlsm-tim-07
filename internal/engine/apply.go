// Owner: Paja (CP2 area C).
//
// apply.go is the engine side of applyCommitted (CP2 §12): the one entry
// through which a replica partition writes user data.
//
// An engine that serves a replica partition is written only through
// ApplyCommitted, a standalone engine only through Put and Delete. Both
// end in the same CP1 mutation path (mutate.go): frame, Sync, MemTable, so
// I1 and I2 hold unchanged. The difference is that ApplyCommitted first
// compares the operation with the last replicated operation this engine
// applied, and the WAL record it writes carries the identity
// (record.Replication, CP2 §12.1).
//
// The engine remembers only the last applied identity and the local
// sequence of its first application (appliedState) (DESIGN.md, "Pamćenje identiteta
// operacije u mehanizmu"). Older operations are judged by the partition
// layer from the replication log before it calls ApplyCommitted (CP2 §12.2:
// "applyCommitted i njegov particioni sloj"); the engine refuses them
// without touching storage.

package engine

import (
	"context"
	"errors"

	"dlsm/internal/record"
)

// ApplyOutcome says what ApplyCommitted did.
type ApplyOutcome uint8

const (
	// ApplyApplied: the operation was the next consecutive one; it got a
	// new local sequence, its WAL frame was synced and it is in the
	// MemTable.
	ApplyApplied ApplyOutcome = 1
	// ApplyAlreadyApplied: the exact operation ID and digest are the last
	// operation this engine applied; nothing was written and no local
	// sequence was assigned (CP2 §12.2, D7, CP2-REP-010).
	ApplyAlreadyApplied ApplyOutcome = 2
)

func (o ApplyOutcome) String() string {
	switch o {
	case ApplyApplied:
		return "APPLIED"
	case ApplyAlreadyApplied:
		return "ALREADY_APPLIED"
	}
	return "ApplyOutcome(?)"
}

// ApplyResult is the result of a successful ApplyCommitted.
type ApplyResult struct {
	Outcome ApplyOutcome
	// MutationSequence is the local sequence of the operation's first
	// application: the new one for ApplyApplied, the remembered one for
	// ApplyAlreadyApplied. The APPLIED marker of the replication log
	// records it (CP2 §18.1 step 6).
	MutationSequence int64
}

// Refusals of ApplyCommitted. Each one leaves storage untouched: no
// sequence, no WAL byte, no MemTable change (CLAUDE.md §10-B1). The
// partition layer maps them to the CP2 §26.2 codes named here.
var (
	// ErrOperationConflict: the operation ID is the last applied one, but
	// the digest differs (D8) → 409 OPERATION_CONFLICT.
	ErrOperationConflict = errors.New("engine: operation ID applied with a different digest")
	// ErrSequenceGap: partitionSequence is more than one past the last
	// applied one → 409 SEQUENCE_GAP.
	ErrSequenceGap = errors.New("engine: partitionSequence leaves a gap")
	// ErrOldOperation: partitionSequence is below the last applied one. The
	// engine may no longer hold that record (compaction drops superseded
	// versions, CP2 §12.3); the partition layer answers such duplicates
	// from the replication log and never passes them here.
	ErrOldOperation = errors.New("engine: operation older than the last applied one")
	// ErrStaleEpoch, ErrFutureEpoch: the epoch differs from the epoch of
	// the last applied operation → 409 STALE_EPOCH or FUTURE_EPOCH. CP2
	// has one epoch per partition; epoch changes come with CP3.
	ErrStaleEpoch  = errors.New("engine: epoch older than the last applied operation's")
	ErrFutureEpoch = errors.New("engine: epoch newer than the last applied operation's")
	// ErrPartitionMismatch: the operation names another partition than the
	// operations this engine already applied → 500 PARTITION_DATA_MISMATCH.
	ErrPartitionMismatch = errors.New("engine: operation of another partition")
)

// ErrIdentityUnknown: the replica engine does not know its last applied
// operation, because recovery found it neither in a WAL frame nor in a
// published table (recoverApplied: a manifest whose flushedThroughSequence
// no table reaches; DESIGN.md, "Pamćenje identiteta operacije u
// mehanizmu"). The engine refuses instead of guessing, so an operation is
// never applied twice (CP2 §12.2, CLAUDE.md §0.14) → 503
// PARTITION_RECOVERY_REQUIRED.
var ErrIdentityUnknown = errors.New("engine: last applied operation unknown")

// ErrWrongProfile: Put or Delete on a replica engine, or ApplyCommitted on
// a standalone engine (engine.Config.Replica). Nothing is touched.
var ErrWrongProfile = errors.New("engine: operation not allowed for this engine profile")

// appliedState is what a replica engine knows of the last replicated
// operation it applied. Guarded by engineLock.
type appliedState struct {
	// known is false only when recovery could not find the last applied
	// operation (ErrIdentityUnknown).
	known bool
	// last is nil when the engine has applied no replicated operation.
	// The pointed-to value is never changed.
	last             *record.Replication
	mutationSequence int64 // local sequence of last's first application
}

// recoverApplied is the part of recovery step 11 that finds the last
// applied operation L of a replica engine. Every record of a replica engine
// carries an identity and operations are applied in partitionSequence
// order, so L is the record with the highest mutationSequence. Step 8 saw
// the highest valid WAL frame (lastWAL at lastWALSequence); step 4 opened
// the published tables, and the one with the greatest maxSequence holds
// the highest flushed record (lastTable at lastTableSequence, the identity
// the validating walk of the version 2 table collected; tableio.go,
// lastTableIdentity). The frame is L when its sequence is at least
// flushedThroughSequence, because no table holds a higher record.
// Otherwise the table record is L when it reaches flushedThroughSequence,
// because every frame above the tables was seen in step 8. With no frame,
// no table and nothing flushed the engine is new. Anything else, a manifest
// whose flushedThroughSequence no table reaches, is unknown: the engine
// refuses instead of guessing (CLAUDE.md §0.14).
func recoverApplied(flushedThroughSequence int64, lastWAL *record.Replication, lastWALSequence int64,
	lastTable *record.Replication, lastTableSequence int64) appliedState {
	switch {
	case lastWAL != nil && lastWALSequence >= flushedThroughSequence:
		return appliedState{known: true, last: lastWAL, mutationSequence: lastWALSequence}
	case lastTable != nil && lastTableSequence >= flushedThroughSequence:
		return appliedState{known: true, last: lastTable, mutationSequence: lastTableSequence}
	case lastWAL == nil && lastTable == nil && flushedThroughSequence == 0:
		return appliedState{known: true}
	}
	return appliedState{}
}

// ApplyCommitted applies one committed replicated operation (CP2 §12,
// §18.1 step 5, §19.1 step 9). id carries the operation ID and the digest
// the partition layer has already checked against kind, key and value
// (CP2 §17.1 step 2); the engine stores it in the WAL record as given.
// value is ignored for record.KindDelete.
//
// Compared with the last applied identity L (CP2 §12.2):
//
//	no L, or id.PartitionSequence == L+1 in L's epoch and partition
//	                                        → CP1 mutation path, ApplyApplied
//	id == L's ID, same digest              → ApplyAlreadyApplied, nothing written
//	id == L's ID, other digest             → ErrOperationConflict
//	id.PartitionSequence > L+1             → ErrSequenceGap
//	id.PartitionSequence < L               → ErrOldOperation
//	other epoch                            → ErrStaleEpoch / ErrFutureEpoch
//	other partition                        → ErrPartitionMismatch
//	L unknown after recovery               → ErrIdentityUnknown
//
// The first operation of an engine with no L is accepted as given: the
// partition layer has checked it against the replication log, whose
// committed index is the authority on order (CP2 §16.2).
//
// The comparison runs under engineLock for writing after admission
// (FAILED, rotation, backpressure; mutate.go step 3) and before a sequence
// is assigned, so a refusal or a duplicate touches nothing and takes no
// local sequence (CP2-REP-010). From the WAL Sync on, the operation is L.
//
// Other errors are those of Put: *StorageIOError, *NotReadyError, a ctx
// error before a sequence is assigned, ErrInvalidArgument (also for an ID
// outside its ranges), ErrWrongProfile in a standalone engine.
func (e *Engine) ApplyCommitted(ctx context.Context, id record.Replication, kind record.Kind, key, value []byte) (ApplyResult, error) {
	if kind == record.KindDelete {
		value = nil
	}
	switch {
	case !record.ValidKey(key), len(value) > record.MaxValueLen,
		kind != record.KindPut && kind != record.KindDelete,
		id.PartitionID >= partitionCount, id.Epoch == 0, id.PartitionSequence == 0:
		return ApplyResult{}, ErrInvalidArgument
	case !e.cfg.Replica:
		return ApplyResult{}, ErrWrongProfile
	}
	own := &id // a private copy: the caller's value is never shared
	var result ApplyResult
	seq, err := e.mutate(ctx, kind, key, value, own, func() (bool, error) {
		write, already, err := e.applied.compare(own)
		if already {
			result = ApplyResult{Outcome: ApplyAlreadyApplied, MutationSequence: e.applied.mutationSequence}
		}
		return write, err
	})
	if err != nil {
		if seq != 0 {
			// Durable and applied; only a hook after the MemTable failed.
			return ApplyResult{Outcome: ApplyApplied, MutationSequence: seq}, err
		}
		return ApplyResult{}, err
	}
	if seq == 0 {
		return result, nil
	}
	return ApplyResult{Outcome: ApplyApplied, MutationSequence: seq}, nil
}

// partitionCount bounds partitionId (PI §16.1); it mirrors
// protocol.PartitionCount without importing the protocol package.
const partitionCount = 16

// compare applies the CP2 §12.2 rules to id against the last applied
// operation. write is true for the next operation, already for an exact
// duplicate of the last one; otherwise err says why id is refused.
func (a appliedState) compare(id *record.Replication) (write, already bool, err error) {
	if !a.known {
		return false, false, ErrIdentityUnknown
	}
	last := a.last
	if last == nil {
		return true, false, nil
	}
	switch {
	case id.PartitionID != last.PartitionID:
		return false, false, ErrPartitionMismatch
	case id.Epoch < last.Epoch:
		return false, false, ErrStaleEpoch
	case id.Epoch > last.Epoch:
		return false, false, ErrFutureEpoch
	case id.PartitionSequence == last.PartitionSequence:
		if id.Digest != last.Digest {
			return false, false, ErrOperationConflict
		}
		return false, true, nil
	case id.PartitionSequence < last.PartitionSequence:
		return false, false, ErrOldOperation
	case id.PartitionSequence-1 != last.PartitionSequence:
		return false, false, ErrSequenceGap
	}
	return true, false, nil
}

// LastApplied returns the identity of the last replicated operation this
// engine applied and the local sequence of that application, recovered
// from the WAL or from the highest published table (DESIGN.md, "Pamćenje
// identiteta operacije u mehanizmu"). ok is false when the engine has
// applied none; err is ErrIdentityUnknown when recovery could not tell
// (see recoverApplied). The startup
// cross-check (CP2 §13 step 7, replication/recover.go) compares it with
// the replication log: a COMMIT without APPLIED whose ID and digest equal
// it was applied before a crash and only needs its marker.
func (e *Engine) LastApplied() (id record.Replication, mutationSequence int64, ok bool, err error) {
	e.engineLock.RLock()
	defer e.engineLock.RUnlock()
	switch {
	case !e.applied.known:
		return record.Replication{}, 0, false, ErrIdentityUnknown
	case e.applied.last == nil:
		return record.Replication{}, 0, false, nil
	}
	return *e.applied.last, e.applied.mutationSequence, true, nil
}
