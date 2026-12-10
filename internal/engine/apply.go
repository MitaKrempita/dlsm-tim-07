// Owner: Paja (CP2 area C).
//
// apply.go is the engine side of applyCommitted (CP2 §12): the one entry
// through which a replica partition writes user data. It is a contract for
// now (CP2 task 0); task 6 fills the bodies.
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
// sequence of its first application (DESIGN.md, "Pamćenje identiteta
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

// errApplyNotImplemented marks the contract stub until CP2 task 6.
var errApplyNotImplemented = errors.New("engine: ApplyCommitted not implemented yet (CP2 area C, task 6)")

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
//
// The first operation of an engine with no L is accepted as given: the
// partition layer has checked it against the replication log, whose
// committed index is the authority on order (CP2 §16.2).
//
// Other errors are those of Put: *StorageIOError, *NotReadyError, a ctx
// error before a sequence is assigned, ErrInvalidArgument.
func (e *Engine) ApplyCommitted(ctx context.Context, id record.Replication, kind record.Kind, key, value []byte) (ApplyResult, error) {
	return ApplyResult{}, errApplyNotImplemented
}

// LastApplied returns the identity of the last replicated operation this
// engine applied and the local sequence of that application, recovered
// from the WAL and the published SSTables (DESIGN.md, "Pamćenje identiteta
// operacije u mehanizmu"). ok is false when the engine has applied none.
// The startup cross-check (CP2 §13 step 7, replication/recover.go) compares
// it with the replication log: a COMMIT without APPLIED whose ID and
// digest equal it was applied before a crash and only needs its marker.
func (e *Engine) LastApplied() (id record.Replication, mutationSequence int64, ok bool) {
	return record.Replication{}, 0, false
}
