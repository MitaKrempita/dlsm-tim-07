// Owner: Dimi.
//
// read.go is the GET path over one view (spec §11): active MemTable, then
// the immutable one, then the published SSTables. The caller (Engine.Get,
// Boki) holds engineLock.RLock from taking the view to the return, checks
// the lifecycle and maps the result to the API: a tombstone or a miss is
// 404 NOT_FOUND, a table error is 500 STORAGE_IO (I7).

package engine

import (
	"context"

	"dlsm/internal/record"
)

// lookupView finds the winning version of key in v (I3). found is true
// also for a tombstone (I8), so the caller distinguishes a deletion from
// an absent key by r.Kind. A hit is only a candidate (§11.1): a later
// source is skipped only when its sequence range proves it cannot hold a
// higher MutationSequence, and among the rest the highest sequence wins,
// never the source or table order (CLAUDE.md §10-D8). An error from a
// table is returned as it is.
func lookupView(v *view, key []byte) (r record.Record, found bool, err error) {
	consider := func(c record.Record) {
		if !found || c.MutationSequence > r.MutationSequence {
			r, found = c, true
		}
	}
	if v.active != nil {
		if c, ok := v.active.Get(key); ok {
			consider(c)
		}
	}
	if v.immutable != nil {
		if _, maxSeq, ok := v.immutable.SequenceRange(); ok && (!found || maxSeq > r.MutationSequence) {
			if c, ok := v.immutable.Get(key); ok {
				consider(c)
			}
		}
	}
	for _, t := range v.tables {
		if found && t.MaxSequence() <= r.MutationSequence {
			continue
		}
		c, ok, err := t.Get(key)
		if err != nil {
			return record.Record{}, false, err
		}
		if ok {
			consider(c)
		}
	}
	return r, found, nil
}

// Observation is one GET together with its observation point (CP2 §23.2
// step 4). Value is a fresh copy; Found is false for a tombstone or an
// absent key, and then Value is nil and MutationSequence is 0.
// ObservedThrough is the highest local mutationSequence applied in the view
// the read used: every mutation with a lower or equal sequence is visible,
// none above it is. A replica's primary-read handler returns it as the
// local engine's observation sequence next to the captured commit/applied
// pair.
type Observation struct {
	Value            []byte
	Found            bool
	MutationSequence int64
	ObservedThrough  int64
}

// GetObserved is Get (spec §11, I3) that also reports the observation
// point. It holds engineLock.RLock from taking the view to the return, so
// ObservedThrough is exactly the last sequence a writer assigned: writers
// assign it and apply the mutation under the write lock (§13.1). Errors are
// those of Get: ErrInvalidArgument, *NotReadyError, *StorageIOError (I7).
func (e *Engine) GetObserved(ctx context.Context, key []byte) (Observation, error) {
	if !record.ValidKey(key) {
		return Observation{}, ErrInvalidArgument
	}
	e.engineLock.RLock()
	defer e.engineLock.RUnlock()
	if lifecycle := e.Lifecycle(); lifecycle != LifecycleReady {
		return Observation{}, &NotReadyError{Lifecycle: lifecycle}
	}
	obs := Observation{ObservedThrough: e.nextSequence - 1}
	r, found, err := lookupView(e.view, key)
	if err != nil {
		return Observation{}, e.readFailed("sstable.get", err)
	}
	if !found || r.Kind == record.KindDelete {
		return obs, nil
	}
	obs.Found = true
	obs.MutationSequence = r.MutationSequence
	obs.Value = append(make([]byte, 0, len(r.Value)), r.Value...)
	return obs, nil
}
