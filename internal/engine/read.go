// Owner: Dimi.
//
// read.go is the GET path over one view (spec §11): active MemTable, then
// the immutable one, then the published SSTables. The caller (Engine.Get,
// Boki) holds engineLock.RLock from taking the view to the return, checks
// the lifecycle and maps the result to the API: a tombstone or a miss is
// 404 NOT_FOUND, a table error is 500 STORAGE_IO (I7).

package engine

import "dlsm/internal/record"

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
