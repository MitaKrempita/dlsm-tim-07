// Owner: Dimi.
//
// scan.go is the SCAN path over one view (spec §12): one iterator per
// source positioned through its index near start, a min-heap by key, all
// versions of the smallest key taken out before the decision, the highest
// MutationSequence wins, only PUT is emitted and counted toward limit, and
// every iterator that took part moves on. The caller (Engine.Scan, Boki)
// holds engineLock.RLock for the whole merge, so the view is stable
// (CLAUDE.md §7 "Brave"; §13.1): mutations wait, also through a PAUSE on
// scan.after-snapshot.before-merge.

package engine

import (
	"container/heap"
	"context"

	"dlsm/internal/failpoint"
	"dlsm/internal/record"
)

// fpScanBeforeMerge is reached after the view was taken and every source
// iterator opened, before the first key is merged (CLAUDE.md §6).
const fpScanBeforeMerge = "scan.after-snapshot.before-merge"

// scanCursor is one source with its current record.
type scanCursor struct {
	it  record.Iterator
	rec record.Record
}

// scanHeap orders cursors by current key; ties are broken by sequence so
// the newest version of a key is at the top, though the merge does not
// rely on it (it drains all versions of the key).
type scanHeap []*scanCursor

func (h scanHeap) Len() int { return len(h) }
func (h scanHeap) Less(i, j int) bool {
	if c := record.Compare(h[i].rec.Key, h[j].rec.Key); c != 0 {
		return c < 0
	}
	return h[i].rec.MutationSequence > h[j].rec.MutationSequence
}
func (h scanHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *scanHeap) Push(v any)   { *h = append(*h, v.(*scanCursor)) }
func (h *scanHeap) Pop() any {
	old := *h
	v := old[len(old)-1]
	*h = old[:len(old)-1]
	return v
}

// scanView merges the live records with start <= key < end from v and
// calls emit for each, in key order, until limit live keys were emitted
// or end is reached (§12.1). limit > 0. Tombstones are not emitted and do
// not count (CLAUDE.md §10-D13); end is never emitted. A source error
// stops the scan and is returned; records already emitted stand. emit
// receives slices that belong to the sources and are valid only during
// the call.
func scanView(ctx context.Context, v *view, start, end []byte, limit int, emit func(r record.Record)) (err error) {
	var cursors []*scanCursor
	defer func() {
		for _, c := range cursors {
			if closeErr := c.it.Close(); err == nil {
				err = closeErr
			}
		}
	}()
	open := func(it record.Iterator) error {
		c := &scanCursor{it: it}
		cursors = append(cursors, c)
		return nil
	}
	if v.active != nil {
		open(v.active.Iterator(start, end))
	}
	if v.immutable != nil {
		open(v.immutable.Iterator(start, end))
	}
	for _, t := range v.tables {
		it, err := t.Scan(start, end)
		if err != nil {
			return err
		}
		open(it)
	}
	if err := failpoint.Hit(ctx, fpScanBeforeMerge); err != nil {
		return err
	}

	h := make(scanHeap, 0, len(cursors))
	for _, c := range cursors {
		ok, err := advance(c)
		if err != nil {
			return err
		}
		if ok {
			h = append(h, c)
		}
	}
	heap.Init(&h)

	emitted := 0
	for h.Len() > 0 && emitted < limit {
		if err := ctx.Err(); err != nil {
			return err
		}
		top := h[0]
		key := top.rec.Key
		winner := top.rec
		// Take out every version of the smallest key before deciding
		// (CLAUDE.md §7 "SCAN"), then move each participant on.
		var took []*scanCursor
		for h.Len() > 0 && record.Compare(h[0].rec.Key, key) == 0 {
			c := heap.Pop(&h).(*scanCursor)
			if c.rec.MutationSequence > winner.MutationSequence {
				winner = c.rec
			}
			took = append(took, c)
		}
		if winner.Kind == record.KindPut {
			emit(winner)
			emitted++
		}
		for _, c := range took {
			ok, err := advance(c)
			if err != nil {
				return err
			}
			if ok {
				heap.Push(&h, c)
			}
		}
	}
	return nil
}

// advance moves c to its next record; ok is false at the end of the
// source. A source error is returned, never treated as an end (I7).
func advance(c *scanCursor) (ok bool, err error) {
	if !c.it.Next() {
		return false, c.it.Err()
	}
	c.rec = c.it.Record()
	return true, nil
}
