// Owner: Boki.
//
// view.go is the set of sources a reader sees (spec §11, §12.1 step 1):
// the active MemTable, the immutable one if any, and the published
// SSTables of the current manifest. GET (read.go) and SCAN (scan.go, Dimi)
// read through it; rotation (rotate.go, Paja) and publications
// (PublishMaintenanceLocked for Mita's flush and compaction) replace it.

package engine

import (
	"dlsm/internal/manifest"
	"dlsm/internal/memtable"
)

// view is replaced as a whole, never edited, except that the active
// MemTable takes mutations under the engineLock write lock. Rotation and
// every publication (flush, compaction) build a new view and swap the
// pointer under the write lock, after the manifest is durable (§18.1 step
// 5, CLAUDE.md §10-E6).
//
// A reader holds engineLock.RLock from taking the view to the end of its
// read and uses no view after RUnlock (CLAUDE.md §7, "Brave"; §11 "Brave i
// životni vek čitalaca"). That is the readers' lifetime protection: the
// active MemTable changes in place, so a view kept past RUnlock is not a
// snapshot, and compaction deletes an input file only after the view that
// holds it was swapped out under the write lock, when no reader can still
// hold it (CLAUDE.md §10-D14, F5).
type view struct {
	// active receives every new mutation. Never nil once READY.
	active *memtable.MemTable
	// immutable is the frozen generation waiting for flush, nil when there
	// is none (at most one, CLAUDE.md §10-C1). It stays in the view until
	// its flush is published (C7).
	immutable *memtable.MemTable
	// tables are the SSTables of the published manifest, opened and
	// validated, in ascending tableId. The order is for status only: the
	// winner of a key is chosen by MutationSequence, never by table order
	// (CLAUDE.md §10-D8).
	tables []Table
	// manifest is the published manifest the tables came from, so a view
	// always names one manifest; its SSTables are in ascending tableId,
	// entry i describing tables[i]. Never modified.
	manifest manifest.Manifest
}

// viewLocked returns the current view, nil before recovery has built one.
// The caller holds engineLock, read or write, and does not use the result
// after releasing it.
func (e *Engine) viewLocked() *view {
	return e.view
}

// setViewLocked replaces the whole view. The caller holds engineLock for
// writing, so no reader holds the old view any more; the old view is never
// changed afterwards.
func (e *Engine) setViewLocked(v *view) {
	e.view = v
}

// maxSequence is the highest sequence visible through v, tombstones
// included: in the active and immutable MemTables and in the published
// tables (lastAcceptedSequence, §24; MaintenanceView.MaxSequence).
func (v *view) maxSequence() int64 {
	var highest int64
	for _, m := range []*memtable.MemTable{v.active, v.immutable} {
		if m == nil {
			continue
		}
		if _, maxSequence, ok := m.SequenceRange(); ok {
			highest = max(highest, maxSequence)
		}
	}
	for _, t := range v.manifest.SSTables {
		highest = max(highest, t.MaxSequence)
	}
	return highest
}
