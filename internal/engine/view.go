// Owner: Boki.
//
// view.go is the set of sources a reader sees (spec §11, §12.1 step 1):
// the active MemTable, the immutable one if any, and the published
// SSTables of the current manifest. GET (read.go) and SCAN (scan.go, Dimi)
// read through it; flush and compaction (flush.go, compact.go, Mita)
// replace it. Only the type and its accessor are agreed so far.

package engine

import "dlsm/internal/memtable"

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
	// manifestGeneration and flushedThroughSequence are those of the
	// manifest the tables came from, so a view always names one manifest.
	manifestGeneration     int64
	flushedThroughSequence int64
}

// viewLocked returns the current view. The caller holds engineLock, read
// or write, and does not use the result after releasing it.
func (e *Engine) viewLocked() *view {
	panic("engine: viewLocked not implemented (task 3)")
}
