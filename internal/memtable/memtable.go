// Owner: Boki.
//
// memtable.go is the in-memory ordered table of one generation (spec §10):
// a sorted slice searched with slices.BinarySearchFunc (CLAUDE.md §2). It
// is not safe for concurrent use on its own: the engine calls Apply only
// under the engineLock write lock and the readers only under its read
// lock (DESIGN.md, "Vlasništvo nad bravama i redosled brava"). Only the
// signatures are agreed so far; the bodies come with task 2.

package memtable

import "dlsm/internal/record"

// MemTable holds at most one record per key: the one with the highest
// MutationSequence it was given.
type MemTable struct {
	// Fields come with task 2.
}

// New returns an empty MemTable of the given generation (§14.2: the
// first is 1).
func New(memtableGeneration int64) *MemTable {
	panic("memtable: New not implemented (task 2)")
}

// MemtableGeneration returns the generation given to New.
func (m *MemTable) MemtableGeneration() int64 {
	panic("memtable: MemtableGeneration not implemented (task 2)")
}

// Apply stores r unless the table already holds a record for r.Key with a
// higher MutationSequence: the sequence decides, never the call order
// (§9.1 step 8, API-004). Replacing a record subtracts its entryBytes and
// adds the new ones (CLAUDE.md §10-C2). m keeps r's slices, so the caller
// passes a copy it does not reuse (record.Clone).
func (m *MemTable) Apply(r record.Record) {
	panic("memtable: Apply not implemented (task 2)")
}

// Get returns the record for key. found is true also for a tombstone:
// the engine compares it with older sources by sequence (I3, I8).
func (m *MemTable) Get(key []byte) (r record.Record, found bool) {
	panic("memtable: Get not implemented (task 2)")
}

// Iterator returns the records with start <= key < end in ascending key
// order, positioned by binary search, not from the first entry (§12.1
// step 2). A nil start means the first key and a nil end means past the
// last (flush reads the whole table this way).
func (m *MemTable) Iterator(start, end []byte) record.Iterator {
	panic("memtable: Iterator not implemented (task 2)")
}

// EntryCount returns the number of stored records, tombstones and empty
// values included (§24).
func (m *MemTable) EntryCount() int64 {
	panic("memtable: EntryCount not implemented (task 2)")
}

// LogicalBytes returns the sum of entryBytes = 32 + len(key) + len(value)
// over stored records (§10; 0 for the value of a tombstone).
func (m *MemTable) LogicalBytes() int64 {
	panic("memtable: LogicalBytes not implemented (task 2)")
}

// SequenceRange returns the lowest and highest stored MutationSequence;
// ok is false for an empty table (§24: null in status).
func (m *MemTable) SequenceRange() (minSequence, maxSequence int64, ok bool) {
	panic("memtable: SequenceRange not implemented (task 2)")
}
