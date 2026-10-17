// Owner: Boki.
//
// memtable.go is the in-memory ordered table of one generation (spec §10):
// a sorted slice searched with slices.BinarySearchFunc (CLAUDE.md §2). It
// is not safe for concurrent use on its own: the engine calls Apply only
// under the engineLock write lock and the readers only under its read
// lock (DESIGN.md, "Vlasništvo nad bravama i redosled brava"). A frozen
// table is never written again, so it may be read without the lock once
// the reference was taken under it (flush, §13.1).
//
// A MemTable never writes into the bytes of a stored record: Apply stores
// its own copy, and replacing a key puts a new record in the slot while
// the old Key and Value slices stay untouched. That is why Get and the
// iterator return the table's slices without copying: a reader that keeps
// them after releasing engineLock still sees the old, unchanged bytes.
// This holds for the bytes of one returned record only; the set of
// records in the active table after RUnlock is not a snapshot (DESIGN.md,
// rule 7).

package memtable

import (
	"slices"

	"dlsm/internal/record"
)

// MemTable holds at most one record per key: the one with the highest
// MutationSequence it was given.
type MemTable struct {
	memtableGeneration int64
	// entries is strictly ascending by Key (record.Compare), one per key.
	entries      []record.Record
	logicalBytes int64
	// minSequence and maxSequence are meaningful only when entries is not
	// empty.
	minSequence int64
	maxSequence int64
	frozen      bool
}

// New returns an empty MemTable of the given generation (§14.2: the
// first is 1).
func New(memtableGeneration int64) *MemTable {
	return &MemTable{memtableGeneration: memtableGeneration}
}

// MemtableGeneration returns the generation given to New.
func (m *MemTable) MemtableGeneration() int64 {
	return m.memtableGeneration
}

// entryBytes is 32 + len(key) + len(stored value), with 0 for the value of
// a tombstone (§10). Kind decides, not the length of Value (CLAUDE.md
// §10-B15).
func entryBytes(r record.Record) int64 {
	n := int64(32 + len(r.Key))
	if !r.Tombstone() {
		n += int64(len(r.Value))
	}
	return n
}

// search returns the index of key, or where it would be inserted, and
// whether it is present.
func (m *MemTable) search(key []byte) (int, bool) {
	return slices.BinarySearchFunc(m.entries, key, func(e record.Record, k []byte) int {
		return record.Compare(e.Key, k)
	})
}

// Apply stores a copy of r (record.Clone, CLAUDE.md §10-A18) unless the
// table already holds a record for r.Key with an equal or higher
// MutationSequence: the sequence decides, never the call order (§9.1 step
// 8, API-004). A rejected r is neither copied nor stored. Replacing a
// record subtracts its entryBytes and adds the new ones (CLAUDE.md
// §10-C2). The caller may change or reuse r's slices after the call.
//
// Apply on a frozen table is a programming error and panics (CLAUDE.md
// §10-C8); on the write path that makes the engine FAILED (§10-H5).
func (m *MemTable) Apply(r record.Record) {
	if m.frozen {
		panic("memtable: Apply on a frozen table")
	}
	i, found := m.search(r.Key)
	if !found {
		m.entries = slices.Insert(m.entries, i, r.Clone())
		m.logicalBytes += entryBytes(r)
		if len(m.entries) == 1 {
			m.minSequence, m.maxSequence = r.MutationSequence, r.MutationSequence
			return
		}
		m.minSequence = min(m.minSequence, r.MutationSequence)
		m.maxSequence = max(m.maxSequence, r.MutationSequence)
		return
	}
	old := m.entries[i]
	if r.MutationSequence <= old.MutationSequence {
		return
	}
	m.entries[i] = r.Clone()
	m.logicalBytes += entryBytes(r) - entryBytes(old)
	m.maxSequence = max(m.maxSequence, r.MutationSequence)
	if old.MutationSequence == m.minSequence {
		m.minSequence = m.entries[0].MutationSequence
		for _, e := range m.entries[1:] {
			m.minSequence = min(m.minSequence, e.MutationSequence)
		}
	}
}

// Get returns the record for key. found is true also for a tombstone:
// the engine compares it with older sources by sequence (I3, I8). Key and
// Value belong to the table: the caller does not change them, and they
// stay unchanged when the key is later replaced.
func (m *MemTable) Get(key []byte) (r record.Record, found bool) {
	i, found := m.search(key)
	if !found {
		return record.Record{}, false
	}
	return m.entries[i], true
}

// Iterator returns the records with start <= key < end in ascending key
// order, positioned by binary search, not from the first entry (§12.1
// step 2). A nil start means the first key and a nil end means past the
// last (flush reads the whole table this way). The iterator is valid while
// the table does not change: for the active table only while the caller
// holds engineLock (read or write), for a frozen one always. Returned Key
// and Value belong to the table, as for Get.
func (m *MemTable) Iterator(start, end []byte) record.Iterator {
	pos := 0
	if start != nil {
		pos, _ = m.search(start)
	}
	return &iterator{entries: m.entries, pos: pos - 1, end: end}
}

// iterator walks a slice header taken when it was created.
type iterator struct {
	entries []record.Record
	pos     int // current index; one before the first record until Next
	end     []byte
	done    bool
}

func (it *iterator) Next() bool {
	if it.done {
		return false
	}
	it.pos++
	if it.pos >= len(it.entries) || (it.end != nil && record.Compare(it.entries[it.pos].Key, it.end) >= 0) {
		it.done = true
		return false
	}
	return true
}

func (it *iterator) Record() record.Record {
	if it.done || it.pos < 0 {
		return record.Record{}
	}
	return it.entries[it.pos]
}

func (it *iterator) Err() error { return nil }

func (it *iterator) Close() error {
	it.done = true
	return nil
}

// EntryCount returns the number of stored records, tombstones and empty
// values included (§24).
func (m *MemTable) EntryCount() int64 {
	return int64(len(m.entries))
}

// LogicalBytes returns the sum of entryBytes = 32 + len(key) + len(value)
// over stored records (§10; 0 for the value of a tombstone).
func (m *MemTable) LogicalBytes() int64 {
	return m.logicalBytes
}

// SequenceRange returns the lowest and highest stored MutationSequence;
// ok is false for an empty table (§24: null in status). A replaced record
// no longer counts, so the minimum can move up; the maximum is always the
// highest sequence ever applied, because that record cannot be replaced.
// Both match the minSequence and maxSequence of the SSTable a flush of
// this table produces.
func (m *MemTable) SequenceRange() (minSequence, maxSequence int64, ok bool) {
	if len(m.entries) == 0 {
		return 0, 0, false
	}
	return m.minSequence, m.maxSequence, true
}

// Freeze makes the table immutable (§10.1 step 2): every later Apply
// panics. The engine calls it under the engineLock write lock in the same
// critical section that installs the new active pair, so no writer can
// still hold this table as active (CLAUDE.md §10-C8). A second call has
// no effect.
func (m *MemTable) Freeze() {
	m.frozen = true
}

// Frozen reports whether Freeze was called.
func (m *MemTable) Frozen() bool {
	return m.frozen
}
