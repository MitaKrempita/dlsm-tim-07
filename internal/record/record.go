// Owner: Boki.
//
// record.go defines the internal record that every layer passes around:
// WAL replay, MemTable, SSTable, flush and compaction, together with key
// validation and key order.

package record

import (
	"bytes"
	"strconv"
)

// Kind is the operation a record carries. The values are the WAL encoding
// (FORMAT.md, "Okvir zapisa"), so a frame kind byte converts without a
// table.
type Kind uint8

const (
	KindPut    Kind = 1
	KindDelete Kind = 2
)

// String returns "PUT" or "DELETE", for logs and inspectors. Any other
// value prints as "Kind(n)", so a bad kind byte stays visible.
func (k Kind) String() string {
	switch k {
	case KindPut:
		return "PUT"
	case KindDelete:
		return "DELETE"
	}
	return "Kind(" + strconv.Itoa(int(k)) + ")"
}

// Key and value limits (CLAUDE.md §6, PI §17.4).
const (
	MaxKeyLen   = 128
	MaxValueLen = 262144
)

// Record is one internal version of a key (spec §6). For one key the
// record with the highest MutationSequence wins in every source (I3); a
// winning DELETE means the key is absent.
//
// Kind, never Value being nil or empty, tells a tombstone from an empty
// value (CLAUDE.md §10-B15): a DELETE has len(Value) == 0, and so does an
// empty PUT.
//
// Record travels whole through WAL replay, MemTable, flush and compaction;
// none of them rebuilds it from its fields. A later checkpoint may add
// fields (spec §2.1); code that copies or passes a Record keeps working.
type Record struct {
	Key              []byte
	MutationSequence int64 // 1..2^63-1, assigned under engineLock (§9.1 step 4)
	Kind             Kind
	Value            []byte // empty for KindDelete

	// Replication is the identity of the replicated operation whose first
	// local application wrote this record (CP2 §12.1), nil for a
	// standalone PUT or DELETE. It travels with the record through the
	// WAL, the MemTable, flush and compaction and never takes part in
	// choosing a winner: MutationSequence alone does that (I3, CP2 §12.3).
	// The pointed-to value is never changed after the record is made, so
	// copies of a Record may share it.
	Replication *Replication
}

// Replication is the replication identity a record carries (CP2 §12.1):
// the operation ID (partitionId, epoch, partitionSequence) and the
// operation digest. It mirrors protocol.OperationID and protocol.Digest
// field for field; it is declared here because protocol imports record.
// PartitionSequence is the partition's sequence space, never compared
// with or mixed into MutationSequence (CLAUDE.md §2, CP2 §8).
type Replication struct {
	PartitionID       uint32
	Epoch             uint64 // partitionEpoch, from the ID of the committed operation
	PartitionSequence uint64
	Digest            [32]byte // SHA-256 of the canonical mutation (CP2 §14.2)
}

// Tombstone reports whether r is a DELETE.
func (r Record) Tombstone() bool {
	return r.Kind == KindDelete
}

// Clone returns r with Key and Value copied into new memory, so the result
// shares no bytes with a request or block buffer (CLAUDE.md §10-A18).
// An empty Value may come back nil; Kind still says it is a PUT.
// Replication stays shared: it is never changed after the record is made.
func (r Record) Clone() Record {
	r.Key = append([]byte(nil), r.Key...)
	r.Value = append([]byte(nil), r.Value...)
	return r
}

// ValidKey reports whether key is 1..MaxKeyLen bytes of [A-Za-z0-9._~-].
// "." and ".." are valid keys.
func ValidKey(key []byte) bool {
	if len(key) < 1 || len(key) > MaxKeyLen {
		return false
	}
	for _, c := range key {
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9':
		case c == '.', c == '_', c == '~', c == '-':
		default:
			return false
		}
	}
	return true
}

// Iterator walks the records of one source (a MemTable or an SSTable) in
// strictly ascending key order, one record per key (spec §12). It lives
// here, in a package every source can import, so that memtable and
// sstable return the same type and the engine merges them without
// importing back (internal/engine/contracts.go).
//
//	for it.Next() {
//		r := it.Record()
//	}
//	if err := it.Err(); err != nil { ... }
//	it.Close()
type Iterator interface {
	// Next advances to the next record. It returns false at the end of
	// the source or on an error; Err tells which.
	Next() bool
	// Record returns the current record. Key and Value may alias a block
	// or MemTable buffer and are valid only until the next Next or Close;
	// whoever keeps them copies them (CLAUDE.md §10-A18).
	Record() Record
	// Err returns the error that stopped Next, nil at a clean end. A bad
	// block CRC or a short read is an error, never an early end (I7).
	Err() error
	// Close releases what the iterator holds. It is safe to call twice.
	Close() error
}

// Compare orders keys as unsigned bytes (spec §4) and returns -1, 0 or +1.
func Compare(a, b []byte) int {
	return bytes.Compare(a, b)
}
