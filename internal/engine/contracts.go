// Owner: Boki (proposals for Dimi and Mita).
//
// contracts.go states what the engine expects from internal/sstable (Dimi)
// and the implemented internal/manifest API (Mita). The SSTable contract
// is agreed with Dimi and implemented by internal/sstable (tableio.go).
//
// The engine imports sstable and manifest, never the other way round. A Go
// interface is satisfied only when the method signatures match exactly, so
// a type from sstable can satisfy an interface declared here only if its
// methods use standard types and types of packages sstable may import:
// record (record.Record, record.Iterator) and stats. That is why
// record.Iterator lives in internal/record. The manifest contract needs
// data types (the manifest and its table entries) that only
// internal/manifest owns; its implemented functions are listed below.

package engine

import "dlsm/internal/record"

// Table is one open, validated, published SSTable as the view holds it.
// Dogovoreno; Dimi saglasan: *sstable.Table satisfies it (tableio.go,
// contracts_test.go).
//
// The metadata methods return the values validated when the table was
// opened (CLAUDE.md §10-D11, D17); recovery compares them with the
// manifest entry and a difference is MANIFEST_TABLE_MISMATCH. Reads count
// the §24 counters at their boundaries; the table gets *stats.Counters
// when it is opened. A table is used only under engineLock.RLock through
// a view (view.go), so it may be read by several readers at once and
// reads with ReadAt (CLAUDE.md §10-A9).
type Table interface {
	TableID() int64
	File() string // final name, sst-<tableId, 20 digits>.sst
	MinKey() []byte
	MaxKey() []byte
	MinSequence() int64
	MaxSequence() int64
	EntryCount() int64 // tombstones and empty values included
	SizeBytes() int64

	// Get looks key up as spec §11.2 says: key range, Bloom filter, sparse
	// index, at most one data block, CRC, search in the block. found is
	// true also for a tombstone (I8); the engine picks the winner by
	// sequence. A key outside [MinKey, MaxKey] reads nothing and is not a
	// Bloom skip (CLAUDE.md §10-D5). A bad CRC or short read is an error
	// that reports StorageIO, never found == false (I7).
	Get(key []byte) (r record.Record, found bool, err error)

	// Scan returns the records with start <= key < end, positioned through
	// the sparse index near start, never from block 0 (§12.1 step 2), and
	// reads no block past end. Blocks count as rangeScanBlocksRead too.
	Scan(start, end []byte) (record.Iterator, error)

	// All returns every record from the first block, for compaction input
	// (§20.2). Blocks count only as sstableDataBlocksRead.
	All() (record.Iterator, error)

	// Close releases the file. The engine calls it when no view holds the
	// table any more, before deleting a retired input (§20.3 step 9).
	Close() error
}

// categorized is implemented by errors from wal, sstable and manifest that
// carry a stable fatal category for lastFatalError.code and the log field
// "category" (CLAUDE.md §10-G13), e.g. DATA_BLOCK or MANIFEST_INVALID.
// Like StorageIO and NotReady, the engine checks the behaviour with
// errors.As, so those packages do not import the engine. Dimi saglasan:
// wal, manifest and sstable (sstable.CorruptionError) expose it.
type categorized interface {
	error
	Category() string
}

// The engine calls internal/sstable only through TableStore (tableio.go):
// sstable.OpenSized for the view and recovery steps 4 and 14 (streaming
// validation; only the sparse index and the Bloom filter stay in memory,
// loaded from the file, never rebuilt), sstable.Validate for
// manifest.TableValidator, and sstable.NewBuilder with Finalize for flush
// and compaction (temporary file in lsm/tmp/, the same streaming
// validation, sync, rename without replace, sync of sst/; §17.6,
// CLAUDE.md §10-D17). An error reports Category(): HEADER, DATA_BLOCK,
// INDEX, BLOOM, FOOTER or TRUNCATED_REGION.

// Manifest publication uses internal/manifest's implemented API:
//
//	Load(dataDir string) (Manifest, error)
//	ValidateReferences(dataDir string, m Manifest, validateTable TableValidator) error
//	Publish(ctx context.Context, dataDir string, next Manifest, counters *stats.Counters) error
//
// dataDir is the instance root, not lsm/. The snapshot and entries are
// manifest.Manifest and manifest.Table. Validation errors expose Category().
// PublicationError.Renamed marks an uncertain publication that requires FAILED.
// MaintenanceHost and TableIO in maintenance.go are the implemented maintenance
// contracts. record.Iterator is shared with MemTable and SSTable inputs.
