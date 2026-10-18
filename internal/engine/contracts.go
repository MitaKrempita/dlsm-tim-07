// Owner: Boki (proposals for Dimi and Mita).
//
// contracts.go states what the engine expects from internal/sstable (Dimi)
// and the implemented internal/manifest API (Mita). The SSTable reader
// contract is still a proposal awaiting Dimi.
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
// Predlog, čeka Dimija.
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
// errors.As, so those packages do not import the engine. Predlog, čeka
// Dimija; wal and manifest already expose it.
type categorized interface {
	error
	Category() string
}

// Predlog, čeka Dimija: functions of internal/sstable the engine calls.
//
//	// Open opens the final table file at path and validates it by
//	// streaming (CLAUDE.md §10-D11): header, every block with its CRC and
//	// key order, sparse index, Bloom filter, footer. Only the sparse index
//	// and the filter stay in memory, loaded from the file, never rebuilt
//	// (§21.1 step 14). An error reports Category(): DATA_BLOCK, INDEX,
//	// BLOOM, FOOTER or TRUNCATED_REGION. Validation reads count in c.
//	func Open(path string, c *stats.Counters) (*Table, error)
//
//	// Build writes it, ascending by key, to the temporary file tmpPath in
//	// lsm/tmp/ (§17.6): blocks of about 4096 B, sparse index, Bloom filter
//	// sized for expectedEntries (CLAUDE.md §11), footer; then runs the same
//	// streaming validation as Open on the file (CLAUDE.md §10-D17) and
//	// returns its metadata. It rejects input that is not strictly
//	// ascending (D1). It does not sync or rename: a TableIO adapter must
//	// complete those steps in TableBuilder.Finalize exactly once.
//	func Build(ctx context.Context, tmpPath string, tableID int64,
//		expectedEntries int64, it record.Iterator, c *stats.Counters) (Meta, error)
//
// *sstable.Table then satisfies Table; a test in this package checks it
// with var _ Table = (*sstable.Table)(nil).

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
