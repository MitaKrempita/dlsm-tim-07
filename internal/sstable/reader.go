// Owner: Dimi.
//
// reader.go is the open table (spec §11.2, §12.1 step 2, §17.4). Open
// validates the whole file with the startup walk and keeps only the sparse
// index and the Bloom filter in memory, loaded from the file, never
// rebuilt (§21.1 step 14). Get reads at most one data block: key range,
// Bloom filter, binary search of the index, one ReadAt, CRC, search in the
// block. Scan positions through the index near start and reads blocks in
// order, never from block 0. Every block is validated again when it is
// read (§17.3); a failure is a CorruptionError, never "not found" (I7).
// Reads use ReadAt, so one table serves several readers (CLAUDE.md
// §10-A9). *Table satisfies engine.Table. A Table is read in the one
// format version of its Format (FORMAT.md, "Identitet operacije u SSTable
// zapisu"); the package-level Open, OpenSized and Validate read version 1.

package sstable

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"dlsm/internal/record"
	"dlsm/internal/stats"
)

// Table is one open, validated table.
type Table struct {
	f     *os.File
	l     layout
	file  string
	size  int64
	meta  Meta
	index []indexEntry
	bloom *bloomFilter
	stats *stats.Counters
	// last is the identity of the record with the highest mutationSequence
	// (lastSeq), nil in a version 1 table (walk.go).
	last    *record.Replication
	lastSeq int64
}

// Open is Standalone.Open: a version 1 table, the CP1 format.
func Open(path string, c *stats.Counters) (*Table, error) {
	return Standalone.Open(path, c)
}

// OpenSized is Standalone.OpenSized.
func OpenSized(path string, sizeBytes int64, c *stats.Counters) (*Table, error) {
	return Standalone.OpenSized(path, sizeBytes, c)
}

// Validate is Standalone.Validate.
func Validate(path string, sizeBytes int64, c *stats.Counters) (Meta, error) {
	return Standalone.Validate(path, sizeBytes, c)
}

// Open opens and fully validates the table file at path (CLAUDE.md
// §10-D11) as a table of f's version. Validation reads count in c (§24:
// startup validation counts); nil disables counting. The error of an
// invalid file is a *CorruptionError with its category; a table of
// another version is FOOTER.
func (f Format) Open(path string, c *stats.Counters) (*Table, error) {
	return f.OpenSized(path, 0, c)
}

// OpenSized is Open for a table the manifest declares with sizeBytes
// (spec §18.2): a file shorter than that is TRUNCATED_REGION, not FOOTER
// (CLAUDE.md §10-G13). sizeBytes 0 means unknown. The caller compares the
// returned Meta with the manifest entry; a longer file shows up there as
// a size mismatch.
func (fm Format) OpenSized(path string, sizeBytes int64, c *stats.Counters) (*Table, error) {
	l, err := fm.layout()
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	name := filepath.Base(path)
	if !st.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("sstable %s: not a regular file", name)
	}
	nameID, _ := ParseTableFileName(name)
	w := &walker{r: f, l: l, size: st.Size(), expected: sizeBytes, file: name, nameTableID: nameID, stats: c}
	if err := w.run(); err != nil {
		f.Close()
		return nil, err
	}
	return &Table{f: f, l: l, file: name, size: st.Size(), meta: w.footer.meta(st.Size()), index: w.index, bloom: w.bloom, stats: c,
		last: w.lastIdentity, lastSeq: w.lastSeq}, nil
}

// Validate fully validates the table at path and returns its metadata
// without keeping it open: recovery step 4 and inspect manifest use it
// through engine.TableValidator.
func (f Format) Validate(path string, sizeBytes int64, c *stats.Counters) (Meta, error) {
	t, err := f.OpenSized(path, sizeBytes, c)
	if err != nil {
		return Meta{}, err
	}
	meta := t.Meta()
	return meta, t.Close()
}

// Meta returns the validated metadata.
func (t *Table) Meta() Meta { return t.meta }

// engine.Table metadata methods (internal/engine/contracts.go).

func (t *Table) TableID() int64     { return t.meta.TableID }
func (t *Table) File() string       { return t.meta.File }
func (t *Table) MinKey() []byte     { return []byte(t.meta.MinKey) }
func (t *Table) MaxKey() []byte     { return []byte(t.meta.MaxKey) }
func (t *Table) MinSequence() int64 { return t.meta.MinSequence }
func (t *Table) MaxSequence() int64 { return t.meta.MaxSequence }
func (t *Table) EntryCount() int64  { return t.meta.EntryCount }
func (t *Table) SizeBytes() int64   { return t.meta.SizeBytes }

// BlockCount returns the number of data blocks.
func (t *Table) BlockCount() int64 { return int64(len(t.index)) }

// LastIdentity returns the replication identity of the record with the
// highest mutationSequence in this table and that sequence: the last
// replicated operation the table holds (CP2 §12.2, §12.3). ok is false for
// a version 1 table, whose records carry no identity. The value was
// collected by the validating walk at Open, so no block is read again.
func (t *Table) LastIdentity() (id record.Replication, mutationSequence int64, ok bool) {
	if t.last == nil {
		return record.Replication{}, 0, false
	}
	return *t.last, t.lastSeq, true
}

// MayContain is the Bloom filter answer for key, without counters: the
// component-level probe of SST-002 (through inspect) and of tests. Get
// consults the filter itself.
func (t *Table) MayContain(key []byte) bool { return t.bloom.mayContain(key) }

// Get looks key up (spec §11.2). found is true also for a tombstone; the
// engine picks the winner by sequence (I3, I8). A key outside
// [MinKey, MaxKey] reads nothing and consults no filter (CLAUDE.md
// §10-D5). A Bloom negative counts bloomNegativeSkips and reads no block;
// a positive counts bloomPositiveProbes and reads exactly one block. The
// returned Key and Value belong to the caller.
func (t *Table) Get(key []byte) (r record.Record, found bool, err error) {
	if record.Compare(key, []byte(t.meta.MinKey)) < 0 || record.Compare(key, []byte(t.meta.MaxKey)) > 0 {
		return r, false, nil
	}
	if !t.bloom.mayContain(key) {
		inc(t.stats, stats.BloomNegativeSkips)
		return r, false, nil
	}
	inc(t.stats, stats.BloomPositiveProbes)
	i := blockFor(t.index, key)
	if i < 0 {
		// key >= MinKey == index[0].firstKey, so this cannot happen on a
		// validated table; reading block 0 keeps the invariant "at most
		// one block" either way.
		i = 0
	}
	recs, err := t.readBlock(i, false)
	if err != nil {
		return r, false, err
	}
	for _, rec := range recs {
		switch c := record.Compare(rec.Key, key); {
		case c == 0:
			return rec, true, nil
		case c > 0:
			return r, false, nil
		}
	}
	return r, false, nil
}

// readBlock loads and validates block i. A short read or a region outside
// the file is TRUNCATED_REGION, a bad frame or CRC DATA_BLOCK; the block
// counts only when its bytes were read. Returned records alias a fresh
// buffer, so they stay valid after the next read.
func (t *Table) readBlock(i int, scan bool) ([]record.Record, error) {
	e := t.index[i]
	if e.offset+e.length > t.size {
		return nil, &CorruptionError{Code: CategoryTruncatedRegion, File: t.file, Region: "block", Offset: e.offset, Reason: "region exceeds the file size"}
	}
	frame := make([]byte, e.length)
	if _, err := t.f.ReadAt(frame, e.offset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, &CorruptionError{Code: CategoryTruncatedRegion, File: t.file, Region: "block", Offset: e.offset, Reason: "short read"}
		}
		return nil, err
	}
	blockRead(t.stats, e.length, scan)
	recs, reason := decodeBlock(frame, e.firstKey, nil, t.l)
	if reason != "" {
		return nil, &CorruptionError{Code: CategoryDataBlock, File: t.file, Region: "block", Offset: e.offset, Reason: reason}
	}
	return recs, nil
}

// Scan returns the records with start <= key < end in key order (spec
// §12.1 step 2). A nil start means the first key, a nil end means past
// the last. The iterator positions through the sparse index at the block
// that may hold start, skips the records below start inside it and then
// reads blocks in order; it reads no block whose first key is >= end.
// Blocks count as rangeScanBlocksRead too. No block is read before the
// first Next.
func (t *Table) Scan(start, end []byte) (record.Iterator, error) {
	it := &Iterator{t: t, start: start, end: end, scan: true, block: -1}
	if end != nil && record.Compare(end, []byte(t.meta.MinKey)) <= 0 ||
		start != nil && record.Compare(start, []byte(t.meta.MaxKey)) > 0 {
		it.done = true
		return it, nil
	}
	if start != nil {
		if first := blockFor(t.index, start); first > 0 {
			it.block = first - 1
		}
	}
	return it, nil
}

// All returns every record from the first block, for compaction input
// (spec §20.2). Blocks count only as sstableDataBlocksRead.
func (t *Table) All() (record.Iterator, error) {
	return &Iterator{t: t, block: -1}, nil
}

// Close releases the file. The engine calls it when no view holds the
// table any more.
func (t *Table) Close() error {
	if t.f == nil {
		return nil
	}
	f := t.f
	t.f = nil
	return f.Close()
}

// Iterator walks the records of one table in key order; see Table.Scan
// and Table.All. It implements record.Iterator.
type Iterator struct {
	t     *Table
	start []byte // records below it are skipped in the first loaded block
	end   []byte
	scan  bool

	block int // index of the block held in recs; -1 before the first
	recs  []record.Record
	pos   int
	cur   record.Record
	err   error
	done  bool
}

// Next advances to the next record in range. It returns false at the end
// or on an error; Err tells which.
func (it *Iterator) Next() bool {
	if it.done {
		return false
	}
	for {
		if it.pos < len(it.recs) {
			r := it.recs[it.pos]
			it.pos++
			if it.end != nil && record.Compare(r.Key, it.end) >= 0 {
				it.finish()
				return false
			}
			it.cur = r
			return true
		}
		next := it.block + 1
		if next >= len(it.t.index) || it.end != nil && record.Compare(it.t.index[next].firstKey, it.end) >= 0 {
			it.finish()
			return false
		}
		recs, err := it.t.readBlock(next, it.scan)
		if err != nil {
			it.err = err
			it.finish()
			return false
		}
		it.block, it.recs, it.pos = next, recs, 0
		if it.start != nil {
			for it.pos < len(recs) && record.Compare(recs[it.pos].Key, it.start) < 0 {
				it.pos++
			}
			it.start = nil
		}
	}
}

func (it *Iterator) finish() {
	it.done = true
	it.recs = nil
	it.cur = record.Record{}
}

// Record returns the current record. Key and Value alias the block buffer
// and are valid until the next Next or Close.
func (it *Iterator) Record() record.Record { return it.cur }

// Err returns the error that stopped Next, nil at a clean end. A bad
// block is an error, never an early end (I7).
func (it *Iterator) Err() error { return it.err }

// Close releases the block held. It is safe to call twice.
func (it *Iterator) Close() error {
	it.finish()
	return nil
}
