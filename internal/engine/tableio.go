// Owner: Dimi.
//
// tableio.go binds internal/sstable to the engine's contracts: Table
// (contracts.go, the view's read path), TableIO and TableBuilder
// (maintenance.go, flush and compaction) and manifest.TableValidator
// (recovery step 4 and inspect manifest). It is the only place the engine
// names the sstable package; the sstable package knows nothing of the
// engine, the manifest or HTTP (CLAUDE.md §1).

package engine

import (
	"context"
	"path/filepath"

	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/sstable"
	"dlsm/internal/stats"
)

// TableStore opens and builds the tables of one data directory. It holds
// no state besides its configuration, so one value serves the engine's
// view, its maintenance worker and recovery.
type TableStore struct {
	// DataDir is the instance root; tables live in DataDir/lsm/sst and are
	// built in DataDir/lsm/tmp.
	DataDir string
	// Stats receives the §24 counters of every read and build. nil
	// disables counting (inspect).
	Stats *stats.Counters
	// Replica selects the table format (engine.Config.Replica, FORMAT.md
	// "Identitet operacije u SSTable zapisu"): a replica engine writes and
	// reads only version 2, whose records carry the replication identity;
	// a standalone engine only version 1, the CP1 table. A table of the
	// other version is CORRUPT at startup, never read by guessing.
	Replica bool
}

func (s TableStore) lsmDir() string { return filepath.Join(s.DataDir, "lsm") }

// format is the one table format this store writes and reads.
func (s TableStore) format() sstable.Format { return sstable.FormatFor(s.Replica) }

// tableIdentity is what a Table of a replica engine adds to the Table
// contract (sstable.Table): the identity of its record with the highest
// mutationSequence (CP2 §12.2). Recovery step 11 reads it when the last
// applied operation is in no WAL segment any more (apply.go,
// recoverApplied); a Table without it, or a version 1 table, reports none.
type tableIdentity interface {
	LastIdentity() (id record.Replication, mutationSequence int64, ok bool)
}

// lastTableIdentity returns the identity of the highest record over
// tables, the one in the table with the greatest MaxSequence, and that
// sequence; nil when there is no table or none carries an identity.
func lastTableIdentity(tables []Table) (*record.Replication, int64) {
	var top Table
	for _, t := range tables {
		if top == nil || t.MaxSequence() > top.MaxSequence() {
			top = t
		}
	}
	ti, has := top.(tableIdentity)
	if !has {
		return nil, 0
	}
	id, seq, ok := ti.LastIdentity()
	if !ok {
		return nil, 0
	}
	return &id, seq
}

func (s TableStore) tablePath(t manifest.Table) string {
	return filepath.Join(s.lsmDir(), "sst", t.File)
}

// OpenTable opens and fully validates the table of manifest entry t for
// the read path (CLAUDE.md §10-D11). A file shorter than t.SizeBytes is
// TRUNCATED_REGION. The caller compares the returned metadata with t
// (manifest.ValidateReferences does it at startup).
func (s TableStore) OpenTable(t manifest.Table) (Table, error) {
	return s.format().OpenSized(s.tablePath(t), t.SizeBytes, s.Stats)
}

// Validator returns the manifest.TableValidator for m: it fully validates
// each referenced file against its own manifest entry, so a truncated file
// is reported as TRUNCATED_REGION, not FOOTER (CLAUDE.md §10-G13).
func (s TableStore) Validator(m manifest.Manifest) manifest.TableValidator {
	return func(path string) (manifest.Table, error) {
		var expected int64
		for _, t := range m.SSTables {
			if t.File == filepath.Base(path) {
				expected = t.SizeBytes
				break
			}
		}
		meta, err := s.format().Validate(path, expected, s.Stats)
		if err != nil {
			return manifest.Table{}, err
		}
		return manifestTable(meta), nil
	}
}

// NewBuilder implements TableIO: the table is built in lsm/tmp/ and
// published into lsm/sst/ by Finalize (sstable.Builder).
func (s TableStore) NewBuilder(ctx context.Context, tableID, expectedEntries int64) (TableBuilder, error) {
	b, err := s.format().NewBuilder(s.lsmDir(), tableID, expectedEntries, s.Stats)
	if err != nil {
		return nil, err
	}
	return tableBuilder{b}, nil
}

// Open implements TableIO: every record of a published table in key order,
// as compaction input (§20.2). Closing the iterator closes the table.
func (s TableStore) Open(t manifest.Table) (record.Iterator, error) {
	tb, err := s.format().OpenSized(s.tablePath(t), t.SizeBytes, s.Stats)
	if err != nil {
		return nil, err
	}
	if manifestTable(tb.Meta()) != t {
		tb.Close()
		return nil, &manifest.ValidationError{Code: manifest.ManifestTableMismatch, Field: "sstable", File: "lsm/sst/" + t.File, TableID: t.TableID, Reason: "manifest metadata differs from validated SSTable"}
	}
	it, err := tb.All()
	if err != nil {
		tb.Close()
		return nil, err
	}
	return &closingIterator{Iterator: it, table: tb}, nil
}

// manifestTable fills a manifest entry only from validated metadata
// (CLAUDE.md §10-D17).
func manifestTable(m sstable.Meta) manifest.Table {
	return manifest.Table{
		TableID: m.TableID, File: m.File, MinKey: m.MinKey, MaxKey: m.MaxKey,
		MinSequence: m.MinSequence, MaxSequence: m.MaxSequence, EntryCount: m.EntryCount, SizeBytes: m.SizeBytes,
	}
}

type tableBuilder struct{ b *sstable.Builder }

func (t tableBuilder) Add(r record.Record) error { return t.b.Add(r) }

func (t tableBuilder) Finalize(ctx context.Context, phase func(string)) (manifest.Table, error) {
	meta, err := t.b.Finalize(ctx, phase)
	if err != nil {
		return manifest.Table{}, err
	}
	return manifestTable(meta), nil
}

func (t tableBuilder) Close() error { return t.b.Close() }

// closingIterator closes its table with the iterator.
type closingIterator struct {
	record.Iterator
	table *sstable.Table
}

func (c *closingIterator) Close() error {
	err := c.Iterator.Close()
	if closeErr := c.table.Close(); err == nil {
		err = closeErr
	}
	return err
}

// Compile-time checks of the contracts.
var (
	_ Table         = (*sstable.Table)(nil)
	_ tableIdentity = (*sstable.Table)(nil)
	_ TableIO       = TableStore{}
)
