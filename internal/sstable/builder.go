// Owner: Dimi.
//
// builder.go writes one table from a strictly ascending record stream
// (spec §17.6). NewBuilder creates lsm/tmp/sst-<id>.sst.tmp and writes the
// header (step 1); Add encodes records into blocks of about
// BlockTargetBytes and feeds the Bloom filter (steps 2-5); Finalize writes
// the index, the filter and the footer (6-7), runs the same structural
// walk as startup over the temporary file (8) and then performs the
// durable publication of the file: sync, rename into lsm/sst/ without
// replacing, sync of lsm/sst/, each behind its failpoint (CLAUDE.md §6,
// §7 "Trajno objavljivanje fajla"). Flush and compaction (Mita) drive it
// through engine.TableBuilder; a manifest entry is filled only from the
// returned Meta (CLAUDE.md §10-D17).
//
// Blocks are written straight to the *os.File as they close, never
// through a bufio.Writer (CLAUDE.md §10-A1). No step is ever retried: a
// failed sync is final (§10-A7) and the caller abandons the output.

package sstable

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"dlsm/internal/fsio"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

// Builder builds one table of one format version. It is used by one
// goroutine.
type Builder struct {
	l         layout
	tableID   int64
	tmpPath   string
	finalPath string
	sstDir    string
	f         *os.File
	stats     *stats.Counters

	bloom         *bloomFilter
	index         []indexEntry
	payload       []byte
	blockRecords  int
	blockFirstKey []byte
	offset        int64 // next write offset

	prevKey        []byte
	count          int64
	minSeq, maxSeq int64
	minKey, maxKey []byte

	finalizing bool
	renamed    bool
	closed     bool
}

// NewBuilder is Standalone.NewBuilder: a version 1 table, the CP1 format.
func NewBuilder(lsmDir string, tableID, expectedEntries int64, c *stats.Counters) (*Builder, error) {
	return Standalone.NewBuilder(lsmDir, tableID, expectedEntries, c)
}

// NewBuilder creates the temporary file of table tableID under lsmDir
// (the lsm/ directory of the instance) and writes its header, in the
// version of f. expectedEntries sizes the Bloom filter (spec §17.5;
// CLAUDE.md §11): the record count of the immutable MemTable for a flush,
// the sum of the inputs' entryCount for a compaction. c receives the §24
// counters of the self-check and of a removed temporary file; nil disables
// counting. A record Add receives must match the version: with an identity
// for Replicated, without one for Standalone (validateRecord).
func (f Format) NewBuilder(lsmDir string, tableID, expectedEntries int64, c *stats.Counters) (*Builder, error) {
	l, err := f.layout()
	if err != nil {
		return nil, err
	}
	if tableID < 1 {
		return nil, fmt.Errorf("sstable: invalid tableId %d", tableID)
	}
	if expectedEntries < 1 || expectedEntries > maxExpectedEntries {
		return nil, fmt.Errorf("sstable: expected entries %d out of range", expectedEntries)
	}
	b := &Builder{
		l:         l,
		tableID:   tableID,
		tmpPath:   filepath.Join(lsmDir, "tmp", TempTableFileName(tableID)),
		sstDir:    filepath.Join(lsmDir, "sst"),
		finalPath: filepath.Join(lsmDir, "sst", TableFileName(tableID)),
		stats:     c,
		bloom:     newBloom(expectedEntries),
	}
	file, err := fsio.CreateExclusive(b.tmpPath)
	if err != nil {
		return nil, err
	}
	b.f = file
	if _, err := fsio.WriteFull(context.Background(), file, encodeHeader(tableID, l.version), ""); err != nil {
		b.Close()
		return nil, err
	}
	b.offset = HeaderSize
	return b, nil
}

// TableID returns the table being built.
func (b *Builder) TableID() int64 { return b.tableID }

// Add appends r, which must be a valid record with a key strictly greater
// than the previous one (spec §17.6 step 2; CLAUDE.md §10-D1): a duplicate
// or descending key is an error, never a silently invalid table. Key and
// Value are copied where they are kept.
func (b *Builder) Add(r record.Record) error {
	if b.closed || b.finalizing {
		return errors.New("sstable: builder is finished")
	}
	if reason := validateRecord(r, b.l); reason != "" {
		return fmt.Errorf("sstable: %s", reason)
	}
	if b.prevKey != nil && record.Compare(b.prevKey, r.Key) >= 0 {
		return errors.New("sstable: keys are not strictly ascending")
	}
	size := encodedRecordSize(r, b.l)
	if len(b.payload) > 0 && len(b.payload)+size > BlockTargetBytes {
		if err := b.flushBlock(); err != nil {
			return err
		}
	}
	key := append([]byte(nil), r.Key...)
	if len(b.payload) == 0 {
		b.blockFirstKey = key
	}
	b.payload = appendRecord(b.payload, r, b.l)
	b.blockRecords++
	b.bloom.add(r.Key)
	if b.count == 0 {
		b.minKey = key
		b.minSeq, b.maxSeq = r.MutationSequence, r.MutationSequence
	}
	b.minSeq = min(b.minSeq, r.MutationSequence)
	b.maxSeq = max(b.maxSeq, r.MutationSequence)
	b.maxKey = key
	b.prevKey = key
	b.count++
	return nil
}

// flushBlock frames the current payload, writes it and records its index
// entry at the offset it was written to (§17.6 step 5).
func (b *Builder) flushBlock() error {
	frame := encodeBlock(b.payload, b.blockRecords)
	if _, err := fsio.WriteFull(context.Background(), b.f, frame, ""); err != nil {
		return err
	}
	b.index = append(b.index, indexEntry{firstKey: b.blockFirstKey, offset: b.offset, length: int64(len(frame))})
	b.offset += int64(len(frame))
	b.payload = b.payload[:0]
	b.blockRecords = 0
	b.blockFirstKey = nil
	return nil
}

// finish writes the index, the filter and the footer, then validates the
// whole temporary file with the startup walk (§17.6 steps 6-8).
func (b *Builder) finish() (Meta, error) {
	if b.count == 0 {
		return Meta{}, ErrEmptyInput
	}
	if len(b.payload) > 0 {
		if err := b.flushBlock(); err != nil {
			return Meta{}, err
		}
	}
	f := footer{
		version:     b.l.version,
		tableID:     b.tableID,
		dataOffset:  HeaderSize,
		dataLength:  b.offset - HeaderSize,
		blockCount:  int64(len(b.index)),
		entryCount:  b.count,
		minSequence: b.minSeq,
		maxSequence: b.maxSeq,
		minKey:      b.minKey,
		maxKey:      b.maxKey,
	}
	idx := encodeIndex(b.index)
	f.indexOffset, f.indexLength = b.offset, int64(len(idx))
	if _, err := fsio.WriteFull(context.Background(), b.f, idx, ""); err != nil {
		return Meta{}, err
	}
	b.offset += int64(len(idx))
	bl := b.bloom.encode()
	f.bloomOffset, f.bloomLength = b.offset, int64(len(bl))
	if _, err := fsio.WriteFull(context.Background(), b.f, bl, ""); err != nil {
		return Meta{}, err
	}
	b.offset += int64(len(bl))
	if _, err := fsio.WriteFull(context.Background(), b.f, encodeFooter(f), ""); err != nil {
		return Meta{}, err
	}
	b.offset += FooterSize

	w := &walker{r: b.f, l: b.l, size: b.offset, expected: b.offset, file: filepath.Base(b.tmpPath), nameTableID: b.tableID, stats: b.stats}
	if err := w.run(); err != nil {
		return Meta{}, fmt.Errorf("sstable: self-check of the built table failed: %w", err)
	}
	return w.footer.meta(b.offset), nil
}

// Finalize completes the file and publishes it durably: finish, phase
// SYNC_OUTPUT, Sync (sstable.after-write.before-sync), Close, phase
// FINALIZE_OUTPUT, rename into lsm/sst/ without replacing
// (sstable.after-sync.before-rename), Sync of lsm/sst/
// (sstable.after-rename.before-directory-sync). It returns the validated
// Meta; the caller publishes the manifest. phase may be nil.
//
// On an error nothing is retried and the table must not be referenced:
// before the rename the temporary file is still the only copy and Close
// removes it; after a successful rename and a failed directory sync the
// final name may or may not survive a crash, so Close leaves it and
// recovery classifies it as an orphan (spec §26.1).
func (b *Builder) Finalize(ctx context.Context, phase func(string)) (Meta, error) {
	if b.closed {
		return Meta{}, errors.New("sstable: builder is closed")
	}
	if b.finalizing {
		return Meta{}, errors.New("sstable: Finalize was already called")
	}
	b.finalizing = true
	report := func(p string) {
		if phase != nil {
			phase(p)
		}
	}
	meta, err := b.finish()
	if err != nil {
		return Meta{}, err
	}
	report(PhaseSyncOutput)
	if err := fsio.Sync(ctx, b.f, fpBeforeSync); err != nil {
		return Meta{}, err
	}
	f := b.f
	b.f = nil
	if err := f.Close(); err != nil {
		return Meta{}, err
	}
	report(PhaseFinalizeOutput)
	if err := fsio.RenameNoReplace(ctx, b.tmpPath, b.finalPath, fpBeforeRename); err != nil {
		return Meta{}, err
	}
	b.renamed = true
	if err := fsio.SyncDir(ctx, b.sstDir, fpBeforeDirSync); err != nil {
		return Meta{}, err
	}
	return meta, nil
}

// Close releases the file and, unless the rename succeeded, removes the
// temporary file (counted as temporaryFilesRemoved). It is safe to call
// after Finalize and more than once.
func (b *Builder) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	var errs []error
	if b.f != nil {
		errs = append(errs, b.f.Close())
		b.f = nil
	}
	if !b.renamed {
		err := fsio.Remove(context.Background(), b.tmpPath, "")
		switch {
		case err == nil:
			inc(b.stats, stats.TemporaryFilesRemoved)
		case !errors.Is(err, fs.ErrNotExist):
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
