// Owner: Dimi.
//
// walk.go is the one structural validation of a table file (spec §17.3
// "REQUIRED politika pokretanja"; FORMAT.md, "Redosled provera pri
// otvaranju"). Open runs it at startup (§21.1 step 4; CLAUDE.md §10-D11),
// the builder runs it over its temporary output before the sync (§17.6
// step 8; D17) and inspect runs it to report every region. It streams:
// only the footer, the index and the Bloom filter are held, one data
// block at a time passes through. It stops at the first defect and
// reports it with the category of the region. It reads one format version
// (layout): a table of another version fails at the footer.
//
// In a version 2 table the walk also remembers the identity of the record
// with the highest mutationSequence: the last replicated operation this
// table holds, which recovery needs when that record is in no WAL segment
// any more (CP2 §12.2, DESIGN.md "Pamćenje identiteta operacije u
// mehanizmu"). It costs no extra read: every record passes through here.

package sstable

import (
	"errors"
	"io"

	"dlsm/internal/record"
	"dlsm/internal/stats"
)

// Checksum states reported by inspect for each region.
const (
	ChecksumOK         = "OK"
	ChecksumMismatch   = "MISMATCH"
	ChecksumInvalid    = "INVALID" // the checksum held but a field did not validate
	ChecksumNotChecked = "NOT_CHECKED"
)

type walker struct {
	r    io.ReaderAt
	l    layout // the one format version this walk accepts
	size int64  // actual file size
	// expected is the sizeBytes of the manifest entry, 0 when unknown
	// (CLAUDE.md §10-G13: a shorter file is TRUNCATED_REGION, not FOOTER).
	expected int64
	file     string // base name, for errors
	// nameTableID is the tableId the file name carries, 0 when the name is
	// not a table name.
	nameTableID int64
	stats       *stats.Counters // nil: no counting

	// onBlock, when set, receives every validated block (inspect).
	onBlock func(i int, e indexEntry, frame []byte, recs []record.Record)

	footer footer
	index  []indexEntry
	bloom  *bloomFilter
	// lastIdentity is the identity of the record with the highest
	// mutationSequence (lastSeq); nil in a version 1 table.
	lastIdentity *record.Replication
	lastSeq      int64

	// region states for inspect
	footerState, headerState, indexState, bloomState, blocksState string
}

func (w *walker) corrupt(code, region string, offset int64, reason string) error {
	return &CorruptionError{Code: code, File: w.file, Region: region, Offset: offset, Reason: reason}
}

// state maps a decode failure to the inspect state of its region.
func state(reason string) string {
	if reason == "" {
		return ChecksumOK
	}
	if len(reason) >= 17 && reason[len(reason)-17:] == "checksum mismatch" {
		return ChecksumMismatch
	}
	return ChecksumInvalid
}

// readAt reads n bytes at off. A region outside the file or a short read
// is TRUNCATED_REGION; any other read error is returned as it is.
func (w *walker) readAt(off, n int64, region string) ([]byte, error) {
	if off < 0 || n < 0 || off+n > w.size {
		return nil, w.corrupt(CategoryTruncatedRegion, region, off, "region exceeds the file size")
	}
	buf := make([]byte, n)
	if _, err := w.r.ReadAt(buf, off); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, w.corrupt(CategoryTruncatedRegion, region, off, "short read")
		}
		return nil, err
	}
	return buf, nil
}

// run validates the whole file in the order of FORMAT.md.
func (w *walker) run() error {
	w.footerState, w.headerState, w.indexState, w.bloomState, w.blocksState =
		ChecksumNotChecked, ChecksumNotChecked, ChecksumNotChecked, ChecksumNotChecked, ChecksumNotChecked

	if w.expected > 0 && w.size < w.expected {
		return w.corrupt(CategoryTruncatedRegion, "file", w.size, "file shorter than the manifest sizeBytes")
	}
	if w.size < HeaderSize+FooterSize {
		return w.corrupt(CategoryFooter, "footer", 0, "file too short for a footer")
	}

	footerOff := w.size - FooterSize
	fb, err := w.readAt(footerOff, FooterSize, "footer")
	if err != nil {
		return err
	}
	f, reason := decodeFooter(fb, w.size, w.l.version)
	w.footerState = state(reason)
	if reason != "" {
		return w.corrupt(CategoryFooter, "footer", footerOff, reason)
	}
	if w.nameTableID != 0 && f.tableID != w.nameTableID {
		w.footerState = ChecksumInvalid
		return w.corrupt(CategoryFooter, "footer", footerOff, "tableId differs from the file name")
	}
	w.footer = f

	hb, err := w.readAt(0, HeaderSize, "header")
	if err != nil {
		return err
	}
	reason = decodeHeader(hb, f.tableID, w.l.version)
	w.headerState = state(reason)
	if reason != "" {
		return w.corrupt(CategoryHeader, "header", 0, reason)
	}

	ib, err := w.readAt(f.indexOffset, f.indexLength, "index")
	if err != nil {
		return err
	}
	w.index, reason = decodeIndex(ib, f, w.l)
	w.indexState = state(reason)
	if reason != "" {
		return w.corrupt(CategoryIndex, "index", f.indexOffset, reason)
	}

	bb, err := w.readAt(f.bloomOffset, f.bloomLength, "bloom")
	if err != nil {
		return err
	}
	w.bloom, reason = decodeBloom(bb, f.entryCount)
	w.bloomState = state(reason)
	if reason != "" {
		return w.corrupt(CategoryBloom, "bloom", f.bloomOffset, reason)
	}

	var prev, first []byte
	var count, minSeq, maxSeq int64
	for i, e := range w.index {
		frame, err := w.readAt(e.offset, e.length, "block")
		if err != nil {
			w.blocksState = ChecksumNotChecked
			return err
		}
		blockRead(w.stats, e.length, false)
		recs, reason := decodeBlock(frame, e.firstKey, prev, w.l)
		if reason != "" {
			w.blocksState = state(reason)
			return w.corrupt(CategoryDataBlock, "block", e.offset, reason)
		}
		for _, r := range recs {
			if !w.bloom.mayContain(r.Key) {
				w.bloomState = ChecksumInvalid
				return w.corrupt(CategoryBloom, "bloom", f.bloomOffset, "stored key is absent from the filter")
			}
			if count == 0 {
				first = r.Key
				minSeq, maxSeq = r.MutationSequence, r.MutationSequence
			}
			minSeq = min(minSeq, r.MutationSequence)
			if count == 0 || r.MutationSequence > maxSeq {
				maxSeq = r.MutationSequence
				w.lastIdentity, w.lastSeq = r.Replication, r.MutationSequence
			}
			count++
		}
		prev = recs[len(recs)-1].Key
		if w.onBlock != nil {
			w.onBlock(i, e, frame, recs)
		}
	}
	w.blocksState = ChecksumOK

	switch {
	case count != f.entryCount:
		reason = "entryCount differs from the records"
	case record.Compare(first, f.minKey) != 0:
		reason = "minKey differs from the first record"
	case record.Compare(prev, f.maxKey) != 0:
		reason = "maxKey differs from the last record"
	case minSeq != f.minSequence:
		reason = "minSequence differs from the records"
	case maxSeq != f.maxSequence:
		reason = "maxSequence differs from the records"
	}
	if reason != "" {
		w.footerState = ChecksumInvalid
		return w.corrupt(CategoryFooter, "footer", footerOff, reason)
	}
	return nil
}

// blockRead counts one data block loaded from a file (§24), when counting
// is on.
func blockRead(c *stats.Counters, n int64, scan bool) {
	if c != nil {
		c.BlockRead(n, scan)
	}
}

// inc adds one event to k, when counting is on.
func inc(c *stats.Counters, k stats.Counter) {
	if c != nil {
		c.Inc(k)
	}
}
