// Owner: Paja.
//
// scan.go reads one segment file from start to end and classifies it as
// VALID, TORN_TAIL or CORRUPT (spec §16.4, §25). Recovery uses it to
// replay frames and find the truncation point; inspect wal uses the same
// code to report. Only two cases are a torn tail: EOF cuts the 8-byte
// protected length, or a valid length declares a frame that runs past
// EOF. Every other problem, including a bad CRC on the last frame, is
// corruption. The scanner never modifies the file.

package wal

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

// Status classifies a whole segment (spec §16.4, §25).
type Status int

const (
	// StatusValid: header and every frame are valid and the file ends
	// exactly after the last frame.
	StatusValid Status = iota
	// StatusTornTail: every frame before ValidEnd is valid and the bytes
	// from ValidEnd to EOF are an incomplete final frame that a crash
	// during append can leave behind. Recovery may truncate to ValidEnd.
	StatusTornTail
	// StatusCorrupt: present bytes at ValidEnd are invalid. The node must
	// fail; nothing is truncated or skipped.
	StatusCorrupt
)

func (s Status) String() string {
	switch s {
	case StatusValid:
		return "VALID"
	case StatusTornTail:
		return "TORN_TAIL"
	case StatusCorrupt:
		return "CORRUPT"
	}
	return "UNKNOWN"
}

// ScanResult describes one segment after a read-only scan.
type ScanResult struct {
	WalSegmentID int64
	Status       Status
	FileSize     int64
	Records      int
	// FirstSequence and LastSequence are the lowest and highest valid
	// mutationSequence in the segment, 0 when there are no valid frames.
	// Flush uses LastSequence only for segments of the generation it just
	// published: an empty active segment has LastSequence 0, which is
	// always <= flushedThroughSequence, and must never be deleted (spec
	// §19.2, §21.2). Recovery uses both to check ordering across segments.
	FirstSequence int64
	LastSequence  int64
	// ValidEnd is the offset just past the last valid frame (or the
	// header). VALID: ValidEnd == FileSize. TORN_TAIL: the truncation
	// target, i.e. the start of the incomplete frame. CORRUPT: the start
	// of the invalid header or frame.
	ValidEnd int64
	// Category and Reason are set only for CORRUPT. Category is one of
	// the Category* constants (FORMAT.md); Reason is for people.
	Category string
	Reason   string
}

// Corruption returns the result as a *CorruptionError, or nil if the
// segment is not corrupt.
func (r ScanResult) Corruption() *CorruptionError {
	if r.Status != StatusCorrupt {
		return nil
	}
	return NewCorruption(r.WalSegmentID, r.ValidEnd, r.Category, r.Reason)
}

var errNotSegmentName = errors.New("wal: not a segment file name")

// ScanSegment reads the final segment at path and calls fn for each valid
// frame in file order. It never modifies the file: recovery truncates a
// torn tail separately, and inspect only reports it.
//
// fn sees frames before the scan knows how the segment ends, so it must
// not make them visible to clients; recovery applies them to a private
// MemTable that is discarded if any segment turns out CORRUPT. Frame
// Key and Value point into a buffer owned by that frame alone.
//
// The returned error is reserved for I/O failures, a bad file name and
// errors from fn; corruption is reported in ScanResult, not as an error.
func ScanSegment(path string, fn func(Frame) error) (ScanResult, error) {
	return ScanSegmentVersion(path, RecordVersion, fn)
}

var errUnsupportedRecordVersion = errors.New("wal: unsupported record version requested")

// ScanSegmentVersion is ScanSegment for an engine whose records have the
// given version: RecordVersion for a standalone engine,
// RecordVersionReplicated for a replica engine (FORMAT.md "Identitet
// operacije u CP1 WAL zapisu"). A frame of any other version is CORRUPT,
// so a standalone volume is read exactly as in CP1.
func ScanSegmentVersion(path string, recordVersion uint16, fn func(Frame) error) (ScanResult, error) {
	l, ok := layoutFor(recordVersion)
	if !ok {
		return ScanResult{}, errUnsupportedRecordVersion
	}
	walSegmentID, ok := ParseSegmentFileName(filepath.Base(path))
	if !ok {
		return ScanResult{}, errNotSegmentName
	}
	f, err := os.Open(path)
	if err != nil {
		return ScanResult{}, err
	}
	// Read-only handle: a Close error cannot lose data.
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return ScanResult{}, err
	}
	return scan(f, st.Size(), walSegmentID, l, fn)
}

func scan(r io.ReaderAt, size int64, walSegmentID int64, l layout, fn func(Frame) error) (ScanResult, error) {
	res := ScanResult{WalSegmentID: walSegmentID, FileSize: size}

	// A final segment only exists after its full header was synced and
	// renamed into wal/ (spec §16.1), so a short header is never a torn
	// tail.
	if size < HeaderSize {
		return res.corrupt(defect{CategoryWALFrame, "segment header incomplete"}), nil
	}
	hdr := make([]byte, HeaderSize)
	if err := readFullAt(r, hdr, 0); err != nil {
		return res, err
	}
	if d := decodeHeader(hdr, walSegmentID); d != (defect{}) {
		return res.corrupt(d), nil
	}
	res.ValidEnd = HeaderSize

	var prefix [lengthPrefixSize]byte
	for {
		off := res.ValidEnd
		remain := size - off
		if remain == 0 {
			res.Status = StatusValid
			return res, nil
		}
		// Torn case (a): EOF cuts the 8-byte protected length header.
		if remain < lengthPrefixSize {
			res.Status = StatusTornTail
			return res, nil
		}
		if err := readFullAt(r, prefix[:], off); err != nil {
			return res, err
		}
		total, d := checkLengthPrefix(prefix[:], l)
		if d != (defect{}) {
			// Corrupt even when this is the last frame in the file.
			return res.corrupt(d), nil
		}
		// Torn case (b): a valid length header declares a frame that
		// runs past EOF.
		if int64(total) > remain {
			res.Status = StatusTornTail
			return res, nil
		}
		// total is at most l.maxLen here, so the allocation is bounded.
		buf := make([]byte, total)
		if err := readFullAt(r, buf, off); err != nil {
			return res, err
		}
		frame, d := decodeFrame(buf, l)
		if d != (defect{}) {
			// A complete frame that fails any check, including the CRC
			// right before EOF, is corruption, never a torn tail.
			return res.corrupt(d), nil
		}
		if frame.MutationSequence <= res.LastSequence {
			return res.corrupt(defect{CategoryWALSequenceOrder, "mutation sequence not strictly increasing"}), nil
		}
		if fn != nil {
			if err := fn(frame); err != nil {
				return res, err
			}
		}
		if res.Records == 0 {
			res.FirstSequence = frame.MutationSequence
		}
		res.LastSequence = frame.MutationSequence
		res.Records++
		res.ValidEnd = off + int64(total)
	}
}

func (r ScanResult) corrupt(d defect) ScanResult {
	r.Status = StatusCorrupt
	r.Category = d.category
	r.Reason = d.reason
	return r
}

// readFullAt reads exactly len(b) bytes at off. The caller has already
// checked the size, so a short read means an I/O problem or a file that
// changed underneath the scan, and is returned as an error.
func readFullAt(r io.ReaderAt, b []byte, off int64) error {
	n, err := r.ReadAt(b, off)
	if n == len(b) {
		return nil
	}
	if err == nil || err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return err
}
