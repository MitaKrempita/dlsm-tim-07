// Owner: Paja.
//
// writer.go appends mutation frames to the active segment: steps 6 (write
// every byte) and 7 (Sync) of the mutation path (spec §9, CLAUDE.md §7).
// Append returns nil only after the whole frame was written and synced,
// which is invariant I1; mutate.go applies the record to the MemTable
// only after that. The counters move at the boundaries of spec §24, in
// the order of DESIGN.md "Linearizacija mutacije i redosled WAL
// force-a". Any write or sync failure breaks the writer for good: nothing
// is retried, nothing more is appended behind the uncertain end, and the
// live process never truncates it (CLAUDE.md §10-A7, B7). The next
// recovery decides what the bytes mean.

package wal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/stats"
)

// Failpoints on the WAL append path (spec §26.1). The two hooks after the
// sync are in mutate.go.
const (
	fpBeforeAppend = "wal.before-append"
	fpAfterPrefix  = failpoint.PrefixFailpoint // "wal.after-record-prefix"
	fpBeforeSync   = "wal.after-append.before-sync"
)

// ErrWriterBroken: an earlier append of this writer failed, so the
// segment end is uncertain and nothing more may be appended.
var ErrWriterBroken = errors.New("wal: writer failed earlier")

// Writer appends frames to one segment. It is not safe for concurrent
// use: the engine calls it only under the engineLock write lock, which
// also serializes the accessors used for status.
type Writer struct {
	f            *os.File
	walSegmentID int64
	c            *stats.Counters

	sizeBytes     int64 // bytes the file accepted, header included
	firstSequence int64 // 0 while the segment has no frame
	lastSequence  int64

	broken error // first failure; non-nil means every Append is refused
}

// NewWriter wraps the file CreateSegment returned. The segment must hold
// only its header and the file must be positioned right after it: a
// writer never continues an existing segment (CLAUDE.md §10-B16).
func NewWriter(f *os.File, walSegmentID int64, c *stats.Counters) (*Writer, error) {
	if c == nil {
		return nil, errors.New("wal: nil counters")
	}
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pos, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, err
	}
	if st.Size() != HeaderSize || pos != HeaderSize {
		return nil, fmt.Errorf("wal: segment %d is not fresh (size %d, offset %d)", walSegmentID, st.Size(), pos)
	}
	return &Writer{f: f, walSegmentID: walSegmentID, c: c, sizeBytes: HeaderSize}, nil
}

// Append makes one mutation frame durable. nil means every byte was
// written and Sync succeeded: the mutation is linearized (spec §9).
//
// A frame the format cannot hold, or a sequence that is not above the
// last one appended, is a caller bug: it is rejected before any byte or
// counter changes, and the writer stays usable. Any I/O failure,
// including an injected IO_ERROR or a CRASH whose exit returned, breaks
// the writer and returns that error; the engine then goes to FAILED.
//
// ctx carries failpoint attributes (requestId, partition) to the hooks.
// Its deadline is not checked here: once a sequence is assigned the
// mutation runs to the end (CLAUDE.md §10-B9).
func (w *Writer) Append(ctx context.Context, fr Frame) error {
	if w.broken != nil {
		return fmt.Errorf("%w: %w", ErrWriterBroken, w.broken)
	}
	frame, err := EncodeFrame(fr)
	if err != nil {
		return err
	}
	if fr.MutationSequence <= w.lastSequence {
		return fmt.Errorf("wal: sequence %d not above %d in segment %d",
			fr.MutationSequence, w.lastSequence, w.walSegmentID)
	}

	w.c.Inc(stats.WALAppendAttempts)
	if err := w.write(ctx, frame); err != nil {
		return w.fail(err)
	}
	w.c.Inc(stats.WALAppendsCompleted)

	w.c.Inc(stats.WALForceAttempts)
	if err := fsio.Sync(ctx, w.f, fpBeforeSync); err != nil {
		return w.fail(err)
	}
	w.c.Inc(stats.WALForcesSucceeded)

	if w.firstSequence == 0 {
		w.firstSequence = fr.MutationSequence
	}
	w.lastSequence = fr.MutationSequence
	return nil
}

// write hands the whole frame to the file in one write, unless
// wal.after-record-prefix triggers for it: then exactly prefixBytes go
// first, and the hook of the second write performs the action (CRASH
// leaves the prefix, IO_ERROR fails the rest, PAUSE waits). The registry
// counts the arrival once, in RecordPrefix (DESIGN.md, "Upit za
// wal.after-record-prefix"; CLAUDE.md §10-B3, B18).
func (w *Writer) write(ctx context.Context, frame []byte) error {
	pctx, n, ok := failpoint.RecordPrefix(ctx, len(frame))
	if !ok {
		return w.writeCounted(ctx, frame, fpBeforeAppend)
	}
	if err := w.writeCounted(ctx, frame[:n], fpBeforeAppend); err != nil {
		return err
	}
	return w.writeCounted(pctx, frame[n:], fpAfterPrefix)
}

// writeCounted counts the bytes the file accepted also when the write
// fails part way (spec §24 walBytesWritten, CLAUDE.md §10-A2).
func (w *Writer) writeCounted(ctx context.Context, b []byte, fp string) error {
	n, err := fsio.WriteFull(ctx, w.f, b, fp)
	w.c.Add(stats.WALBytesWritten, int64(n))
	w.sizeBytes += int64(n)
	return err
}

func (w *Writer) fail(err error) error {
	w.broken = err
	return err
}

// WalSegmentID returns the ID of the segment this writer appends to.
func (w *Writer) WalSegmentID() int64 { return w.walSegmentID }

// SizeBytes returns the bytes the segment file accepted, header included
// (walSegments sizeBytes, spec §24). After a failure it includes a
// partial frame that recovery will truncate.
func (w *Writer) SizeBytes() int64 { return w.sizeBytes }

// SequenceRange returns the lowest and highest mutationSequence appended
// successfully; ok is false for an empty segment, which the status
// reports as null (spec §24).
func (w *Writer) SequenceRange() (minSequence, maxSequence int64, ok bool) {
	return w.firstSequence, w.lastSequence, w.firstSequence != 0
}

// Close closes the file and refuses later appends. Every appended frame
// was already synced, so Close is not a durability step, but its error is
// returned for the caller to log (CLAUDE.md §10-A3).
func (w *Writer) Close() error {
	if w.broken == nil {
		w.broken = errors.New("wal: writer closed")
	}
	return w.f.Close()
}
