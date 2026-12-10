package wal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/stats"
)

// These tests install the process-wide fsio hook and failpoint registry,
// so none of them is parallel.

// walCounters are the five WAL counters a writer moves (spec §24).
var walCounters = []stats.Counter{
	stats.WALAppendAttempts, stats.WALAppendsCompleted, stats.WALForceAttempts,
	stats.WALForcesSucceeded, stats.WALBytesWritten,
}

type counts map[stats.Counter]int64

func readCounts(c *stats.Counters) counts {
	s := c.Snapshot()
	return counts{
		stats.WALAppendAttempts:   s.WALAppendAttempts,
		stats.WALAppendsCompleted: s.WALAppendsCompleted,
		stats.WALForceAttempts:    s.WALForceAttempts,
		stats.WALForcesSucceeded:  s.WALForcesSucceeded,
		stats.WALBytesWritten:     s.WALBytesWritten,
	}
}

// delta returns after - before for every WAL counter.
func delta(before, after counts) counts {
	d := counts{}
	for _, k := range walCounters {
		d[k] = after[k] - before[k]
	}
	return d
}

func wantDelta(t *testing.T, got counts, attempts, completed, forceAttempts, forces, bytes int64) {
	t.Helper()
	want := counts{
		stats.WALAppendAttempts: attempts, stats.WALAppendsCompleted: completed,
		stats.WALForceAttempts: forceAttempts, stats.WALForcesSucceeded: forces,
		stats.WALBytesWritten: bytes,
	}
	for _, k := range walCounters {
		if got[k] != want[k] {
			t.Errorf("%s: +%d, want +%d", k, got[k], want[k])
		}
	}
}

// newSegmentWriter returns a writer over a fresh segment file, laid out
// as CreateSegment leaves it: only the header, positioned after it.
func newSegmentWriter(t *testing.T, walSegmentID int64) (*Writer, string, *stats.Counters) {
	t.Helper()
	path := filepath.Join(t.TempDir(), SegmentFileName(walSegmentID))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(EncodeHeader(walSegmentID)); err != nil {
		t.Fatal(err)
	}
	c := stats.New()
	w, err := NewWriter(f, walSegmentID, c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return w, path, c
}

func encoded(t *testing.T, f Frame) []byte {
	t.Helper()
	b, err := EncodeFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fileBytesAt(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// failAt installs an fsio hook that fails exactly the failpoint fp and
// records every name it sees.
func failAt(t *testing.T, fp string) *[]string {
	t.Helper()
	var seen []string
	fsio.SetHook(func(_ context.Context, name string) error {
		seen = append(seen, name)
		if name == fp {
			return errors.New("injected IO_ERROR")
		}
		return nil
	})
	t.Cleanup(func() { fsio.SetHook(nil) })
	return &seen
}

// useRegistry installs a TEST_MODE registry as the process registry and
// its Hit as the fsio hook, as cmd/dlsm does at startup. exit replaces
// os.Exit so CRASH can be observed.
func useRegistry(t *testing.T, exit func(int)) *failpoint.Registry {
	t.Helper()
	r := failpoint.New(failpoint.Options{TestMode: true, Exit: exit})
	failpoint.SetDefault(r)
	fsio.SetHook(failpoint.Hit)
	t.Cleanup(func() {
		fsio.SetHook(nil)
		failpoint.SetDefault(nil)
	})
	return r
}

func arm(t *testing.T, r *failpoint.Registry, token, body string) {
	t.Helper()
	rule, err := failpoint.ParseRule([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Put(token, rule); err != nil {
		t.Fatal(err)
	}
}

var (
	putAlpha  = Frame{KindPut, 1, []byte("alpha"), []byte{0x00, 0xff, 0x0a}, nil}
	delBeta   = Frame{KindDelete, 2, []byte("beta"), nil, nil}
	emptyPut  = Frame{KindPut, 3, []byte("gamma"), []byte{}, nil}
	candidate = Frame{KindPut, 4, []byte("candidate"), []byte("C-value"), nil}
)

// TestAppendIsDurableAndCounted: each confirmed append moves every WAL
// counter exactly once (one force per mutation, CP1-WAL-001), the bytes
// counter by the frame length, and the segment scans VALID with the
// frames in order; tombstone and empty value stay distinct.
func TestAppendIsDurableAndCounted(t *testing.T) {
	w, path, c := newSegmentWriter(t, 1)
	before := readCounts(c)
	var frameBytes int64
	for _, f := range []Frame{putAlpha, delBeta, emptyPut} {
		if err := w.Append(context.Background(), f); err != nil {
			t.Fatal(err)
		}
		frameBytes += int64(len(encoded(t, f)))
	}
	wantDelta(t, delta(before, readCounts(c)), 3, 3, 3, 3, frameBytes)

	var got []Frame
	res, err := ScanSegment(path, func(f Frame) error { got = append(got, f); return nil })
	if err != nil || res.Status != StatusValid || res.Records != 3 {
		t.Fatalf("scan: %+v err=%v", res, err)
	}
	if got[1].Kind != KindDelete || got[2].Kind != KindPut || len(got[2].Value) != 0 {
		t.Fatalf("frames: %+v", got)
	}
	if w.SizeBytes() != res.FileSize || w.SizeBytes() != HeaderSize+frameBytes {
		t.Fatalf("SizeBytes = %d, file = %d", w.SizeBytes(), res.FileSize)
	}
	if lo, hi, ok := w.SequenceRange(); !ok || lo != 1 || hi != 3 {
		t.Fatalf("SequenceRange = %d..%d ok=%v", lo, hi, ok)
	}
	if w.WalSegmentID() != 1 {
		t.Fatalf("WalSegmentID = %d", w.WalSegmentID())
	}
}

// TestAppendOneWriteThenOneSync: without an armed prefix rule the frame is
// one write, followed by exactly one sync (CLAUDE.md §10-B3, B5).
func TestAppendOneWriteThenOneSync(t *testing.T) {
	w, _, _ := newSegmentWriter(t, 1)
	seen := failAt(t, "")
	if err := w.Append(context.Background(), putAlpha); err != nil {
		t.Fatal(err)
	}
	want := []string{"wal.before-append", "wal.after-append.before-sync"}
	if len(*seen) != 2 || (*seen)[0] != want[0] || (*seen)[1] != want[1] {
		t.Fatalf("hooks = %q, want %q", *seen, want)
	}
}

// TestEmptyWriterHasNoSequenceRange: an empty segment reports null
// minSequence/maxSequence in the status (spec §24).
func TestEmptyWriterHasNoSequenceRange(t *testing.T) {
	w, _, _ := newSegmentWriter(t, 1)
	if _, _, ok := w.SequenceRange(); ok {
		t.Fatal("empty writer reported a sequence range")
	}
	if w.SizeBytes() != HeaderSize {
		t.Fatalf("SizeBytes = %d", w.SizeBytes())
	}
}

// requireBroken checks CLAUDE.md §10-B7: after a failure the writer
// refuses every later append without touching the file or a counter.
func requireBroken(t *testing.T, w *Writer, path string, c *stats.Counters) {
	t.Helper()
	fsio.SetHook(nil)
	failpoint.SetDefault(nil)
	before, onDisk := readCounts(c), fileBytesAt(t, path)
	err := w.Append(context.Background(), Frame{KindPut, 99, []byte("after"), []byte("x"), nil})
	if !errors.Is(err, ErrWriterBroken) {
		t.Fatalf("append after failure: err = %v, want ErrWriterBroken", err)
	}
	wantDelta(t, delta(before, readCounts(c)), 0, 0, 0, 0, 0)
	if !bytes.Equal(fileBytesAt(t, path), onDisk) {
		t.Fatal("append after failure changed the segment")
	}
}

// TestInjectedIOErrors are rows (a) and (c) of CP1-WAL-004 at unit level:
// the counter deltas, what stays on disk, and a broken writer afterwards.
func TestInjectedIOErrors(t *testing.T) {
	cand := int64(len(encoded(t, candidate)))
	cases := []struct {
		name, fp                               string
		attempts, completed, fAttempts, forces int64
		bytes                                  int64
		status                                 Status
	}{
		{"a before-append", "wal.before-append", 1, 0, 0, 0, 0, StatusValid},
		{"c after-append before-sync", "wal.after-append.before-sync", 1, 1, 1, 0, cand, StatusValid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, path, c := newSegmentWriter(t, 1)
			if err := w.Append(context.Background(), putAlpha); err != nil {
				t.Fatal(err)
			}
			base := int64(len(fileBytesAt(t, path)))
			failAt(t, tc.fp)
			before := readCounts(c)
			if err := w.Append(context.Background(), candidate); err == nil {
				t.Fatal("append succeeded despite IO_ERROR")
			}
			wantDelta(t, delta(before, readCounts(c)), tc.attempts, tc.completed, tc.fAttempts, tc.forces, tc.bytes)
			if got := int64(len(fileBytesAt(t, path))); got != base+tc.bytes {
				t.Fatalf("segment is %d bytes, want %d", got, base+tc.bytes)
			}
			if res, _ := ScanSegment(path, nil); res.Status != tc.status {
				t.Fatalf("scan: %+v", res)
			}
			if lo, hi, _ := w.SequenceRange(); lo != 1 || hi != 1 {
				t.Fatalf("failed append changed the sequence range to %d..%d", lo, hi)
			}
			requireBroken(t, w, path, c)
		})
	}
}

// TestPrefixIOError is row (b) of CP1-WAL-004 through the real registry:
// exactly prefixBytes of the frame stay on disk (no Truncate in the live
// process), walBytesWritten grows by prefixBytes, no append completes,
// and the segment is a TORN_TAIL at the start of that frame.
func TestPrefixIOError(t *testing.T) {
	w, path, c := newSegmentWriter(t, 1)
	if err := w.Append(context.Background(), putAlpha); err != nil {
		t.Fatal(err)
	}
	frameStart := int64(len(fileBytesAt(t, path)))
	r := useRegistry(t, nil)
	arm(t, r, "prefix", `{"name":"wal.after-record-prefix","action":"IO_ERROR","parameters":{"prefixBytes":8}}`)

	before := readCounts(c)
	if err := w.Append(context.Background(), candidate); err == nil {
		t.Fatal("append succeeded despite IO_ERROR")
	}
	wantDelta(t, delta(before, readCounts(c)), 1, 0, 0, 0, 8)
	got := fileBytesAt(t, path)
	if want := encoded(t, candidate)[:8]; !bytes.Equal(got[frameStart:], want) {
		t.Fatalf("tail = %x, want the first 8 frame bytes %x", got[frameStart:], want)
	}
	res, _ := ScanSegment(path, nil)
	if res.Status != StatusTornTail || res.ValidEnd != frameStart {
		t.Fatalf("scan: %+v", res)
	}
	// The registry reports what the writer did: one activation, exactly
	// the prefix and the real frame length (spec §26.1, CLAUDE.md §10-B18).
	st := r.Get("prefix")
	if st.TriggerCount != 1 || st.PrefixBytes == nil || *st.PrefixBytes != 8 ||
		st.FrameLength == nil || *st.FrameLength != len(encoded(t, candidate)) {
		t.Fatalf("token status = %+v", st)
	}
	requireBroken(t, w, path, c)
}

// TestPrefixCrash: CRASH on wal.after-record-prefix happens after exactly
// prefixBytes were written (CP1-WAL-002). Exit is replaced, so the
// writer sees an error instead of the process ending.
func TestPrefixCrash(t *testing.T) {
	w, path, _ := newSegmentWriter(t, 1)
	exitCode := -1
	r := useRegistry(t, func(code int) { exitCode = code })
	n := len(encoded(t, candidate)) - 1 // one byte before the end of the frame
	arm(t, r, "crash", `{"name":"wal.after-record-prefix","action":"CRASH","parameters":{"prefixBytes":`+strconv.Itoa(n)+`}}`)

	if err := w.Append(context.Background(), candidate); err == nil {
		t.Fatal("append succeeded after CRASH")
	}
	if exitCode != failpoint.CrashExitCode {
		t.Fatalf("exit code = %d", exitCode)
	}
	if got := len(fileBytesAt(t, path)); got != HeaderSize+n {
		t.Fatalf("segment is %d bytes, want header + %d", got, n)
	}
}

// TestPrefixTooLongIsSkipped: a prefixBytes the frame cannot hold as a
// strict prefix does not trigger (DESIGN.md, RecordPrefix); the frame is
// written whole in one write and the append succeeds.
func TestPrefixTooLongIsSkipped(t *testing.T) {
	w, path, c := newSegmentWriter(t, 1)
	r := useRegistry(t, nil)
	frameLen := len(encoded(t, candidate))
	arm(t, r, "big", `{"name":"wal.after-record-prefix","action":"IO_ERROR","parameters":{"prefixBytes":`+strconv.Itoa(frameLen)+`}}`)

	before := readCounts(c)
	if err := w.Append(context.Background(), candidate); err != nil {
		t.Fatal(err)
	}
	wantDelta(t, delta(before, readCounts(c)), 1, 1, 1, 1, int64(frameLen))
	if res, _ := ScanSegment(path, nil); res.Status != StatusValid || res.Records != 1 {
		t.Fatalf("scan: %+v", res)
	}
	if st := r.Get("big"); st.State != failpoint.StateArmed {
		t.Fatalf("token state = %s, want ARMED", st.State)
	}
}

// TestPrefixAfterHits: the prefix query counts arrivals, so afterHits
// skips whole frames and fires on the right one (task 9).
func TestPrefixAfterHits(t *testing.T) {
	w, path, _ := newSegmentWriter(t, 1)
	r := useRegistry(t, nil)
	arm(t, r, "second", `{"name":"wal.after-record-prefix","action":"IO_ERROR","afterHits":1,"parameters":{"prefixBytes":3}}`)

	if err := w.Append(context.Background(), putAlpha); err != nil {
		t.Fatalf("first frame: %v", err)
	}
	valid := int64(len(fileBytesAt(t, path)))
	if err := w.Append(context.Background(), delBeta); err == nil {
		t.Fatal("second frame succeeded")
	}
	if got := int64(len(fileBytesAt(t, path))); got != valid+3 {
		t.Fatalf("segment is %d bytes, want %d", got, valid+3)
	}
}

// TestAppendRejectsBadInput: a frame the format cannot hold, or one whose
// sequence does not increase, is a caller bug. Nothing is written or
// counted, and the writer stays usable.
func TestAppendRejectsBadInput(t *testing.T) {
	w, path, c := newSegmentWriter(t, 1)
	if err := w.Append(context.Background(), delBeta); err != nil { // seq 2
		t.Fatal(err)
	}
	before, onDisk := readCounts(c), fileBytesAt(t, path)
	for _, f := range []Frame{
		{KindPut, 3, []byte("bad/key"), nil, nil},
		{KindPut, 2, []byte("same-seq"), nil, nil},
		{KindPut, 1, []byte("lower-seq"), nil, nil},
	} {
		if err := w.Append(context.Background(), f); err == nil {
			t.Fatalf("%+v accepted", f)
		}
	}
	wantDelta(t, delta(before, readCounts(c)), 0, 0, 0, 0, 0)
	if !bytes.Equal(fileBytesAt(t, path), onDisk) {
		t.Fatal("rejected input changed the segment")
	}
	if err := w.Append(context.Background(), emptyPut); err != nil { // seq 3
		t.Fatalf("writer unusable after rejected input: %v", err)
	}
}

// TestNewWriterRequiresFreshSegment: a writer only starts on a segment
// that holds just its header and is positioned after it. Recovery never
// continues an old segment (CLAUDE.md §10-B16).
func TestNewWriterRequiresFreshSegment(t *testing.T) {
	open := func(t *testing.T, content []byte, seekEnd bool) *os.File {
		path := filepath.Join(t.TempDir(), SegmentFileName(1))
		if err := os.WriteFile(path, content, 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		if seekEnd {
			if _, err := f.Seek(0, io.SeekEnd); err != nil {
				t.Fatal(err)
			}
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	withFrame := append(EncodeHeader(1), encoded(t, putAlpha)...)
	if _, err := NewWriter(open(t, withFrame, true), 1, stats.New()); err == nil {
		t.Fatal("writer accepted a segment with frames")
	}
	if _, err := NewWriter(open(t, EncodeHeader(1), false), 1, stats.New()); err == nil {
		t.Fatal("writer accepted a file positioned at offset 0")
	}
	if _, err := NewWriter(open(t, EncodeHeader(1), true), 1, nil); err == nil {
		t.Fatal("writer accepted nil counters")
	}
}
