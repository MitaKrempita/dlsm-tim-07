package dscan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"dlsm/internal/engine"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

// specPartitionOf je PI §16.2 izračunat u testu, nezavisno od
// internal/partition (oblast A): alpha → 13, beta → 7, gamma → 13.
func specPartitionOf(key []byte) uint32 {
	h := sha256.Sum256(key)
	return binary.BigEndian.Uint32(h[:4]) % PartitionCount
}

func TestSpecPartitionOfVector(t *testing.T) {
	if p := specPartitionOf([]byte("alpha")); p != 13 {
		t.Fatalf("alpha → %d, want 13 (PI §16.2 vector)", p)
	}
}

// fakeSource je sortirana mapa koja poštuje [start,end) i limit i ponovo
// koristi jedan bafer za vrednost, da se vidi da Subscan kopira.
type fakeSource struct {
	kv    map[string][]byte
	err   error
	calls int
	buf   []byte
	// onScan se zove na početku Scan-a (za proveru redosleda sa barijerom).
	onScan func()
}

func (s *fakeSource) Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error {
	s.calls++
	if s.onScan != nil {
		s.onScan()
	}
	if s.err != nil {
		return s.err
	}
	keys := make([]string, 0, len(s.kv))
	for k := range s.kv {
		if bytes.Compare([]byte(k), start) >= 0 && bytes.Compare([]byte(k), end) < 0 {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for i, k := range keys {
		if i == limit {
			break
		}
		s.buf = append(s.buf[:0], s.kv[k]...)
		emit([]byte(k), s.buf)
	}
	return nil
}

type fakeBarrier struct {
	captured  Captured
	err       error
	captures  int
	released  bool
	scanInWin bool // Scan je počeo između Capture i release
}

func (b *fakeBarrier) Capture(ctx context.Context) (Captured, func(), error) {
	b.captures++
	if b.err != nil {
		return Captured{}, nil, b.err
	}
	return b.captured, func() { b.released = true }, nil
}

func replica13(src *fakeSource, bar *fakeBarrier) Replica {
	return Replica{PartitionID: 13, Source: src, Barrier: bar, PartitionOf: specPartitionOf}
}

func req() Request {
	return Request{Epoch: 1, MetadataRevision: 1, Start: []byte("a"), End: []byte("z"), Limit: 100}
}

func TestSubscanHappyPath(t *testing.T) {
	src := &fakeSource{kv: map[string][]byte{"alpha": []byte("A"), "gamma": {0x00, 0xff}}}
	bar := &fakeBarrier{captured: Captured{CommitIndex: 7, AppliedIndex: 7}}
	src.onScan = func() {
		if bar.captures == 1 && !bar.released {
			bar.scanInWin = true
		}
	}
	res, err := replica13(src, bar).Subscan(context.Background(), req())
	if err != nil {
		t.Fatal(err)
	}
	if !bar.scanInWin {
		t.Fatal("Scan did not run between Capture and release")
	}
	if !bar.released {
		t.Fatal("barrier not released")
	}
	if res.PartitionID != 13 || res.Epoch != 1 || res.MetadataRevision != 1 ||
		res.CapturedCommitIndex != 7 || res.CapturedAppliedIndex != 7 || !res.Complete ||
		res.Limit != 100 || string(res.Start) != "a" || string(res.End) != "z" {
		t.Fatalf("header fields: %+v", res)
	}
	if len(res.Items) != 2 || string(res.Items[0].Key) != "alpha" || string(res.Items[0].Value) != "A" ||
		string(res.Items[1].Key) != "gamma" || !bytes.Equal(res.Items[1].Value, []byte{0x00, 0xff}) {
		t.Fatalf("items: %+v", res.Items)
	}
	// Vrednost je kopija: izvor je ponovo upotrebio bafer za drugu stavku.
	if string(res.Items[0].Value) != "A" {
		t.Fatal("value shares the source buffer")
	}
	want, _ := SubscanDigest(res)
	if res.Digest != want {
		t.Fatalf("digest %s, recomputed %s", res.Digest, want)
	}
}

func TestSubscanEmptyRange(t *testing.T) {
	src := &fakeSource{kv: map[string][]byte{"alpha": []byte("A")}}
	bar := &fakeBarrier{}
	r := req()
	r.Start, r.End = []byte("b"), []byte("c")
	res, err := replica13(src, bar).Subscan(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	if res.Items == nil || len(res.Items) != 0 || !res.Complete {
		t.Fatalf("empty result: %+v", res)
	}
}

func TestSubscanDataMismatch(t *testing.T) {
	// beta se hešira u particiju 7, a nalazi se u mehanizmu particije 13.
	src := &fakeSource{kv: map[string][]byte{"alpha": []byte("A"), "beta": []byte("B"), "gamma": []byte("G")}}
	bar := &fakeBarrier{}
	res, err := replica13(src, bar).Subscan(context.Background(), req())
	var m *DataMismatchError
	if !errors.As(err, &m) {
		t.Fatalf("err = %v, want *DataMismatchError", err)
	}
	if string(m.Key) != "beta" || m.Partition != 13 || m.HashedTo != 7 {
		t.Fatalf("mismatch = %+v", m)
	}
	if res != nil {
		t.Fatal("partial result returned with the error")
	}
	if !bar.released {
		t.Fatal("barrier not released after mismatch")
	}
}

func TestSubscanInvalidRequest(t *testing.T) {
	cases := map[string]func(r *Request){
		"epoch 0":      func(r *Request) { r.Epoch = 0 },
		"revision 0":   func(r *Request) { r.MetadataRevision = 0 },
		"bad start":    func(r *Request) { r.Start = []byte("a b") },
		"empty end":    func(r *Request) { r.End = nil },
		"start == end": func(r *Request) { r.End = r.Start },
		"start > end":  func(r *Request) { r.Start, r.End = r.End, r.Start },
		"limit 0":      func(r *Request) { r.Limit = 0 },
		"limit 1001":   func(r *Request) { r.Limit = 1001 },
	}
	for name, m := range cases {
		src := &fakeSource{}
		bar := &fakeBarrier{}
		r := req()
		m(&r)
		_, err := replica13(src, bar).Subscan(context.Background(), r)
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidRequest", name, err)
		}
		if bar.captures != 0 || src.calls != 0 {
			t.Errorf("%s: touched barrier (%d) or source (%d)", name, bar.captures, src.calls)
		}
	}
	src := &fakeSource{}
	bar := &fakeBarrier{}
	rep := replica13(src, bar)
	rep.PartitionID = 16
	if _, err := rep.Subscan(context.Background(), req()); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("partition 16: err = %v", err)
	}
}

func TestSubscanBarrierErrors(t *testing.T) {
	src := &fakeSource{kv: map[string][]byte{"alpha": []byte("A")}}
	bar := &fakeBarrier{err: context.DeadlineExceeded}
	_, err := replica13(src, bar).Subscan(context.Background(), req())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the barrier's error", err)
	}
	if src.calls != 0 {
		t.Fatal("source scanned although the barrier failed")
	}

	// Barijera koja vrati nejednake indekse je greška, ne rezultat.
	bar = &fakeBarrier{captured: Captured{CommitIndex: 8, AppliedIndex: 7}}
	src.calls = 0
	res, err := replica13(src, bar).Subscan(context.Background(), req())
	if err == nil || res != nil {
		t.Fatalf("unequal indexes: res %v err %v", res, err)
	}
	if src.calls != 0 {
		t.Fatal("source scanned although the barrier pair was unequal")
	}
	if !bar.released {
		t.Fatal("barrier not released")
	}
}

func TestSubscanSourceErrorPassesThrough(t *testing.T) {
	want := &engine.NotReadyError{Lifecycle: engine.LifecycleRecovering}
	src := &fakeSource{err: want}
	bar := &fakeBarrier{}
	res, err := replica13(src, bar).Subscan(context.Background(), req())
	var nr *engine.NotReadyError
	if !errors.As(err, &nr) || res != nil {
		t.Fatalf("res %v err %v, want *engine.NotReadyError", res, err)
	}
	if !bar.released {
		t.Fatal("barrier not released after source error")
	}
}

// Pravi mehanizam replike: ApplyCommitted sa identitetom particije 13, pa
// Subscan preko *engine.Engine kao Source.
func TestSubscanRealEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	e, err := engine.New(engine.Config{
		DataDir:          filepath.Join(t.TempDir(), "engine"),
		NodeID:           "storage-4",
		MemtableMaxBytes: engine.DefaultMemtableMaxBytes,
		Stats:            stats.New(),
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		Replica:          true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	apply := func(seq uint64, kind record.Kind, key, value string) {
		id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: seq}
		d, err := protocol.MutationDigest(id, kind, []byte(key), []byte(value))
		if err != nil {
			t.Fatal(err)
		}
		rep := record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: seq, Digest: d}
		if _, err := e.ApplyCommitted(ctx, rep, kind, []byte(key), []byte(value)); err != nil {
			t.Fatalf("apply %d: %v", seq, err)
		}
	}
	apply(1, record.KindPut, "alpha", "A1")
	apply(2, record.KindPut, "gamma", "G")
	apply(3, record.KindPut, "alpha", "A2")
	apply(4, record.KindDelete, "gamma", "")
	if _, err := e.Maintenance().Flush(ctx); err != nil {
		t.Fatal(err)
	}
	apply(5, record.KindPut, "gamma", "")

	bar := &fakeBarrier{captured: Captured{CommitIndex: 5, AppliedIndex: 5}}
	rep := Replica{PartitionID: 13, Source: e, Barrier: bar, PartitionOf: specPartitionOf}
	res, err := rep.Subscan(ctx, req())
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Items) != 2 || string(res.Items[0].Key) != "alpha" || string(res.Items[0].Value) != "A2" ||
		string(res.Items[1].Key) != "gamma" || len(res.Items[1].Value) != 0 {
		t.Fatalf("items: %+v", res.Items)
	}
	if res.CapturedCommitIndex != 5 || !res.Complete {
		t.Fatalf("header: %+v", res)
	}
	want, _ := SubscanDigest(res)
	if res.Digest != want {
		t.Fatal("digest mismatch")
	}
}
