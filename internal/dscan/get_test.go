package dscan

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dlsm/internal/engine"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

type fakeGetter struct {
	obs   map[string]engine.Observation
	err   error
	calls int
	onGet func()
}

func (g *fakeGetter) GetObserved(ctx context.Context, key []byte) (engine.Observation, error) {
	g.calls++
	if g.onGet != nil {
		g.onGet()
	}
	if g.err != nil {
		return engine.Observation{}, g.err
	}
	o, ok := g.obs[string(key)]
	if !ok {
		return engine.Observation{ObservedThrough: 9}, nil
	}
	return o, nil
}

func getReq(key string) GetRequest {
	return GetRequest{Epoch: 1, MetadataRevision: 1, Key: []byte(key)}
}

func TestGetHappyPath(t *testing.T) {
	buf := []byte("A")
	g := &fakeGetter{obs: map[string]engine.Observation{
		"alpha": {Value: buf, Found: true, MutationSequence: 4, ObservedThrough: 9},
		"gamma": {Value: []byte{}, Found: true, MutationSequence: 7, ObservedThrough: 9},
	}}
	bar := &fakeBarrier{captured: Captured{CommitIndex: 3, AppliedIndex: 3}}
	rep := Replica{PartitionID: 13, Barrier: bar, PartitionOf: specPartitionOf}
	readInWindow := false
	g.onGet = func() { readInWindow = bar.captures == 1 && !bar.released }

	res, err := rep.Get(context.Background(), g, getReq("alpha"))
	if err != nil {
		t.Fatal(err)
	}
	if !readInWindow {
		t.Fatal("engine read did not run between Capture and release")
	}
	if !res.Found || string(res.Value) != "A" || res.ObservedMutationSequence != 9 || res.CapturedCommitIndex != 3 ||
		res.CapturedAppliedIndex != 3 || res.PartitionID != 13 || res.Epoch != 1 || res.MetadataRevision != 1 || string(res.Key) != "alpha" {
		t.Fatalf("result %+v", res)
	}
	buf[0] = 'Z'
	if string(res.Value) != "A" {
		t.Fatal("value shares the engine buffer")
	}
	if !bar.released {
		t.Fatal("barrier not released")
	}

	// Prazna vrednost je found sa dužinom 0, nikad odsustvo.
	res, err = rep.Get(context.Background(), g, getReq("gamma"))
	if err != nil || !res.Found || res.Value == nil || len(res.Value) != 0 {
		t.Fatalf("empty value: %+v %v", res, err)
	}
	p := res.Encode()
	if !p.Found || p.Value != "" {
		t.Fatalf("payload %+v", p)
	}

	// Odsutan ključ iste particije (zeta ne, ona je 1; nađi ključ iz 13).
	var absent string
	for i := 0; ; i++ {
		absent = "absent" + strings.Repeat("x", i)
		if specPartitionOf([]byte(absent)) == 13 {
			break
		}
	}
	res, err = rep.Get(context.Background(), g, getReq(absent))
	if err != nil || res.Found || res.Value != nil || res.ObservedMutationSequence != 9 {
		t.Fatalf("absent: %+v %v", res, err)
	}
}

func TestGetRejectsBeforeBarrier(t *testing.T) {
	g := &fakeGetter{}
	bar := &fakeBarrier{}
	rep := Replica{PartitionID: 13, Barrier: bar, PartitionOf: specPartitionOf}
	cases := map[string]struct {
		req  GetRequest
		want error
	}{
		"bad key":    {GetRequest{Epoch: 1, MetadataRevision: 1, Key: []byte("a b")}, ErrInvalidRequest},
		"empty key":  {GetRequest{Epoch: 1, MetadataRevision: 1}, ErrInvalidRequest},
		"epoch 0":    {GetRequest{Epoch: 0, MetadataRevision: 1, Key: []byte("alpha")}, ErrInvalidRequest},
		"revision 0": {GetRequest{Epoch: 1, MetadataRevision: 0, Key: []byte("alpha")}, ErrInvalidRequest},
		"beta is 7":  {getReq("beta"), ErrWrongPartition},
	}
	for name, tc := range cases {
		_, err := rep.Get(context.Background(), g, tc.req)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	if bar.captures != 0 || g.calls != 0 {
		t.Fatalf("barrier captured %d times, engine read %d times", bar.captures, g.calls)
	}
}

func TestGetBarrierAndEngineErrors(t *testing.T) {
	g := &fakeGetter{}
	bar := &fakeBarrier{err: context.DeadlineExceeded}
	rep := Replica{PartitionID: 13, Barrier: bar, PartitionOf: specPartitionOf}
	if _, err := rep.Get(context.Background(), g, getReq("alpha")); !errors.Is(err, context.DeadlineExceeded) || g.calls != 0 {
		t.Fatalf("barrier error: %v, reads %d", err, g.calls)
	}

	bar = &fakeBarrier{captured: Captured{CommitIndex: 2, AppliedIndex: 1}}
	rep.Barrier = bar
	if res, err := rep.Get(context.Background(), g, getReq("alpha")); err == nil || res != nil || g.calls != 0 || !bar.released {
		t.Fatalf("unequal pair: %v %v reads %d released %v", res, err, g.calls, bar.released)
	}

	g = &fakeGetter{err: &engine.StorageIOError{Op: "sstable.get", Err: errors.New("crc")}}
	bar = &fakeBarrier{}
	rep.Barrier = bar
	var sio *engine.StorageIOError
	res, err := rep.Get(context.Background(), g, getReq("alpha"))
	if !errors.As(err, &sio) || res != nil || !bar.released {
		t.Fatalf("engine error: %v %v", res, err)
	}
}

func TestGetPayloadRoundTrip(t *testing.T) {
	res := &GetResult{PartitionID: 13, Epoch: 1, MetadataRevision: 1, CapturedCommitIndex: 3, CapturedAppliedIndex: 3,
		Key: []byte("alpha"), Found: true, Value: []byte{0x00, 0xff}, ObservedMutationSequence: 9}
	raw, err := json.Marshal(res.Encode())
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{`"partitionId":13`, `"capturedCommitIndex":3`, `"key":"alpha"`, `"found":true`, `"value":"AP8="`, `"observedMutationSequence":9`} {
		if !strings.Contains(string(raw), f) {
			t.Errorf("JSON lacks %s: %s", f, raw)
		}
	}
	var p GetPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	back, err := DecodeGet(p)
	if err != nil {
		t.Fatal(err)
	}
	if string(back.Value) != string(res.Value) || !back.Found || back.ObservedMutationSequence != 9 {
		t.Fatalf("decoded %+v", back)
	}

	absent := &GetResult{PartitionID: 13, Epoch: 1, MetadataRevision: 1, Key: []byte("alpha"), ObservedMutationSequence: 9}
	raw, _ = json.Marshal(absent.Encode())
	if !strings.Contains(string(raw), `"found":false,"value":""`) {
		t.Fatalf("absent JSON: %s", raw)
	}
	if back, err := DecodeGet(absent.Encode()); err != nil || back.Found || back.Value != nil {
		t.Fatalf("absent decode: %+v %v", back, err)
	}

	bad := map[string]func(p *GetPayload){
		"key":            func(p *GetPayload) { p.Key = "a b" },
		"epoch":          func(p *GetPayload) { p.Epoch = 0 },
		"pair":           func(p *GetPayload) { p.CapturedAppliedIndex = 2 },
		"negative seq":   func(p *GetPayload) { p.ObservedMutationSequence = -1 },
		"value no found": func(p *GetPayload) { p.Found = false },
		"base64":         func(p *GetPayload) { p.Value = "A" },
		"newline":        func(p *GetPayload) { p.Value = "AP\n8=" },
		"lax":            func(p *GetPayload) { p.Value = "AP9=" },
	}
	for name, m := range bad {
		p := res.Encode()
		m(&p)
		if _, err := DecodeGet(p); !errors.Is(err, ErrInvalidPayload) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

// Pravi mehanizam replike: redni broj opažanja raste sa svakom primenom,
// vrednost posle prepisivanja i tombstone-a je tačna, flush ne menja ništa.
func TestGetRealEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	e, err := engine.New(engine.Config{
		DataDir: filepath.Join(t.TempDir(), "engine"), NodeID: "storage-4",
		MemtableMaxBytes: engine.DefaultMemtableMaxBytes, Stats: stats.New(),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Replica: true,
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
	rep := Replica{PartitionID: 13, Barrier: &fakeBarrier{captured: Captured{CommitIndex: 1, AppliedIndex: 1}}, PartitionOf: specPartitionOf}
	get := func(key string) *GetResult {
		res, err := rep.Get(ctx, e, getReq(key))
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		return res
	}
	if r := get("alpha"); r.Found || r.ObservedMutationSequence != 0 {
		t.Fatalf("fresh engine: %+v", r)
	}
	apply(1, record.KindPut, "alpha", "A1")
	apply(2, record.KindPut, "gamma", "G")
	if r := get("alpha"); !r.Found || string(r.Value) != "A1" || r.ObservedMutationSequence != 2 {
		t.Fatalf("after 2: %+v", r)
	}
	apply(3, record.KindPut, "alpha", "A2")
	if _, err := e.Maintenance().Flush(ctx); err != nil {
		t.Fatal(err)
	}
	apply(4, record.KindDelete, "gamma", "")
	if r := get("alpha"); !r.Found || string(r.Value) != "A2" || r.ObservedMutationSequence != 4 {
		t.Fatalf("after flush: %+v", r)
	}
	if r := get("gamma"); r.Found || r.ObservedMutationSequence != 4 {
		t.Fatalf("tombstone: %+v", r)
	}
	apply(5, record.KindPut, "gamma", "")
	if r := get("gamma"); !r.Found || len(r.Value) != 0 || r.ObservedMutationSequence != 5 {
		t.Fatalf("empty: %+v", r)
	}
}
