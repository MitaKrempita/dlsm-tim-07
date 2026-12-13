package dscan

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// cluster je 16 primarnih replika nad lažnim izvorima, jedna mapa i
// transport koji zove pravo Replica.Subscan, uz kuke za izobličavanje
// odgovora i grešaka po particiji.
type cluster struct {
	t        *testing.T
	kv       map[string][]byte // ceo model: ključ → vrednost (živi)
	sources  [PartitionCount]*fakeSource
	barriers [PartitionCount]*fakeBarrier
	view     *fakeView
	views    *fakeViews
	counters *fakeCounters
	// tamper menja odgovor particije pre vraćanja; err zamenjuje odgovor.
	tamper map[uint32]func(p *Payload)
	err    map[uint32]error
	// errOnce vraća grešku samo pri prvom pokušaju te particije.
	errOnce map[uint32]error
	mu      sync.Mutex
	sent    map[uint32][]Request // zahtevi po particiji
	targets map[uint32][]Target
}

type fakeView struct {
	revision uint64
	targets  [PartitionCount]Target
}

func (v *fakeView) Revision() uint64       { return v.revision }
func (v *fakeView) Target(p uint32) Target { return v.targets[p] }

type fakeViews struct {
	current   View
	err       error
	refreshed View
	refErr    error
	refreshes atomic.Int64
}

func (v *fakeViews) Current(ctx context.Context) (View, error) { return v.current, v.err }
func (v *fakeViews) Refresh(ctx context.Context) (View, error) {
	v.refreshes.Add(1)
	if v.refErr != nil {
		return nil, v.refErr
	}
	if v.refreshed == nil {
		return v.current, nil
	}
	return v.refreshed, nil
}

type fakeCounters struct{ started, sent, received, ok, failed atomic.Int64 }

func (c *fakeCounters) DistributedScanStarted()   { c.started.Add(1) }
func (c *fakeCounters) PartitionSubscanSent()     { c.sent.Add(1) }
func (c *fakeCounters) PartitionSubscanReceived() { c.received.Add(1) }
func (c *fakeCounters) DistributedScanSucceeded() { c.ok.Add(1) }
func (c *fakeCounters) DistributedScanFailed()    { c.failed.Add(1) }

func (c *fakeCounters) snapshot() [5]int64 {
	return [5]int64{c.started.Load(), c.sent.Load(), c.received.Load(), c.ok.Load(), c.failed.Load()}
}

func newView(revision uint64, epoch uint64) *fakeView {
	v := &fakeView{revision: revision}
	for p := uint32(0); p < PartitionCount; p++ {
		v.targets[p] = Target{PartitionID: p, Epoch: epoch, PrimaryNodeID: fmt.Sprintf("storage-%d", p%5+1)}
	}
	return v
}

// newCluster puni svaku particiju sa bar perPartition ključeva: k0000,
// k0001, ... raspoređeni hešom PI §16.2.
func newCluster(t *testing.T, perPartition int) *cluster {
	c := &cluster{t: t, kv: map[string][]byte{}, tamper: map[uint32]func(*Payload){}, err: map[uint32]error{},
		errOnce: map[uint32]error{}, sent: map[uint32][]Request{}, targets: map[uint32][]Target{}}
	for p := range c.sources {
		c.sources[p] = &fakeSource{kv: map[string][]byte{}}
		c.barriers[p] = &fakeBarrier{captured: Captured{CommitIndex: uint64(p) + 1, AppliedIndex: uint64(p) + 1}}
	}
	var counts [PartitionCount]int
	for i := 0; ; i++ {
		key := fmt.Sprintf("k%04d", i)
		p := specPartitionOf([]byte(key))
		if counts[p] >= perPartition {
			full := true
			for _, n := range counts {
				if n < perPartition {
					full = false
				}
			}
			if full {
				break
			}
			continue
		}
		counts[p]++
		value := []byte(fmt.Sprintf("v%d-%d", p, i))
		if i%7 == 0 {
			value = []byte{} // prazna vrednost je živa
		}
		c.kv[key] = value
		c.sources[p].kv[key] = value
	}
	c.view = newView(1, 1)
	c.views = &fakeViews{current: c.view}
	c.counters = &fakeCounters{}
	return c
}

func (c *cluster) Subscan(ctx context.Context, target Target, revision uint64, req Request) (Payload, error) {
	p := target.PartitionID
	c.mu.Lock()
	c.sent[p] = append(c.sent[p], req)
	c.targets[p] = append(c.targets[p], target)
	attempt := len(c.sent[p])
	c.mu.Unlock()
	if err := c.err[p]; err != nil {
		return Payload{}, err
	}
	if err := c.errOnce[p]; err != nil && attempt == 1 {
		return Payload{}, err
	}
	rep := Replica{PartitionID: p, Source: c.sources[p], Barrier: c.barriers[p], PartitionOf: specPartitionOf}
	res, err := rep.Subscan(ctx, req)
	if err != nil {
		return Payload{}, err
	}
	payload := res.Encode()
	if f := c.tamper[p]; f != nil {
		f(&payload)
	}
	return payload, nil
}

func (c *cluster) coordinator() *Coordinator {
	return &Coordinator{Views: c.views, Transport: c, PartitionOf: specPartitionOf, Counters: c.counters}
}

// model je nezavisni oracle: sortirani živi ključevi u [start,end), prvih
// limit.
func (c *cluster) model(start, end string, limit int) []Item {
	keys := make([]string, 0, len(c.kv))
	for k := range c.kv {
		if k >= start && k < end {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]Item, 0, len(keys))
	for _, k := range keys {
		out = append(out, Item{Key: []byte(k), Value: c.kv[k]})
	}
	return out
}

// resign ponovo izračunava sintaksno ispravan digest nad izmenjenim
// sadržajem, da odbijanje dođe od ciljane provere (SCN-005).
func resign(p *Payload) {
	res, err := decodeUnchecked(*p)
	if err != nil {
		panic(err)
	}
	d, err := SubscanDigest(res)
	if err != nil {
		panic(err)
	}
	p.ResultDigest = d.String()
}

func sameItems(a, b []Item) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i].Key, b[i].Key) || !bytes.Equal(a[i].Value, b[i].Value) {
			return false
		}
	}
	return true
}

func TestScanMergesAllPartitions(t *testing.T) {
	c := newCluster(t, 4)
	for _, limit := range []int{1, 7, 30, 1000} {
		c.counters = &fakeCounters{}
		res, err := c.coordinator().Scan(context.Background(), []byte("k"), []byte("l"), limit)
		if err != nil {
			t.Fatalf("limit %d: %v", limit, err)
		}
		if want := c.model("k", "l", limit); !sameItems(res.Items, want) {
			t.Fatalf("limit %d: items differ from the model\n got %d items\nwant %d items", limit, len(res.Items), len(want))
		}
		if len(res.ObservedPartitions) != PartitionCount {
			t.Fatalf("observed %d partitions", len(res.ObservedPartitions))
		}
		for p, o := range res.ObservedPartitions {
			if o.PartitionID != uint32(p) || o.Epoch != 1 {
				t.Fatalf("observed[%d] = %+v", p, o)
			}
		}
		if got := c.counters.snapshot(); got != [5]int64{1, 16, 16, 1, 0} {
			t.Fatalf("limit %d: counters %v", limit, got)
		}
	}
}

// Svaka particija dobija ceo javni limit, nikad deo (CP2 §24.1).
func TestScanSendsWholeLimitToEveryPartition(t *testing.T) {
	c := newCluster(t, 3)
	if _, err := c.coordinator().Scan(context.Background(), []byte("k"), []byte("l"), 5); err != nil {
		t.Fatal(err)
	}
	for p := uint32(0); p < PartitionCount; p++ {
		reqs := c.sent[p]
		if len(reqs) != 1 || reqs[0].Limit != 5 || string(reqs[0].Start) != "k" || string(reqs[0].End) != "l" ||
			reqs[0].Epoch != 1 || reqs[0].MetadataRevision != 1 {
			t.Fatalf("partition %d got %+v", p, reqs)
		}
	}
	// Jedna particija sa svim najranijim ključevima: limit 2 i dalje vraća
	// njena dva ključa, ne po jedan iz dve particije.
	c = newCluster(t, 2)
	for k := range c.kv {
		delete(c.kv, k)
	}
	for p := range c.sources {
		c.sources[p].kv = map[string][]byte{}
	}
	// k0000 i k0004 su iste particije? Ne nužno; uzmi prve dve iz jedne.
	var owner uint32
	var picked []string
	for i := 0; len(picked) < 2; i++ {
		key := fmt.Sprintf("k%04d", i)
		p := specPartitionOf([]byte(key))
		if len(picked) == 0 {
			owner = p
		}
		if p == owner {
			picked = append(picked, key)
		}
	}
	for _, k := range picked {
		c.kv[k] = []byte("x")
		c.sources[owner].kv[k] = []byte("x")
	}
	// I jedan kasniji ključ u drugoj particiji.
	for i := 100; ; i++ {
		key := fmt.Sprintf("k%04d", i)
		if p := specPartitionOf([]byte(key)); p != owner {
			c.kv[key] = []byte("y")
			c.sources[p].kv[key] = []byte("y")
			break
		}
	}
	res, err := c.coordinator().Scan(context.Background(), []byte("k"), []byte("l"), 2)
	if err != nil {
		t.Fatal(err)
	}
	if !sameItems(res.Items, c.model("k", "l", 2)) || string(res.Items[0].Key) != picked[0] || string(res.Items[1].Key) != picked[1] {
		t.Fatalf("items %v", res.Items)
	}
}

func TestScanInvalidRequest(t *testing.T) {
	c := newCluster(t, 1)
	for name, args := range map[string][3]any{
		"bad start": {[]byte("k k"), []byte("l"), 1}, "equal": {[]byte("k"), []byte("k"), 1},
		"reversed": {[]byte("l"), []byte("k"), 1}, "limit 0": {[]byte("k"), []byte("l"), 0}, "limit 1001": {[]byte("k"), []byte("l"), 1001},
	} {
		_, err := c.coordinator().Scan(context.Background(), args[0].([]byte), args[1].([]byte), args[2].(int))
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if got := c.counters.snapshot(); got != [5]int64{} || len(c.sent) != 0 {
		t.Fatalf("invalid requests touched counters %v or transport %v", got, c.sent)
	}
}

func TestScanMetadataUnavailable(t *testing.T) {
	c := newCluster(t, 1)
	c.views.err = errors.New("meta down")
	_, err := c.coordinator().Scan(context.Background(), []byte("k"), []byte("l"), 10)
	var se *ScanError
	if !errors.As(err, &se) || se.Code != CodeMetadataUnavailable {
		t.Fatalf("err = %v", err)
	}
	if got := c.counters.snapshot(); got != [5]int64{} {
		t.Fatalf("counters %v, want none (started only after the map)", got)
	}
}

func scanFails(t *testing.T, c *cluster, wantCode string, wantPartitions ...uint32) *ScanError {
	t.Helper()
	res, err := c.coordinator().Scan(context.Background(), []byte("k"), []byte("l"), 50)
	var se *ScanError
	if !errors.As(err, &se) {
		t.Fatalf("err = %v, want *ScanError", err)
	}
	if res != nil {
		t.Fatal("partial result returned with the error")
	}
	if se.Code != wantCode {
		t.Fatalf("code %s (%s), want %s", se.Code, se.Reason, wantCode)
	}
	if fmt.Sprint(se.Partitions) != fmt.Sprint(wantPartitions) {
		t.Fatalf("partitions %v, want %v", se.Partitions, wantPartitions)
	}
	if got := c.counters.snapshot(); got[0] != 1 || got[3] != 0 || got[4] != 1 {
		t.Fatalf("counters %v: want started 1, succeeded 0, failed 1", got)
	}
	return se
}

func TestScanFailsOnMissingPartition(t *testing.T) {
	c := newCluster(t, 3)
	c.err[5] = errors.New("connection refused")
	scanFails(t, c, CodePartitionUnavailable, 5)
	if got := c.counters.snapshot(); got[1] != 16 || got[2] != 15 {
		t.Fatalf("sent %d received %d", got[1], got[2])
	}

	c = newCluster(t, 3)
	c.err[5] = context.DeadlineExceeded
	scanFails(t, c, CodeDeadlineExceeded, 5)

	c = newCluster(t, 3)
	c.err[5] = &RemoteError{Code: "PARTITION_NOT_APPLIED", Reason: "barrier"}
	c.err[9] = &RemoteError{Code: "PARTITION_NOT_READY", Reason: "recovering"}
	se := scanFails(t, c, "PARTITION_NOT_APPLIED", 5, 9)
	if !strings.Contains(se.Reason, "barrier") {
		t.Fatalf("reason %q", se.Reason)
	}
}

func TestScanRejectsInvalidSubresults(t *testing.T) {
	cases := map[string]struct {
		tamper func(p *Payload)
		code   string
	}{
		"incomplete":       {func(p *Payload) { p.Complete = false }, CodeInvalidProtocolMessage},
		"count":            {func(p *Payload) { p.Count++ }, CodeInvalidProtocolMessage},
		"bad base64":       {func(p *Payload) { p.Items[0].Value = "%%%" }, CodeInvalidProtocolMessage},
		"bad digest":       {func(p *Payload) { p.ResultDigest = strings.Repeat("a", 64) }, CodeInvalidProtocolMessage},
		"stale digest":     {func(p *Payload) { p.Items[0].Value = "QQ==" }, CodeInvalidProtocolMessage},
		"wrong partition":  {func(p *Payload) { p.PartitionID = (p.PartitionID + 1) % 16; resign(p) }, CodeInvalidProtocolMessage},
		"wrong epoch":      {func(p *Payload) { p.Epoch = 2; resign(p) }, CodeInvalidProtocolMessage},
		"wrong revision":   {func(p *Payload) { p.MetadataRevision = 2; resign(p) }, CodeInvalidProtocolMessage},
		"wrong bounds":     {func(p *Payload) { p.End = "m"; resign(p) }, CodeInvalidProtocolMessage},
		"wrong limit":      {func(p *Payload) { p.Limit = 49; resign(p) }, CodeInvalidProtocolMessage},
		"unsorted":         {func(p *Payload) { p.Items[0], p.Items[1] = p.Items[1], p.Items[0]; resign(p) }, CodeInvalidProtocolMessage},
		"local duplicate":  {func(p *Payload) { p.Items[1] = p.Items[0]; resign(p) }, CodeInvalidProtocolMessage},
		"out of range":     {func(p *Payload) { p.Items[0].Key = "a"; resign(p) }, CodeInvalidProtocolMessage},
		"foreign key hash": {func(p *Payload) { p.Items[0].Key = "zzz-foreign"; p.Items = p.Items[:1]; p.Count = 1; resign(p) }, CodePartitionDataMismatch},
	}
	for name, tc := range cases {
		c := newCluster(t, 3)
		// Ključ sa tuđim hešom mora biti u granicama i posle ostalih; obezbedi.
		if name == "foreign key hash" {
			var foreign string
			for i := 0; ; i++ {
				foreign = fmt.Sprintf("kz%04d", i)
				if specPartitionOf([]byte(foreign)) != 3 {
					break
				}
			}
			tc.tamper = func(p *Payload) { p.Items = []PayloadItem{{Key: foreign, Value: ""}}; p.Count = 1; resign(p) }
		}
		c.tamper[3] = tc.tamper
		t.Run(name, func(t *testing.T) { scanFails(t, c, tc.code, 3) })
	}
}

// Isti ključ iz dve particije je DUPLICATE_PARTITION_KEY, ne izbor jednog
// (CP2 §25.1 korak 8). Provera heša u koraku 6 to hvata ranije kad je
// `partition.Of` tačan, pa je ovo odbrana u dubini: spajanje se testira
// direktno.
func TestMergeDuplicateKey(t *testing.T) {
	mk := func(p uint32, keys ...string) *Result {
		r := &Result{PartitionID: p}
		for _, k := range keys {
			r.Items = append(r.Items, Item{Key: []byte(k), Value: []byte{byte(p)}})
		}
		return r
	}
	results := []*Result{mk(0, "a", "c"), mk(1, "b", "c"), mk(2)}
	_, err := merge(results, 10)
	var dup *duplicateKeyError
	if !errors.As(err, &dup) || string(dup.key) != "c" || fmt.Sprint(dup.partitions) != "[0 1]" {
		t.Fatalf("err = %v", err)
	}
	// Duplikat iza limita se ne pregleda: prvih 2 su a, b.
	items, err := merge(results, 2)
	if err != nil || len(items) != 2 || string(items[0].Key) != "a" || string(items[1].Key) != "b" {
		t.Fatalf("items %v err %v", items, err)
	}
	// Bez duplikata: globalni redosled po bajtovima, vrednost prati particiju.
	items, err = merge([]*Result{mk(0, "a", "c"), mk(1, "b", "d"), mk(2, "~")}, 10)
	if err != nil || len(items) != 5 || string(items[2].Key) != "c" || items[2].Value[0] != 0 || string(items[4].Key) != "~" {
		t.Fatalf("items %v err %v", items, err)
	}
}

// Ključ falsifikovan u odgovoru druge particije pada na proveri heša te
// particije, sa ispravnim digest-om (SCN-005: digest ne dokazuje sadržaj).
func TestScanForgedKeyInSecondPartition(t *testing.T) {
	c := newCluster(t, 3)
	var stolen string
	for k := range c.sources[7].kv {
		if stolen == "" || k < stolen {
			stolen = k
		}
	}
	c.tamper[11] = func(p *Payload) {
		p.Items = append(p.Items, PayloadItem{Key: stolen, Value: "QQ=="})
		sort.Slice(p.Items, func(i, j int) bool { return p.Items[i].Key < p.Items[j].Key })
		p.Count = len(p.Items)
		resign(p)
	}
	se := scanFails(t, c, CodePartitionDataMismatch, 11)
	if !strings.Contains(se.Reason, stolen) {
		t.Fatalf("reason %q", se.Reason)
	}
}

// Neslaganje nadležnosti dozvoljava jedno osvežavanje mape i jedno
// ponavljanje unutar istog roka; drugo neslaganje je kraj (CP2 §15.1 korak
// 7, §25.3).
func TestScanRefreshesMapOnce(t *testing.T) {
	c := newCluster(t, 2)
	fresh := newView(2, 1)
	fresh.targets[4].PrimaryNodeID = "storage-9"
	fresh.targets[4].Epoch = 1
	c.views.refreshed = fresh
	c.errOnce[4] = &RemoteError{Code: CodeNotPrimary, Reason: "moved"}
	c.errOnce[12] = &RemoteError{Code: CodeStaleEpoch, Reason: "stale"}
	res, err := c.coordinator().Scan(context.Background(), []byte("k"), []byte("l"), 50)
	if err != nil {
		t.Fatal(err)
	}
	if !sameItems(res.Items, c.model("k", "l", 50)) {
		t.Fatal("items differ from the model")
	}
	if n := c.views.refreshes.Load(); n != 1 {
		t.Fatalf("refreshes %d, want exactly 1 for two partitions", n)
	}
	if len(c.sent[4]) != 2 || c.targets[4][1].PrimaryNodeID != "storage-9" || c.sent[4][1].MetadataRevision != 2 {
		t.Fatalf("retry of 4: %+v %+v", c.sent[4], c.targets[4])
	}
	if got := c.counters.snapshot(); got != [5]int64{1, 18, 16, 1, 0} {
		t.Fatalf("counters %v", got)
	}

	// Drugo neslaganje posle osvežavanja: neuspeh sa tim kodom, bez trećeg
	// pokušaja.
	c = newCluster(t, 2)
	c.views.refreshed = newView(2, 1)
	c.err[4] = &RemoteError{Code: CodeNotPrimary, Reason: "still moved"}
	scanFails(t, c, CodeNotPrimary, 4)
	if len(c.sent[4]) != 2 || c.views.refreshes.Load() != 1 {
		t.Fatalf("attempts %d refreshes %d", len(c.sent[4]), c.views.refreshes.Load())
	}

	// Osvežavanje ne uspe: METADATA_UNAVAILABLE za tu particiju.
	c = newCluster(t, 2)
	c.views.refErr = errors.New("meta down")
	c.errOnce[4] = &RemoteError{Code: CodeMetadataRevisionMismatch, Reason: "rev"}
	scanFails(t, c, CodeMetadataUnavailable, 4)

	// Kod koji nije nadležnost se ne ponavlja.
	c = newCluster(t, 2)
	c.errOnce[4] = &RemoteError{Code: "PARTITION_NOT_APPLIED", Reason: "x"}
	scanFails(t, c, "PARTITION_NOT_APPLIED", 4)
	if len(c.sent[4]) != 1 || c.views.refreshes.Load() != 0 {
		t.Fatalf("attempts %d refreshes %d", len(c.sent[4]), c.views.refreshes.Load())
	}
}

// RETURN_ERROR na hook-u pre spajanja: kandidati odbačeni, INTERNAL_ERROR
// bez stavki, neuspeh izbrojan jednom (CP2 §29.3). Hook se dostiže tek kad
// je svih 16 provereno.
func TestScanFailpointBeforeMerge(t *testing.T) {
	var hits atomic.Int64
	orig := hitFailpoint
	hitFailpoint = func(ctx context.Context, name string) error {
		if name != FailpointBeforeMerge {
			t.Errorf("hook %q", name)
		}
		hits.Add(1)
		return errors.New("injected")
	}
	defer func() { hitFailpoint = orig }()

	c := newCluster(t, 2)
	scanFails(t, c, CodeInternalError)
	if hits.Load() != 1 {
		t.Fatalf("hook hit %d times", hits.Load())
	}
	// Sa jednom neuspelom particijom hook se ne dostiže.
	hits.Store(0)
	c = newCluster(t, 2)
	c.err[2] = errors.New("down")
	scanFails(t, c, CodePartitionUnavailable, 2)
	if hits.Load() != 0 {
		t.Fatal("hook reached without 16 valid results")
	}
}

func TestScanContextDeadline(t *testing.T) {
	c := newCluster(t, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.coordinator().Scan(ctx, []byte("k"), []byte("l"), 50)
	var se *ScanError
	if !errors.As(err, &se) || se.Code != CodeDeadlineExceeded || len(se.Partitions) != 16 {
		t.Fatalf("err = %v", err)
	}
}
