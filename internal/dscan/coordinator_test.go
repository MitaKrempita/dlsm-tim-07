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

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/transport"
)

// localNode je ulazni čvor koordinatora u testu; particije sa primarnom
// storage-1 (p ≡ 0 mod 5: 0, 5, 10, 15) idu lokalnim putem, ostale kroz
// Forward.
const localNode = "storage-1"

// cluster je 16 primarnih replika nad lažnim izvorima, jedna mapa i par
// Primary/Forward koji zove pravo Replica.Handle i dopunjava omotač kao
// peer, uz kuke za izobličavanje odgovora i grešaka po particiji.
type cluster struct {
	t        *testing.T
	kv       map[string][]byte // ceo model: ključ → vrednost (živi)
	sources  [PartitionCount]*fakeSource
	barriers [PartitionCount]*fakeBarrier
	view     *fakeView
	views    *fakeViews
	counters *fakeCounters
	// tamper menja odgovor particije pre vraćanja; err zamenjuje odgovor
	// udaljene particije greškom transporta; reply zamenjuje odgovor kodom
	// greške iz omotača; replyOnce samo pri prvom pokušaju.
	tamper    map[uint32]func(r *protocol.Response)
	err       map[uint32]error
	reply     map[uint32]string
	replyOnce map[uint32]string
	mu        sync.Mutex
	sent      map[uint32][]protocol.Request // zahtevi po particiji, kako su poslati
	local     int
	forwarded int
}

type fakeView struct {
	revision uint64
	auth     [PartitionCount]protocol.Authority
}

func (v *fakeView) Revision() uint64                      { return v.revision }
func (v *fakeView) Authority(p uint32) protocol.Authority { return v.auth[p] }
func (v *fakeView) primary(p uint32, node string) *fakeView {
	// Preseli primarnu i zadrži tri različite dodeljene replike, da
	// nadležnost ostane važeća.
	ids := []string{node}
	for i := 1; len(ids) < 3; i++ {
		if other := fmt.Sprintf("storage-%d", i); other != node {
			ids = append(ids, other)
		}
	}
	v.auth[p].PrimaryNodeID, v.auth[p].ReplicaIDs = node, ids
	return v
}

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

// fakeCounters su brojači ulaznog čvora; received je zbir
// `partitionSubscansReceived` svih primarnih (CP2 §27.2), koji uvećava
// Replica.Handle, ne koordinator.
type fakeCounters struct{ started, sent, received, ok, failed atomic.Int64 }

func (c *fakeCounters) DistributedScanStarted()   { c.started.Add(1) }
func (c *fakeCounters) PartitionSubscanSent()     { c.sent.Add(1) }
func (c *fakeCounters) PartitionSubscanReceived() { c.received.Add(1) }
func (c *fakeCounters) DistributedScanSucceeded() { c.ok.Add(1) }
func (c *fakeCounters) DistributedScanFailed()    { c.failed.Add(1) }

func (c *fakeCounters) snapshot() [5]int64 {
	return [5]int64{c.started.Load(), c.sent.Load(), c.received.Load(), c.ok.Load(), c.failed.Load()}
}

// newView je mapa PI §16.3: primarna storage[(p) mod 5], pomoćne +1 i +2.
func newView(revision uint64, epoch uint64) *fakeView {
	v := &fakeView{revision: revision}
	for p := uint32(0); p < PartitionCount; p++ {
		node := func(i uint32) string { return fmt.Sprintf("storage-%d", (p+i)%5+1) }
		v.auth[p] = protocol.Authority{MetadataRevision: revision, Epoch: epoch, PrimaryNodeID: node(0), ReplicaIDs: []string{node(0), node(1), node(2)}}
	}
	return v
}

// newCluster puni svaku particiju sa bar perPartition ključeva: k0000,
// k0001, ... raspoređeni hešom PI §16.2.
func newCluster(t *testing.T, perPartition int) *cluster {
	c := &cluster{t: t, kv: map[string][]byte{}, tamper: map[uint32]func(*protocol.Response){}, err: map[uint32]error{},
		reply: map[uint32]string{}, replyOnce: map[uint32]string{}, sent: map[uint32][]protocol.Request{}}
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

// handle je ono što radi primarna: Replica.Handle pa omotač kao peer.
func (c *cluster) handle(ctx context.Context, req protocol.Request) protocol.Response {
	p := req.PartitionID
	c.mu.Lock()
	c.sent[p] = append(c.sent[p], req)
	attempt := len(c.sent[p])
	c.mu.Unlock()
	if req.MessageType != protocol.PartitionScan || req.ProtocolVersion != protocol.Version || req.SourceNodeID != localNode {
		c.t.Errorf("partition %d: malformed request %+v", p, req)
	}
	code := c.reply[p]
	if once := c.replyOnce[p]; once != "" && attempt == 1 {
		code = once
	}
	var res protocol.Response
	if code != "" {
		c.counters.PartitionSubscanReceived() // primarna je primila zahtev i odbila ga
		res = protocol.Response{Code: code, PartitionID: p, Epoch: req.Epoch, MetadataRevision: req.MetadataRevision}
	} else {
		rep := Replica{PartitionID: p, Source: c.sources[p], Barrier: c.barriers[p], PartitionOf: specPartitionOf, Received: c.counters}
		res = rep.Handle(ctx, req)
	}
	res, _ = peerFill(req, res)
	if f := c.tamper[p]; f != nil {
		f(&res)
	}
	return res
}

func (c *cluster) primary(ctx context.Context, req protocol.Request) protocol.Response {
	if req.RouteHop != 0 || req.TargetNodeID != localNode {
		c.t.Errorf("local call with routeHop %d to %s", req.RouteHop, req.TargetNodeID)
	}
	c.mu.Lock()
	c.local++
	c.mu.Unlock()
	return c.handle(ctx, req)
}

func (c *cluster) forward(ctx context.Context, req protocol.Request) (protocol.Response, error) {
	if req.RouteHop != 1 || req.TargetNodeID == localNode || !protocol.ValidStorageNodeID(req.TargetNodeID) {
		c.t.Errorf("forwarded call with routeHop %d to %s", req.RouteHop, req.TargetNodeID)
	}
	c.mu.Lock()
	c.forwarded++
	c.mu.Unlock()
	if err := c.err[req.PartitionID]; err != nil {
		c.mu.Lock()
		c.sent[req.PartitionID] = append(c.sent[req.PartitionID], req)
		c.mu.Unlock()
		return protocol.Response{}, err
	}
	return c.handle(ctx, req), nil
}

func (c *cluster) coordinator() *Coordinator {
	return &Coordinator{NodeID: localNode, Views: c.views, Primary: c.primary, Forward: c.forward, PartitionOf: specPartitionOf, Counters: c.counters}
}

func (c *cluster) scan(ctx context.Context, start, end string, limit int) (*ScanResult, error) {
	return c.coordinator().Scan(failpoint.WithRequestID(ctx, "req-1"), []byte(start), []byte(end), limit)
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
		c.local, c.forwarded = 0, 0
		res, err := c.scan(context.Background(), "k", "l", limit)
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
		// Isti kod za lokalnu i udaljenu primarnu: 4 lokalna, 12 prosleđena.
		if c.local != 4 || c.forwarded != 12 {
			t.Fatalf("local %d forwarded %d", c.local, c.forwarded)
		}
	}
	// Svaki zahtev nosi requestId iz ctx-a, identitet iz pogleda i ceo limit.
	for p := uint32(0); p < PartitionCount; p++ {
		r := c.sent[p][len(c.sent[p])-1]
		if r.RequestID != "req-1" || r.Epoch != 1 || r.MetadataRevision != 1 || r.Limit != 1000 || r.Start != "k" || r.End != "l" ||
			r.TargetNodeID != c.view.auth[p].PrimaryNodeID {
			t.Fatalf("partition %d request %+v", p, r)
		}
	}
}

// ScanPublic daje oblik javnog handlera: stavke i epohe pri uspehu, kod i
// neuspele particije pri neuspehu, INVALID_REQUEST bez rada.
func TestScanPublic(t *testing.T) {
	c := newCluster(t, 2)
	items, epochs, failed, code := c.coordinator().ScanPublic(context.Background(), "k", "l", 10)
	if code != "" || failed != nil || !sameItems(items, c.model("k", "l", 10)) || epochs != [PartitionCount]uint64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1} {
		t.Fatalf("success: code %q failed %v epochs %v", code, failed, epochs)
	}
	c.err[3] = errors.New("down")
	items, _, failed, code = c.coordinator().ScanPublic(context.Background(), "k", "l", 10)
	if code != protocol.CodePartitionUnavailable || fmt.Sprint(failed) != "[3]" || items != nil {
		t.Fatalf("failure: code %q failed %v items %v", code, failed, items)
	}
	before := c.counters.snapshot()
	if _, _, _, code = c.coordinator().ScanPublic(context.Background(), "l", "k", 10); code != protocol.CodeInvalidRequest || c.counters.snapshot() != before {
		t.Fatalf("invalid: code %q", code)
	}
}

// Svaka particija dobija ceo javni limit, nikad deo (CP2 §24.1).
func TestScanSendsWholeLimitToEveryPartition(t *testing.T) {
	c := newCluster(t, 3)
	if _, err := c.scan(context.Background(), "k", "l", 5); err != nil {
		t.Fatal(err)
	}
	for p := uint32(0); p < PartitionCount; p++ {
		reqs := c.sent[p]
		if len(reqs) != 1 || reqs[0].Limit != 5 || reqs[0].Start != "k" || reqs[0].End != "l" || reqs[0].Epoch != 1 || reqs[0].MetadataRevision != 1 {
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
	for i := 100; ; i++ {
		key := fmt.Sprintf("k%04d", i)
		if p := specPartitionOf([]byte(key)); p != owner {
			c.kv[key] = []byte("y")
			c.sources[p].kv[key] = []byte("y")
			break
		}
	}
	res, err := c.scan(context.Background(), "k", "l", 2)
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
		"bad start": {"k k", "l", 1}, "equal": {"k", "k", 1}, "reversed": {"l", "k", 1}, "limit 0": {"k", "l", 0}, "limit 1001": {"k", "l", 1001},
	} {
		_, err := c.scan(context.Background(), args[0].(string), args[1].(string), args[2].(int))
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
	_, err := c.scan(context.Background(), "k", "l", 10)
	var se *ScanError
	if !errors.As(err, &se) || se.Code != protocol.CodeMetadataUnavailable {
		t.Fatalf("err = %v", err)
	}
	if got := c.counters.snapshot(); got != [5]int64{} {
		t.Fatalf("counters %v, want none (started only after the map)", got)
	}
	// Pogled bez važeće nadležnosti za jednu particiju: ne računa se iz
	// formule, ta particija pada kao METADATA_UNAVAILABLE (CP2 §10).
	c = newCluster(t, 1)
	c.view.auth[6].ReplicaIDs = c.view.auth[6].ReplicaIDs[:2]
	scanFails(t, c, protocol.CodeMetadataUnavailable, 6)
	if len(c.sent[6]) != 0 {
		t.Fatal("request sent without a valid authority")
	}
}

func scanFails(t *testing.T, c *cluster, wantCode string, wantPartitions ...uint32) *ScanError {
	t.Helper()
	res, err := c.scan(context.Background(), "k", "l", 50)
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
	c.err[6] = errors.New("connection refused")
	scanFails(t, c, protocol.CodePartitionUnavailable, 6)
	if got := c.counters.snapshot(); got[1] != 16 || got[2] != 15 {
		t.Fatalf("sent %d received %d", got[1], got[2])
	}

	c = newCluster(t, 3)
	c.err[6] = context.DeadlineExceeded
	scanFails(t, c, protocol.CodeDeadlineExceeded, 6)

	// Omotač koji transport odbije nikad ne stigne do kapije; ista kategorija.
	c = newCluster(t, 3)
	c.err[6] = transport.ErrInvalidResponse
	scanFails(t, c, protocol.CodeInvalidProtocolMessage, 6)

	c = newCluster(t, 3)
	c.err[6] = transport.ErrRequestDropped
	scanFails(t, c, protocol.CodePartitionUnavailable, 6)

	// Kodovi iz omotača primarne prolaze neizmenjeni; prvi po particiji je
	// kod celog skeniranja; i lokalna (5) i udaljena (9) particija.
	c = newCluster(t, 3)
	c.reply[5] = protocol.CodePartitionNotApplied
	c.reply[9] = protocol.CodePartitionNotReady
	se := scanFails(t, c, protocol.CodePartitionNotApplied, 5, 9)
	if !strings.Contains(se.Reason, "storage-1") || c.counters.snapshot()[2] != 16 {
		t.Fatalf("reason %q received %d", se.Reason, c.counters.snapshot()[2])
	}

	// Kod uspeha koji nije OK (npr. COMMITTED) je nevažeći za scan.
	c = newCluster(t, 3)
	c.reply[9] = protocol.CodeCommitted
	scanFails(t, c, protocol.CodeInternalError, 9)
}

func TestScanRejectsInvalidSubresults(t *testing.T) {
	cases := map[string]struct {
		tamper func(r *protocol.Response)
		code   string
	}{
		"no content":       {func(r *protocol.Response) { r.ScanResult = nil }, protocol.CodeInvalidProtocolMessage},
		"incomplete":       {func(r *protocol.Response) { r.Complete = false }, protocol.CodeInvalidProtocolMessage},
		"count":            {func(r *protocol.Response) { r.Count++ }, protocol.CodeInvalidProtocolMessage},
		"nil value":        {func(r *protocol.Response) { r.Items[0].Value = nil; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"bad digest":       {func(r *protocol.Response) { r.ResultDigest = strings.Repeat("a", 64) }, protocol.CodeInvalidProtocolMessage},
		"stale digest":     {func(r *protocol.Response) { r.Items[0].Value = protocol.Value("A") }, protocol.CodeInvalidProtocolMessage},
		"wrong partition":  {func(r *protocol.Response) { r.PartitionID = (r.PartitionID + 1) % 16; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"wrong epoch":      {func(r *protocol.Response) { r.Epoch = 2; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"wrong revision":   {func(r *protocol.Response) { r.MetadataRevision = 2; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"wrong bounds":     {func(r *protocol.Response) { r.End = "m"; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"wrong limit":      {func(r *protocol.Response) { r.Limit = 49; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"unsorted":         {func(r *protocol.Response) { r.Items[0], r.Items[1] = r.Items[1], r.Items[0]; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"local duplicate":  {func(r *protocol.Response) { r.Items[1] = r.Items[0]; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"out of range":     {func(r *protocol.Response) { r.Items[0].Key = "a"; resign(r) }, protocol.CodeInvalidProtocolMessage},
		"foreign key hash": {nil, protocol.CodePartitionDataMismatch},
	}
	for name, tc := range cases {
		for _, p := range []uint32{3, 5} { // 3 je udaljena, 5 lokalna primarna
			c := newCluster(t, 3)
			tamper := tc.tamper
			if name == "foreign key hash" {
				var foreign string
				for i := 0; ; i++ {
					foreign = fmt.Sprintf("kz%04d", i)
					if specPartitionOf([]byte(foreign)) != p {
						break
					}
				}
				tamper = func(r *protocol.Response) {
					r.Items = []protocol.ScanItem{{Key: foreign, Value: protocol.Value{}}}
					r.Count = 1
					resign(r)
				}
			}
			c.tamper[p] = tamper
			t.Run(fmt.Sprintf("%s/p%d", name, p), func(t *testing.T) { scanFails(t, c, tc.code, p) })
		}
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
	items, err := merge(results, 2)
	if err != nil || len(items) != 2 || string(items[0].Key) != "a" || string(items[1].Key) != "b" {
		t.Fatalf("items %v err %v", items, err)
	}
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
	c.tamper[11] = func(r *protocol.Response) {
		r.Items = append(r.Items, protocol.ScanItem{Key: stolen, Value: protocol.Value("A")})
		sort.Slice(r.Items, func(i, j int) bool { return r.Items[i].Key < r.Items[j].Key })
		r.Count = len(r.Items)
		resign(r)
	}
	se := scanFails(t, c, protocol.CodePartitionDataMismatch, 11)
	if !strings.Contains(se.Reason, stolen) {
		t.Fatalf("reason %q", se.Reason)
	}
}

// Neslaganje nadležnosti dozvoljava jedno osvežavanje mape i jedno
// ponavljanje unutar istog roka; drugo neslaganje je kraj (CP2 §15.1 korak
// 7, §25.3).
func TestScanRefreshesMapOnce(t *testing.T) {
	c := newCluster(t, 2)
	fresh := newView(2, 1).primary(4, "storage-3")
	c.views.refreshed = fresh
	c.replyOnce[4] = protocol.CodeNotPrimary
	c.replyOnce[12] = protocol.CodeStaleEpoch
	res, err := c.scan(context.Background(), "k", "l", 50)
	if err != nil {
		t.Fatal(err)
	}
	if !sameItems(res.Items, c.model("k", "l", 50)) {
		t.Fatal("items differ from the model")
	}
	if n := c.views.refreshes.Load(); n != 1 {
		t.Fatalf("refreshes %d, want exactly 1 for two partitions", n)
	}
	if len(c.sent[4]) != 2 || c.sent[4][1].TargetNodeID != "storage-3" || c.sent[4][1].MetadataRevision != 2 || c.sent[4][0].MetadataRevision != 1 {
		t.Fatalf("retry of 4: %+v", c.sent[4])
	}
	if got := c.counters.snapshot(); got != [5]int64{1, 18, 18, 1, 0} {
		t.Fatalf("counters %v", got)
	}

	// Primarna se preseli na ovaj čvor: ponovljeni pokušaj ide lokalnim putem.
	c = newCluster(t, 2)
	c.views.refreshed = newView(2, 1).primary(4, localNode)
	c.replyOnce[4] = protocol.CodeMetadataRevisionMismatch
	if _, err := c.scan(context.Background(), "k", "l", 50); err != nil || len(c.sent[4]) != 2 || c.sent[4][1].RouteHop != 0 || c.local != 5 {
		t.Fatalf("retry to local primary: err %v sent %+v local %d", err, c.sent[4], c.local)
	}

	// Drugo neslaganje posle osvežavanja: neuspeh sa tim kodom, bez trećeg
	// pokušaja.
	c = newCluster(t, 2)
	c.views.refreshed = newView(2, 1)
	c.reply[4] = protocol.CodeNotPrimary
	scanFails(t, c, protocol.CodeNotPrimary, 4)
	if len(c.sent[4]) != 2 || c.views.refreshes.Load() != 1 {
		t.Fatalf("attempts %d refreshes %d", len(c.sent[4]), c.views.refreshes.Load())
	}

	// Osvežavanje ne uspe: METADATA_UNAVAILABLE za tu particiju.
	c = newCluster(t, 2)
	c.views.refErr = errors.New("meta down")
	c.replyOnce[4] = protocol.CodeMetadataRevisionMismatch
	scanFails(t, c, protocol.CodeMetadataUnavailable, 4)

	// Kod koji nije nadležnost se ne ponavlja.
	c = newCluster(t, 2)
	c.replyOnce[4] = protocol.CodePartitionNotApplied
	scanFails(t, c, protocol.CodePartitionNotApplied, 4)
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
		if id, ok := failpoint.RequestID(ctx); !ok || id != "req-1" {
			t.Errorf("hook ctx without the request id")
		}
		hits.Add(1)
		return &failpoint.InjectedError{Failpoint: name, Token: "t", ErrorCode: protocol.CodeInternalError}
	}
	defer func() { hitFailpoint = orig }()

	c := newCluster(t, 2)
	scanFails(t, c, protocol.CodeInternalError)
	if hits.Load() != 1 {
		t.Fatalf("hook hit %d times", hits.Load())
	}
	hits.Store(0)
	c = newCluster(t, 2)
	c.err[2] = errors.New("down")
	scanFails(t, c, protocol.CodePartitionUnavailable, 2)
	if hits.Load() != 0 {
		t.Fatal("hook reached without 16 valid results")
	}
}

func TestScanContextDeadline(t *testing.T) {
	c := newCluster(t, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.scan(ctx, "k", "l", 50)
	var se *ScanError
	if !errors.As(err, &se) || se.Code != protocol.CodeDeadlineExceeded || len(se.Partitions) != 16 {
		t.Fatalf("err = %v", err)
	}
	if got := c.counters.snapshot(); got[1] != 0 {
		t.Fatalf("sent %d although the deadline had passed", got[1])
	}
}
