package dscan

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"dlsm/internal/engine"
	"dlsm/internal/protocol"
	"dlsm/internal/router"
)

func authority13() protocol.Authority {
	return protocol.Authority{MetadataRevision: 1, Epoch: 1, PrimaryNodeID: "storage-4", ReplicaIDs: []string{"storage-4", "storage-5", "storage-1"}}
}

func getRequest(key string) protocol.Request {
	return protocol.Request{ProtocolVersion: protocol.Version, MessageID: "m1", RequestID: "r1", SourceNodeID: "storage-2",
		TargetNodeID: "storage-4", PartitionID: 13, Epoch: 1, MetadataRevision: 1, MessageType: protocol.RoutedGet, RouteHop: 1, Key: key}
}

func scanRequest() protocol.Request {
	return protocol.Request{ProtocolVersion: protocol.Version, MessageID: "m2", RequestID: "r2", SourceNodeID: "storage-2",
		TargetNodeID: "storage-4", PartitionID: 13, Epoch: 1, MetadataRevision: 1, MessageType: protocol.PartitionScan, RouteHop: 1,
		Start: "a", End: "z", Limit: 100}
}

// peerFill dopunjava omotač kao `httpapi.Peer.reply` (oblast B) posle
// Handle: status, čvor, ID-jevi i identitet iz zahteva; greška dobija
// ERROR omotač bez sadržaja, osim indeksa uz NOT_FOUND.
func peerFill(req protocol.Request, res protocol.Response) (protocol.Response, int) {
	status := protocol.HTTPStatus(res.Code)
	if status != 200 {
		errRes := protocol.Response{Status: "ERROR", Code: res.Code, Message: http.StatusText(status), Retryable: status == 409 || status == 503 || status == 504}
		if res.Code == protocol.CodeNotFound {
			errRes.CommitIndex, errRes.AppliedIndex, errRes.ObservedMutationSequence = res.CommitIndex, res.AppliedIndex, res.ObservedMutationSequence
		}
		res = errRes
	} else {
		res.Status = res.Code
	}
	res.ProtocolVersion, res.NodeID, res.MessageID, res.RequestID = protocol.Version, req.TargetNodeID, req.MessageID, req.RequestID
	res.PartitionID, res.Epoch, res.MetadataRevision = req.PartitionID, req.Epoch, req.MetadataRevision
	return res, status
}

func TestHandleGet(t *testing.T) {
	g := &fakeGetter{obs: map[string]engine.Observation{
		"alpha": {Value: []byte("A"), Found: true, MutationSequence: 4, ObservedThrough: 9},
		"gamma": {Value: nil, Found: true, MutationSequence: 7, ObservedThrough: 9}, // mehanizam vraća nil za praznu vrednost
	}}
	bar := &fakeBarrier{captured: Captured{CommitIndex: 3, AppliedIndex: 3}}
	rep := Replica{PartitionID: 13, Getter: g, Barrier: bar, PartitionOf: specPartitionOf}

	req := getRequest("alpha")
	res := rep.Handle(context.Background(), req)
	if res.Code != protocol.CodeOK || string(res.Value) != "A" || res.Key != "alpha" || res.CommitIndex != 3 || res.AppliedIndex != 3 ||
		res.ObservedMutationSequence != 9 || res.PartitionID != 13 || res.Epoch != 1 || res.MetadataRevision != 1 || res.ScanResult != nil {
		t.Fatalf("response %+v", res)
	}
	// Odgovor prolazi obe provere oblasti B: ruter i omotač.
	filled, status := peerFill(req, res)
	if !router.ValidPrimaryResult(req, filled, authority13()) {
		t.Fatal("router rejects the GET result")
	}
	if err := filled.Validate(req, status); err != nil {
		t.Fatalf("envelope: %v", err)
	}

	// Prazna vrednost: OK sa non-nil praznom vrednošću, na žici "".
	res = rep.Handle(context.Background(), getRequest("gamma"))
	if res.Code != protocol.CodeOK || res.Value == nil || len(res.Value) != 0 {
		t.Fatalf("empty value: %+v", res)
	}
	raw, _ := json.Marshal(res)
	if !strings.Contains(string(raw), `"value":""`) {
		t.Fatalf("empty value JSON: %s", raw)
	}

	// Odsutan ključ particije 13: NOT_FOUND bez vrednosti, sa parom i rednim
	// brojem opažanja; ERROR omotač prolazi Validate za 404.
	var absent string
	for i := 0; ; i++ {
		absent = "absent" + strings.Repeat("x", i)
		if specPartitionOf([]byte(absent)) == 13 {
			break
		}
	}
	req = getRequest(absent)
	res = rep.Handle(context.Background(), req)
	if res.Code != protocol.CodeNotFound || res.Value != nil || res.CommitIndex != 3 || res.ObservedMutationSequence != 9 {
		t.Fatalf("absent: %+v", res)
	}
	filled, status = peerFill(req, res)
	if status != 404 || !router.ValidPrimaryResult(req, filled, authority13()) || filled.Validate(req, status) != nil {
		t.Fatalf("absent envelope: status %d %+v", status, filled)
	}
}

func TestHandleScan(t *testing.T) {
	src := &fakeSource{kv: map[string][]byte{"alpha": []byte("A"), "gamma": {0x00, 0xff}}}
	bar := &fakeBarrier{captured: Captured{CommitIndex: 7, AppliedIndex: 7}}
	rep := replica13(src, bar)
	counts := &fakeCounters{}
	rep.Received = counts
	rep.Getter = &fakeGetter{obs: map[string]engine.Observation{"alpha": {Value: []byte("A"), Found: true, ObservedThrough: 1}}}
	req := scanRequest()
	res := rep.Handle(context.Background(), req)
	// Primarna broji primljen logički zahtev (CP2 §27.2); GET se ne broji.
	rep.Handle(context.Background(), getRequest("alpha"))
	if counts.received.Load() != 1 || counts.sent.Load() != 0 {
		t.Fatalf("received %d sent %d", counts.received.Load(), counts.sent.Load())
	}
	if res.Code != protocol.CodeOK || res.ScanResult == nil || res.Count != 2 || res.CapturedCommitIndex != 7 || res.Value != nil ||
		res.PartitionID != 13 || res.Epoch != 1 || res.MetadataRevision != 1 {
		t.Fatalf("response %+v", res)
	}
	filled, status := peerFill(req, res)
	if err := filled.Validate(req, status); err != nil {
		t.Fatalf("envelope: %v", err)
	}
	// Isti sadržaj prolazi kapiju koordinatora.
	if out, err := Decode(filled); err != nil || len(out.Items) != 2 || string(out.Items[1].Key) != "gamma" {
		t.Fatalf("decode: %v %+v", err, out)
	}
	if !bar.released {
		t.Fatal("barrier not released")
	}
}

func TestHandleCodes(t *testing.T) {
	type tc struct {
		name string
		rep  func() Replica
		req  protocol.Request
		code string
	}
	ok := func() Replica {
		src := &fakeSource{kv: map[string][]byte{"alpha": []byte("A")}}
		g := &fakeGetter{obs: map[string]engine.Observation{"alpha": {Value: []byte("A"), Found: true, ObservedThrough: 1}}}
		return Replica{PartitionID: 13, Source: src, Getter: g, Barrier: &fakeBarrier{captured: Captured{CommitIndex: 1, AppliedIndex: 1}}, PartitionOf: specPartitionOf}
	}
	with := func(f func(r *Replica)) func() Replica {
		return func() Replica { r := ok(); f(&r); return r }
	}
	otherPartition := getRequest("alpha")
	otherPartition.PartitionID = 7
	badBounds := scanRequest()
	badBounds.Start, badBounds.End = "z", "a"
	mutation := getRequest("alpha")
	mutation.MessageType = protocol.RoutedMutation
	cases := []tc{
		{"request for another partition", ok, otherPartition, protocol.CodeInvalidPartition},
		{"key of another partition", ok, getRequest("beta"), protocol.CodeInvalidPartition},
		{"invalid key", ok, getRequest("a b"), protocol.CodeInvalidRequest},
		{"invalid bounds", ok, badBounds, protocol.CodeInvalidRequest},
		{"unknown message type", ok, mutation, protocol.CodeInvalidProtocolMessage},
		{"barrier timeout", with(func(r *Replica) { r.Barrier = &fakeBarrier{err: context.DeadlineExceeded} }), getRequest("alpha"), protocol.CodePartitionNotApplied},
		{"barrier timeout on scan", with(func(r *Replica) { r.Barrier = &fakeBarrier{err: context.DeadlineExceeded} }), scanRequest(), protocol.CodePartitionNotApplied},
		{"engine deadline", with(func(r *Replica) { r.Getter = &fakeGetter{err: context.DeadlineExceeded} }), getRequest("alpha"), protocol.CodeDeadlineExceeded},
		{"engine not ready", with(func(r *Replica) { r.Getter = &fakeGetter{err: &engine.NotReadyError{Lifecycle: "RECOVERING"}} }), getRequest("alpha"), protocol.CodePartitionNotReady},
		{"engine storage io", with(func(r *Replica) {
			r.Getter = &fakeGetter{err: &engine.StorageIOError{Op: "sstable.get", Err: errors.New("crc")}}
		}), getRequest("alpha"), protocol.CodeStorageIO},
		{"scan source error", with(func(r *Replica) { r.Source = &fakeSource{err: errors.New("short read")} }), scanRequest(), protocol.CodeStorageIO},
		{"unequal barrier pair", with(func(r *Replica) { r.Barrier = &fakeBarrier{captured: Captured{CommitIndex: 2, AppliedIndex: 1}} }), getRequest("alpha"), protocol.CodeInternalError},
		{"foreign key on disk", with(func(r *Replica) {
			r.Source = &fakeSource{kv: map[string][]byte{"alpha": []byte("A"), "beta": []byte("B")}}
		}), scanRequest(), protocol.CodePartitionDataMismatch},
	}
	for _, c := range cases {
		res := c.rep().Handle(context.Background(), c.req)
		if res.Code != c.code {
			t.Errorf("%s: code %s, want %s", c.name, res.Code, c.code)
		}
		if res.Value != nil || res.ScanResult != nil || res.PartitionID != c.req.PartitionID || res.Epoch != c.req.Epoch || res.MetadataRevision != c.req.MetadataRevision {
			t.Errorf("%s: error response carries content or a foreign identity: %+v", c.name, res)
		}
		if filled, status := peerFill(c.req, res); status < 400 || filled.Validate(c.req, status) != nil {
			t.Errorf("%s: envelope status %d invalid", c.name, status)
		}
	}
}
