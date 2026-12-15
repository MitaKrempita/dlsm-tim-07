package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/httpapi"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

func storagePeer() *httpapi.Peer {
	return &httpapi.Peer{
		NodeID: "storage-4", Counters: &stats.ClusterCounters{},
		PartitionOf: func(key string) uint32 {
			if key == "wrong" {
				return 0
			}
			return 13
		},
		Authority: func(ctx context.Context, p uint32) (protocol.Authority, string) {
			return protocol.Authority{Epoch: 1, MetadataRevision: 1, PrimaryNodeID: "storage-4", ReplicaIDs: []string{"storage-4", "storage-5", "storage-1"}}, ""
		},
	}
}

func peerRequest(typ protocol.MessageType) protocol.Request {
	req := protocol.Request{ProtocolVersion: 1, MessageType: typ, MessageID: "m1", RequestID: "r1", SourceNodeID: "storage-2",
		TargetNodeID: "storage-4", PartitionID: 13, Epoch: 1, MetadataRevision: 1, RemainingTimeoutMs: 500, RouteHop: 1}
	switch typ {
	case protocol.RoutedMutation:
		req.Key, req.Kind, req.Value = "alpha", "PUT", []byte("A")
	case protocol.RoutedGet:
		req.Key = ".."
	case protocol.PartitionScan:
		req.Start, req.End, req.Limit = "a", "z", 2
	case protocol.ReplicationPrepare, protocol.ReplicationCommit, protocol.ReplicationProgress:
		req.RouteHop, req.SourceNodeID, req.TargetNodeID = 0, "storage-4", "storage-5"
		if typ != protocol.ReplicationProgress {
			req.OperationID = &protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 1}
			digest, _ := protocol.MutationDigest(*req.OperationID, record.KindPut, []byte("alpha"), []byte("A"))
			req.OperationDigest = digest.String()
		}
		if typ == protocol.ReplicationPrepare {
			req.Key, req.Kind, req.Value = "alpha", "PUT", []byte("A")
		}
	}
	return req
}

func invokePeer(t *testing.T, peer *httpapi.Peer, req protocol.Request, transform func(string) string, want string) protocol.Response {
	t.Helper()
	method, path := req.Endpoint()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	if transform != nil {
		raw = []byte(transform(string(raw)))
	}
	rr := httptest.NewRecorder()
	peer.ServeHTTP(rr, httptest.NewRequest(method, path, bytes.NewReader(raw)))
	var res protocol.Response
	if err := json.Unmarshal(rr.Body.Bytes(), &res); err != nil {
		t.Fatalf("%v: %s", err, rr.Body)
	}
	if res.Code != want || rr.Code != protocol.HTTPStatus(want) || res.NodeID != peer.NodeID || res.RequestID != req.RequestID ||
		res.MessageID != req.MessageID || rr.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("wanted %s, got %d %s", want, rr.Code, rr.Body)
	}
	return res
}

func TestPeerRejectsBeforeEnteringHandler(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    protocol.MessageType
		change func(*protocol.Request)
		code   string
	}{
		{"version", protocol.RoutedMutation, func(r *protocol.Request) { r.ProtocolVersion = 2 }, protocol.CodeInvalidProtocolMessage},
		{"target", protocol.RoutedMutation, func(r *protocol.Request) { r.TargetNodeID = "storage-3" }, protocol.CodeInvalidProtocolMessage},
		{"wrong partition", protocol.RoutedMutation, func(r *protocol.Request) { r.Key = "wrong" }, protocol.CodeInvalidPartition},
		{"stale", protocol.RoutedGet, func(r *protocol.Request) { r.Epoch = 0 }, protocol.CodeStaleEpoch},
		{"future", protocol.RoutedGet, func(r *protocol.Request) { r.Epoch = 2 }, protocol.CodeFutureEpoch},
		{"revision", protocol.RoutedGet, func(r *protocol.Request) { r.MetadataRevision = 2 }, protocol.CodeMetadataRevisionMismatch},
		{"loop", protocol.RoutedGet, func(r *protocol.Request) { r.RouteHop = 2 }, protocol.CodeRoutingLoop},
		{"not forwarded", protocol.RoutedGet, func(r *protocol.Request) { r.RouteHop = 0 }, protocol.CodeInvalidProtocolMessage},
		{"range", protocol.PartitionScan, func(r *protocol.Request) { r.End = r.Start }, protocol.CodeInvalidRequest},
		{"bad source", protocol.ReplicationPrepare, func(r *protocol.Request) { r.SourceNodeID = "storage-1" }, protocol.CodeNotPrimary},
		{"bad digest", protocol.ReplicationPrepare, func(r *protocol.Request) { r.OperationDigest = "invalid" }, protocol.CodeInvalidDigest},
		{"no id", protocol.ReplicationPrepare, func(r *protocol.Request) { r.OperationID = nil }, protocol.CodeInvalidOperationID},
		{"wrong id", protocol.ReplicationCommit, func(r *protocol.Request) { r.OperationID.Epoch = 2 }, protocol.CodeInvalidOperationID},
		{"invalid digest", protocol.ReplicationCommit, func(r *protocol.Request) { r.OperationDigest = "X" }, protocol.CodeInvalidDigest},
		{"outside membership", protocol.ReplicationCommit, func(r *protocol.Request) { r.TargetNodeID = "storage-2" }, protocol.CodeNotReplica},
		{"PUT missing value", protocol.RoutedMutation, func(r *protocol.Request) { r.Value = nil }, protocol.CodeInvalidProtocolMessage},
		{"DELETE with empty", protocol.RoutedMutation, func(r *protocol.Request) { r.Kind = "DELETE"; r.Value = []byte{} }, protocol.CodeInvalidProtocolMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := peerRequest(tc.typ)
			peer := storagePeer()
			peer.Handle = func(context.Context, protocol.Request) protocol.Response {
				t.Fatal("entered handler")
				return protocol.Response{}
			}
			tc.change(&req)
			if tc.typ == protocol.ReplicationPrepare || tc.typ == protocol.ReplicationCommit {
				peer.NodeID = req.TargetNodeID
			}
			res := invokePeer(t, peer, req, nil, tc.code)
			if res.PartitionID != req.PartitionID || res.Epoch != req.Epoch || res.MetadataRevision != req.MetadataRevision {
				t.Fatal(res)
			}
		})
	}
	peer := storagePeer()
	peer.NodeID = "storage-5"
	req := peerRequest(protocol.RoutedGet)
	req.TargetNodeID = peer.NodeID
	invokePeer(t, peer, req, nil, protocol.CodeNotPrimary)
}

func TestPeerMalformedWire(t *testing.T) {
	req := peerRequest(protocol.RoutedMutation)
	for _, change := range []func(string) string{
		func(s string) string { return s + " {}" },
		func(s string) string { return strings.Replace(s, `"partitionId":13,`, "", 1) },
		func(s string) string { return strings.Replace(s, `"epoch":1`, `"epoch":null`, 1) },
		func(s string) string { return strings.Replace(s, `"epoch":1`, `"epoch":0,"epoch":1`, 1) },
		func(s string) string {
			return strings.Replace(s, `"messageType":"ROUTED_MUTATION"`, `"messageType":"PARTITION_SCAN"`, 1)
		},
		func(s string) string { return strings.Replace(s, `"value":"QQ=="`, `"value":"QR=="`, 1) },
	} {
		peer := storagePeer()
		method, path := req.Endpoint()
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		peer.ServeHTTP(rr, httptest.NewRequest(method, path, strings.NewReader(change(string(raw)))))
		if rr.Code != 400 || !strings.Contains(rr.Body.String(), protocol.CodeInvalidProtocolMessage) {
			t.Fatal(rr.Code, rr.Body)
		}
	}
}

func TestPeerStorageEndpoints(t *testing.T) {
	for _, typ := range []protocol.MessageType{protocol.RoutedGet, protocol.RoutedMutation, protocol.PartitionScan, protocol.ReplicationPrepare, protocol.ReplicationCommit, protocol.ReplicationProgress} {
		t.Run(string(typ), func(t *testing.T) {
			req := peerRequest(typ)
			peer := storagePeer()
			peer.NodeID = req.TargetNodeID
			peer.Handle = func(ctx context.Context, msg protocol.Request) protocol.Response {
				id, _ := failpoint.RequestID(ctx)
				part, _ := failpoint.PartitionID(ctx)
				deadline, ok := ctx.Deadline()
				if id != req.RequestID || part != 13 || !ok || time.Until(deadline) > 500*time.Millisecond || msg.MessageType != typ {
					t.Errorf("bad context or route: %s %d %v %+v", id, part, deadline, msg)
				}
				return protocol.Response{Code: protocol.CodePartitionNotReady, Value: []byte("sensitive"), Message: "sensitive", ScanResult: &protocol.ScanResult{}}
			}
			res := invokePeer(t, peer, req, nil, protocol.CodePartitionNotReady)
			if res.Value != nil || res.ScanResult != nil || res.Message == "sensitive" {
				t.Fatal(res)
			}
			snapshot := peer.Counters.Snapshot()
			if (snapshot.ReplicationPrepareReceived == 1) != (typ == protocol.ReplicationPrepare) ||
				(snapshot.ReplicationCommitReceived == 1) != (typ == protocol.ReplicationCommit) {
				t.Fatal(snapshot)
			}
		})
	}
}

func TestPeerReadOverTransport(t *testing.T) {
	peer := storagePeer()
	peer.Handle = func(ctx context.Context, req protocol.Request) protocol.Response {
		return protocol.Response{Code: protocol.CodeOK, PartitionID: req.PartitionID, Epoch: req.Epoch, MetadataRevision: req.MetadataRevision,
			Value: []byte{}, Key: req.Key, CommitIndex: 2, AppliedIndex: 2, ObservedMutationSequence: 4}
	}
	server := httptest.NewServer(peer)
	defer server.Close()
	client := transport.New(map[string]string{peer.NodeID: server.URL}, nil)
	for _, key := range []string{".", ".."} {
		req := peerRequest(protocol.RoutedGet)
		req.Key = key
		res, err := client.Do(t.Context(), req)
		if err != nil || res.Key != key || res.Value == nil || res.ObservedMutationSequence != 4 {
			t.Fatal(res, err)
		}
	}
}

func TestPeerRejectsMismatchedHandlerAuthority(t *testing.T) {
	for _, typ := range []protocol.MessageType{protocol.RoutedGet, protocol.RoutedMutation, protocol.PartitionScan} {
		req := peerRequest(typ)
		peer := storagePeer()
		peer.Handle = func(ctx context.Context, msg protocol.Request) protocol.Response {
			return protocol.Response{Code: protocol.CodeOK, PartitionID: msg.PartitionID, Epoch: msg.Epoch + 1, MetadataRevision: msg.MetadataRevision, Value: []byte("private")}
		}
		res := invokePeer(t, peer, req, nil, protocol.CodeInternalError)
		if res.Value != nil {
			t.Fatal(res)
		}
	}
}

func TestPeerRejectsAmbiguousPayloads(t *testing.T) {
	for _, tc := range []struct {
		typ   protocol.MessageType
		field string
	}{
		{protocol.RoutedMutation, `"Value":"Qw=="`},
		{protocol.RoutedMutation, `"EPOCH":1`},
		{protocol.RoutedGet, `"kind":"PUT"`},
		{protocol.ReplicationCommit, `"value":"YQ=="`},
		{protocol.ReplicationProgress, `"operationDigest":"bad"`},
		{protocol.PartitionScan, `"key":"alpha"`},
	} {
		peer := storagePeer()
		req := peerRequest(tc.typ)
		peer.NodeID = req.TargetNodeID
		peer.Handle = func(context.Context, protocol.Request) protocol.Response {
			t.Fatal("unexpected dispatch")
			return protocol.Response{}
		}
		invokePeer(t, peer, req, func(body string) string { return strings.TrimSuffix(body, "}") + "," + tc.field + "}" }, protocol.CodeInvalidProtocolMessage)
	}
	peer := storagePeer()
	peer.NodeID = "storage-5"
	req := peerRequest(protocol.ReplicationCommit)
	for _, invalid := range []string{`"s1"`, `-1`, `0`, `null`} {
		invokePeer(t, peer, req, func(body string) string {
			return strings.Replace(body, `"partitionSequence":1`, `"partitionSequence":`+invalid, 1)
		}, protocol.CodeInvalidOperationID)
	}
}

func TestPeerRejectsUnprovenSuccess(t *testing.T) {
	peer := storagePeer()
	for _, typ := range []protocol.MessageType{protocol.RoutedGet, protocol.RoutedMutation, protocol.PartitionScan} {
		req := peerRequest(typ)
		peer.Handle = func(context.Context, protocol.Request) protocol.Response {
			res := protocol.Response{Code: protocol.CodeOK, PartitionID: 13, Epoch: 1, MetadataRevision: 1, CommitIndex: 2, AppliedIndex: 1}
			switch typ {
			case protocol.RoutedGet:
				res.Value = []byte("private")
			case protocol.RoutedMutation:
				res.AppliedIndex = 2
				res.Code = protocol.CodeCommitted
				res.OperationID = &protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 2}
				digest, _ := protocol.MutationDigest(*res.OperationID, record.KindPut, []byte(req.Key), req.Value)
				res.OperationDigest = digest.String()
				res.QuorumReplicaIDs = []string{"storage-4", "storage-4"}
			case protocol.PartitionScan:
				res.ScanResult = &protocol.ScanResult{Items: []protocol.ScanItem{{Key: "private", Value: []byte("A")}}}
			}
			return res
		}
		if res := invokePeer(t, peer, req, nil, protocol.CodeInternalError); res.Value != nil || res.ScanResult != nil {
			t.Fatal("leaked data", res)
		}
	}
}

func TestPeerRejectsContradictoryAuthority(t *testing.T) {
	peer := storagePeer()
	peer.Handle = func(context.Context, protocol.Request) protocol.Response {
		return protocol.Response{Code: protocol.CodeNotPrimary, OperationDigest: "assigned"}
	}
	invokePeer(t, peer, peerRequest(protocol.RoutedMutation), nil, protocol.CodeInternalError)
	peer.NodeID = "storage-5"
	peer.Authority = func(context.Context, uint32) (protocol.Authority, string) {
		return protocol.Authority{}, protocol.CodeOK
	}
	invokePeer(t, peer, peerRequest(protocol.ReplicationProgress), nil, protocol.CodeMetadataUnavailable)
}
