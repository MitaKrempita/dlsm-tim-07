package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/router"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

func clusterCall(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("X-Request-Id", "client-7")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

// Exercise the public dispatcher, router, actual HTTP transport and peer.
// Only the metadata and the primary's storage operation are test doubles.
func TestClusterPublicToPeer(t *testing.T) {
	partition := func(string) uint32 { return 13 }
	lookup := func(context.Context, uint32) (protocol.Authority, string) {
		return protocol.Authority{Epoch: 1, MetadataRevision: 1, PrimaryNodeID: "storage-4", ReplicaIDs: []string{"storage-4", "storage-5", "storage-1"}}, ""
	}
	var calls atomic.Int32
	primary := func(ctx context.Context, msg protocol.Request) protocol.Response {
		calls.Add(1)
		if msg.RequestID != "client-7" || msg.TargetNodeID != "storage-4" || msg.Key != "alpha" || msg.PartitionID != 13 {
			t.Errorf("routing: %+v", msg)
		}
		if msg.SourceNodeID == "storage-1" && (msg.RouteHop != 1 || msg.MessageID == "" || msg.RemainingTimeoutMs <= 0 || msg.RemainingTimeoutMs > 5000) {
			t.Errorf("forward: %+v", msg)
		}
		if msg.SourceNodeID == "storage-4" && msg.RouteHop != 0 {
			t.Errorf("local: %+v", msg)
		}
		res := protocol.Response{PartitionID: 13, Epoch: 1, MetadataRevision: 1, CommitIndex: 7, AppliedIndex: 7}
		if msg.MessageType == protocol.RoutedGet {
			res.Code = "OK"
			res.Value = protocol.Value{}
			return res
		}
		op := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 7}
		kind := record.KindPut
		if msg.Kind == "DELETE" {
			kind = record.KindDelete
		}
		digest, err := protocol.MutationDigest(op, kind, []byte(msg.Key), msg.Value)
		if err != nil {
			t.Error(err)
		}
		res.Code = "COMMITTED"
		res.OperationID = &op
		res.OperationDigest = digest.String()
		res.QuorumReplicaIDs = []string{"storage-4", "storage-5"}
		return res
	}
	peer := httptest.NewServer(&Peer{NodeID: "storage-4", Authority: lookup, PartitionOf: partition, Handle: primary})
	defer peer.Close()
	var rules transport.Rules
	client := transport.New(map[string]string{"storage-4": peer.URL}, &rules)
	for _, node := range []string{"storage-1", "storage-4"} {
		lifecycle := LifecycleReady
		if node == "storage-4" {
			lifecycle = "DEGRADED"
		}
		r := &router.Router{NodeID: node, PartitionOf: partition, Current: lookup, Refresh: lookup, Primary: primary, Forward: client.Do, Counters: &stats.ClusterCounters{}}
		h := NewPublic(PublicConfig{Cluster: &ClusterPublic{Lifecycle: func() string { return lifecycle }, Router: r}})
		for _, tc := range []struct{ method, body string }{{"PUT", `{"value":""}`}, {"GET", ""}, {"DELETE", ""}} {
			w := clusterCall(h, tc.method, "/v1/kv/alpha", tc.body)
			var out map[string]json.RawMessage
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || string(out["partitionId"]) != "13" || string(out["epoch"]) != "1" ||
				string(out["requestId"]) != `"client-7"` || string(out["status"]) != `"OK"` || strings.Contains(w.Body.String(), "storage-") {
				t.Fatalf("%s %s: %d %s", node, tc.method, w.Code, w.Body.String())
			}
			if tc.method == "GET" && string(out["value"]) != `""` {
				t.Fatal("empty GET missing value")
			}
		}
		snap := r.Counters.Snapshot()
		if node == "storage-1" && snap.RoutesForwarded != 3 || node == "storage-4" && snap.RoutesLocal != 3 {
			t.Fatalf("counters %+v", snap)
		}
		if w := clusterCall(h, "PUT", "/v1/kv/alpha", `{"value":null}`); w.Code != 400 {
			t.Fatalf("bad PUT: %d", w.Code)
		}
		if node == "storage-1" {
			if _, err := rules.Put("drop", []byte(`{"action":"DROP_RESPONSE","messageType":"ROUTED_MUTATION"}`)); err != nil {
				t.Fatal(err)
			}
			w := clusterCall(h, "DELETE", "/v1/kv/alpha", "")
			if w.Code != 503 || !strings.Contains(w.Body.String(), "PARTITION_UNAVAILABLE") || rules.Get("drop").TriggerCount != 1 || calls.Load() != 4 {
				t.Fatalf("lost response: %d %s calls=%d", w.Code, w.Body.String(), calls.Load())
			}
		}
	}
	if calls.Load() != 7 {
		t.Fatalf("primary executed %d times", calls.Load())
	}
}

func TestClusterScanAllOrNothing(t *testing.T) {
	result := ScanResult{Items: []ScanEntry{{Key: "alpha", Value: []byte{}}}}
	for i := range result.Epochs {
		if i != 0 && i != 12 {
			result.Epochs[i] = 1
		}
	}
	c := &ClusterPublic{Lifecycle: func() string { return LifecycleReady }, Scan: func(context.Context, string, string, int) (ScanResult, string) { return result, "" }}
	h := NewPublic(PublicConfig{Cluster: c})
	run := func() *httptest.ResponseRecorder { return clusterCall(h, "GET", "/v1/scan?start=a&end=z&limit=2", "") }
	if w := run(); w.Code != 503 || strings.Contains(w.Body.String(), "items") || !strings.Contains(w.Body.String(), `"failedPartitionIds":[0,12]`) {
		t.Fatalf("partial scan: %s", w.Body.String())
	}
	for i := range result.Epochs {
		result.Epochs[i] = 1
	}
	w := run()
	var out scanResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || len(out.ObservedPartitions) != 16 || out.Count != 1 || out.Items[0].Key != "alpha" {
		t.Fatalf("scan: %s", w.Body.String())
	}
	result.Items = append(result.Items, result.Items[0])
	if w := run(); w.Code != 500 || strings.Contains(w.Body.String(), "items") {
		t.Fatalf("duplicate: %s", w.Body.String())
	}
}

// A stale view can produce only one new attempt. Use the real peer and
// transport so that message IDs and propagated deadlines are observed on
// the receiving side, including a missing key on partition zero.
func TestClusterRefreshOverHTTP(t *testing.T) {
	for _, finalCode := range []string{protocol.CodeNotFound, protocol.CodeNotPrimary} {
		t.Run(finalCode, func(t *testing.T) {
			partition := func(string) uint32 { return 0 }
			lookup := func(context.Context, uint32) (protocol.Authority, string) {
				return protocol.Authority{Epoch: 1, MetadataRevision: 1, PrimaryNodeID: "storage-1",
					ReplicaIDs: []string{"storage-1", "storage-2", "storage-3"}}, ""
			}
			attempts := make(chan protocol.Request, 3)
			peer := httptest.NewServer(&Peer{NodeID: "storage-1", Authority: lookup, PartitionOf: partition,
				Handle: func(ctx context.Context, req protocol.Request) protocol.Response {
					attempts <- req
					if len(attempts) == 1 {
						return protocol.Response{Code: protocol.CodeNotPrimary}
					}
					return protocol.Response{Code: finalCode, Epoch: 1, MetadataRevision: 1, CommitIndex: 7, AppliedIndex: 7, ObservedMutationSequence: 10}
				}})
			defer peer.Close()
			client := transport.New(map[string]string{"storage-1": peer.URL}, nil)
			refreshes := 0
			rt := &router.Router{NodeID: "storage-2", PartitionOf: partition, Current: lookup, Forward: client.Do,
				Counters: &stats.ClusterCounters{}, Refresh: func(ctx context.Context, p uint32) (protocol.Authority, string) {
					refreshes++
					return lookup(ctx, p)
				}}
			h := NewPublic(PublicConfig{Cluster: &ClusterPublic{Lifecycle: func() string { return LifecycleReady }, Router: rt}})
			w := clusterCall(h, http.MethodGet, "/v1/kv/..", "")
			var body errorEnvelope
			if w.Code != protocol.HTTPStatus(finalCode) || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Code != finalCode ||
				body.PartitionID == nil || *body.PartitionID != 0 || body.Epoch == nil || *body.Epoch != 1 || body.RequestID != "client-7" {
				t.Fatal(w.Code, w.Body)
			}
			counts := rt.Counters.Snapshot()
			if len(attempts) != 2 || refreshes != 1 || counts.RoutingRefreshRetries != 1 || counts.RoutesForwarded != 1 {
				t.Fatal(len(attempts), refreshes, counts)
			}
			first, second := <-attempts, <-attempts
			if first.MessageID == "" || second.MessageID == first.MessageID || first.RequestID != "client-7" || second.RequestID != first.RequestID ||
				first.RouteHop != 1 || second.RouteHop != 1 || first.RemainingTimeoutMs > 5000 || second.RemainingTimeoutMs > first.RemainingTimeoutMs {
				t.Fatal(first, second)
			}
		})
	}
}

func TestClusterValidationPrecedesRouting(t *testing.T) {
	c := &ClusterPublic{Lifecycle: func() string { t.Fatal("invalid request reached storage"); return LifecycleReady }}
	h := NewPublic(PublicConfig{Cluster: c})
	for _, tc := range []struct{ method, path, body string }{
		{"PUT", "/v1/kv/alpha", `{"value":null}`},
		{"PUT", "/v1/kv/alpha", `{"value":"QQ=="} {}`},
		{"GET", "/v1/kv/bad/key", ""},
		{"GET", "/v1/scan?start=a&end=z&limit=0", ""},
	} {
		w := clusterCall(h, tc.method, tc.path, tc.body)
		if w.Code != 400 || strings.Contains(w.Body.String(), "partitionId") || strings.Contains(w.Body.String(), "epoch") {
			t.Fatal(w.Code, w.Body)
		}
	}
}

func TestClusterScanFailureKeepsOnlyEvidence(t *testing.T) {
	h := NewPublic(PublicConfig{Cluster: &ClusterPublic{Lifecycle: func() string { return LifecycleReady },
		Scan: func(context.Context, string, string, int) (ScanResult, string) {
			return ScanResult{Items: []ScanEntry{{Key: "private", Value: []byte("value")}}, FailedPartitionIDs: []uint32{0, 5, 15}}, protocol.CodeDeadlineExceeded
		}}})
	w := clusterCall(h, http.MethodGet, "/v1/scan?start=a&end=z&limit=2", "")
	if w.Code != 504 || !strings.Contains(w.Body.String(), `"failedPartitionIds":[0,5,15]`) ||
		strings.Contains(w.Body.String(), "items") || strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), "partitionId") {
		t.Fatal(w.Code, w.Body)
	}
}
