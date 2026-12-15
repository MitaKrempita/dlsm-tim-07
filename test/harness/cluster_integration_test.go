// Owner: Fića. HTTP contract test for CP2-RTE-005. Only the metadata
// snapshot and the partition operation are fixtures. The harness, public
// router, network controls, transport, peer and admin handlers are real.
package harness

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/httpapi"
	"dlsm/internal/protocol"
	"dlsm/internal/router"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

func TestClusterRoutingAcrossHTTP(t *testing.T) {
	const entry, primary = "storage-1", "storage-4"
	const path = "/internal/v1/partitions/13/kv/alpha"
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ids, err := NewRequestIDs("CP2-RTE-005", 12345)
	if err != nil {
		t.Fatal(err)
	}
	trace := NewTrace("CP2-RTE-005", 12345, "integration")
	view := protocol.Authority{PrimaryNodeID: primary, ReplicaIDs: []string{primary, "storage-5", entry}, Epoch: 1, MetadataRevision: 1}
	lookup := func(context.Context, uint32) (protocol.Authority, string) { return view, "" }
	partition := func(key string) uint32 {
		if key != "alpha" {
			t.Errorf("unexpected key %q", key)
		}
		return 13
	}
	var reads, refreshes atomic.Int32
	p := &httpapi.Peer{NodeID: primary, Authority: lookup, PartitionOf: partition,
		Handle: func(ctx context.Context, msg protocol.Request) protocol.Response {
			res := protocol.Response{Code: "OK", PartitionID: 13, Epoch: 1, MetadataRevision: 1,
				PreparedIndex: 3, CommitIndex: 3, AppliedIndex: 3, LogEnd: 512}
			switch msg.MessageType {
			case protocol.RoutedGet:
				reads.Add(1)
				if msg.SourceNodeID != entry || msg.RouteHop != 1 || msg.MessageID == "" || msg.RemainingTimeoutMs < 1 || msg.RemainingTimeoutMs > 5000 {
					t.Errorf("invalid routed GET: %+v", msg)
				}
				res.Key, res.Value, res.ObservedMutationSequence = "alpha", []byte("A"), 3
			case protocol.ReplicationProgress:
				res.OperationID = &protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 3}
				res.OperationDigest, res.OperationState = digest, "APPLIED"
			default:
				t.Errorf("unexpected peer call %s", msg.MessageType)
			}
			return res
		}}
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("X-Request-Id") == "" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("peer request: %s %v", r.Method, r.Header)
		}
		if r.URL.Path == path && r.Header.Get("X-Request-Id") != "bad-query" &&
			(r.URL.Query().Get("epoch") != "1" || r.URL.Query().Get("metadataRevision") != "1") {
			t.Errorf("authority missing from %s", r.URL)
		}
		p.ServeHTTP(w, r)
	}))
	defer peer.Close()
	rules := new(transport.Rules)
	counts := new(stats.ClusterCounters)
	rpc := transport.New(map[string]string{primary: peer.URL}, rules)
	reg := failpoint.New(failpoint.Options{NodeID: entry, TestMode: true})
	rt := &router.Router{NodeID: entry, Current: lookup, PartitionOf: partition, Forward: rpc.Do, Counters: counts, Failpoints: reg,
		Refresh: func(ctx context.Context, p uint32) (protocol.Authority, string) {
			refreshes.Add(1)
			return lookup(ctx, p)
		}}
	public := httptest.NewServer(httpapi.NewPublic(httpapi.PublicConfig{Cluster: &httpapi.ClusterPublic{
		Lifecycle: func() string { return "READY" }, Router: rt}}))
	defer public.Close()
	admin := httptest.NewServer(httpapi.NewAdmin(httpapi.AdminConfig{TestMode: true, NetworkRules: rules,
		Failpoints: reg,
		Cluster: &httpapi.ClusterAdmin{Stats: counts, Status: func() httpapi.ClusterStatus {
			return httpapi.ClusterStatus{NodeID: entry, Lifecycle: "READY", MetadataRevision: 1, ClusterID: "dlsm-course", ConfigurationDigest: digest,
				Partitions: []httpapi.ReplicaStatus{{PartitionID: 13, Role: "BACKUP", State: "BACKUP_READY", Epoch: 1, ReplicaIDs: view.ReplicaIDs,
					PreparedIndex: 3, CommitIndex: 3, AppliedIndex: 3, LogEnd: 512, LogDigest: digest,
					LocalEngine: httpapi.LocalEngineProgress{LastAcceptedSequence: 3, LastDurableSequence: 3}}}}
		}}}))
	defer admin.Close()
	client := NewClusterClient(ClusterEndpoints{NodeID: entry, PublicURL: public.URL, AdminURL: admin.URL}, trace, ids, "entry")
	target := NewClusterClient(ClusterEndpoints{NodeID: primary, PeerURL: peer.URL}, trace, ids, "peer")
	if res := client.Get(ctx, "alpha"); res.Expect(200, "") != nil || string(res.Value) != "A" || reads.Load() != 1 {
		t.Fatal(res)
	}
	epoch, err := client.ResetReplicationStats(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Both rules see both attempts. Only one token may activate per attempt.
	id, _ := ids.Reserve()
	tokens := []string{id + ".1", id + ".2"}
	for _, token := range tokens {
		_, err := client.ArmNetworkRule(ctx, token, NetworkRule{Action: "RETURN_ERROR", ErrorCode: "NOT_PRIMARY", MessageType: "ROUTED_GET",
			SourceNodeID: entry, TargetNodeID: primary, RequestID: id, PartitionID: new(uint32(13)), Epoch: new(uint64(1)), MaxTriggers: 1})
		if err != nil {
			t.Fatal(err)
		}
	}
	res := client.Call(ctx, GetRequest("alpha").WithRequestID(id).WithTimeoutMs(1200))
	if err := res.Expect(409, "NOT_PRIMARY"); err != nil {
		t.Fatal(err)
	}
	remaining := int64(1200)
	previous := ""
	for _, token := range tokens {
		st, err := WaitNetworkRule(ctx, client, token, 1)
		if err != nil || st.Hits != 2 || st.TriggerCount != 1 || st.LastCode != "NOT_PRIMARY" || st.LastRequestID != id ||
			st.LastTargetNodeID != primary || st.LastRouteHop != 1 || st.LastMetadataRevision != 1 || st.LastMessageID == previous ||
			st.LastRemainingTimeoutMs < 1 || st.LastRemainingTimeoutMs > remaining {
			t.Fatal(st, err)
		}
		previous, remaining = st.LastMessageID, st.LastRemainingTimeoutMs
	}
	status, err := client.ReplicationStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replica := status.Replica(13)
	if replica == nil || replica.Applied != 3 || replica.LogEnd == nil || *replica.LogEnd != 512 || replica.LogDigest != digest ||
		status.Stats["resetEpoch"] != epoch || status.Stats["routesForwarded"] != 1 || status.Stats["routingRefreshRetries"] != 1 ||
		refreshes.Load() != 1 || reads.Load() != 1 {
		t.Fatal("routing evidence disagrees", status, reads.Load(), refreshes.Load())
	}

	// Send the harness's own wire shape to the peer, including a GET
	// whose query contradicts its JSON authority and a real progress RPC.
	direct := func(msg PeerEvidence, url string) *Result {
		t.Helper()
		msg.MessageID = "m." + msg.RequestID
		body, err := json.Marshal(struct {
			ProtocolVersion int `json:"protocolVersion"`
			PeerEvidence
		}{1, msg})
		if err != nil {
			t.Fatal(err)
		}
		return target.Call(ctx, Request{Port: PeerPort, Method: "GET", Path: url, Body: body, RequestID: msg.RequestID, TimeoutMs: 1000, Op: msg.MessageType})
	}
	msg := PeerEvidence{RequestID: "bad-query", SourceNodeID: entry, TargetNodeID: primary, MessageType: "ROUTED_GET", PartitionID: new(uint32(13)),
		Epoch: new(uint64(1)), MetadataRevision: 1, RemainingTimeoutMs: 1000, RouteHop: 1}
	if err := direct(msg, path+"?epoch=2&metadataRevision=1").Expect(400, "INVALID_PROTOCOL_MESSAGE"); err != nil {
		t.Fatal(err)
	}
	msg.RequestID, msg.RouteHop = "loop", 2
	if err := direct(msg, path+"?epoch=1&metadataRevision=1").Expect(409, "ROUTING_LOOP"); err != nil {
		t.Fatal(err)
	}
	msg.RequestID, msg.SourceNodeID, msg.RouteHop, msg.MessageType = "progress", "student-tests", 0, "REPLICATION_PROGRESS"
	msg.OperationID = &OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 3}
	if err := direct(msg, "/internal/v1/partitions/13/replication/progress").Expect(200, "OK"); err != nil {
		t.Fatal(err)
	}
	events := trace.Events()
	last := events[len(events)-1].HTTP
	if last == nil || last.NodeID != primary || last.Peer == nil || last.Peer.OperationState != "APPLIED" || last.Peer.OperationDigest != digest ||
		last.Peer.OperationID == nil || *last.Peer.OperationID != *msg.OperationID || last.Peer.AppliedIndex == nil || *last.Peer.AppliedIndex != 3 {
		t.Fatal("missing progress evidence", last)
	}

	// A request delay longer than the caller's original budget expires
	// before the primary. A second, impossible wait must retain diagnostics.
	slow, _ := ids.Reserve()
	if _, err := client.ArmNetworkRule(ctx, "late", NetworkRule{Action: "DELAY_REQUEST", MessageType: "ROUTED_GET", RequestID: slow, DelayMs: 30000}); err != nil {
		t.Fatal(err)
	}
	if err := client.Call(ctx, GetRequest("alpha").WithRequestID(slow).WithTimeoutMs(150)).Expect(504, "DEADLINE_EXCEEDED"); err != nil {
		t.Fatal(err)
	}
	if st, err := WaitNetworkRule(ctx, client, "late", 1); err != nil || st.LastRequestID != slow || reads.Load() != 1 {
		t.Fatal(st, err)
	}
	short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	defer stop()
	if _, err := WaitNetworkRule(short, client, "late", 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	events = trace.Events()
	wait := events[len(events)-1].Wait
	if wait == nil || wait.NodeID != entry || wait.Target != "late" || wait.Result != "timeout" || !strings.Contains(wait.Detail, "triggers=1") {
		t.Fatal("missing last observed state at timeout", wait)
	}

	// Neither the attempt nor the primary read can precede release. Inspect
	// the actual authority decision through the independent admin client.
	defer reg.DeleteAll()
	paused, _ := ids.Reserve()
	if _, err := client.ArmFailpoint(ctx, paused, FailpointRule{Name: "routing.after-map-snapshot.before-forward",
		Action: ActionPause, Filters: &FailpointFilters{RequestID: &paused}}); err != nil {
		t.Fatal(err)
	}
	before := counts.Snapshot()
	pending := client.Send(ctx, GetRequest("alpha").WithRequestID(paused).WithTimeoutMs(5000))
	hit, err := WaitToken(ctx, client, nil, paused)
	route := hit.LastRoute
	if err != nil || hit.State != TokenTriggered || route == nil || route.PartitionID == nil || *route.PartitionID != 13 ||
		route.MetadataRevision != 1 || route.Epoch != 1 || route.PrimaryNodeID != primary || route.RequestID != paused ||
		counts.Snapshot() != before || reads.Load() != 1 {
		t.Fatal("invalid observations during pause", route, err)
	}
	if err := client.ReleasePause(ctx, hit); err != nil {
		t.Fatal(err)
	}
	if err := pending.Wait().Expect(200, ""); err != nil || reads.Load() != 2 || counts.Snapshot().RoutesForwarded != before.RoutesForwarded+1 {
		t.Fatal("expected one delivery after release", reads.Load(), err)
	}
}
