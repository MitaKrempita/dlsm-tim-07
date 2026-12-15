package router

import (
	"context"
	"errors"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

func remoteRouter() *Router {
	return &Router{NodeID: "storage-1", PartitionOf: func(string) uint32 { return 13 }, Counters: &stats.ClusterCounters{},
		Current: func(context.Context, uint32) (protocol.Authority, string) {
			return protocol.Authority{PrimaryNodeID: "storage-4", ReplicaIDs: []string{"storage-4", "storage-5", "storage-1"}, Epoch: 1, MetadataRevision: 1}, ""
		}}
}

func TestRefreshBoundAndDeadline(t *testing.T) {
	for _, tc := range []struct {
		code    string
		refresh bool
	}{
		{"NOT_PRIMARY", true}, {"STALE_EPOCH", true}, {"METADATA_REVISION_MISMATCH", true},
		{"FUTURE_EPOCH", false}, {"NO_QUORUM", false}, {"ROUTING_LOOP", false}, {"PARTITION_NOT_APPLIED", false},
	} {
		t.Run(tc.code, func(t *testing.T) {
			r := remoteRouter()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			attempts, refresh := 0, 0
			r.Refresh = func(ctx context.Context, p uint32) (protocol.Authority, string) {
				refresh++
				if refresh > 1 {
					t.Fatal("refresh loop")
				}
				return r.Current(ctx, p)
			}
			r.Forward = func(ctx context.Context, msg protocol.Request) (protocol.Response, error) {
				attempts++
				if d, _ := ctx.Deadline(); !d.Equal(deadline) || msg.RequestID != "same" || msg.RouteHop != 1 || msg.TargetNodeID != "storage-4" {
					t.Fatalf("attempt %d: deadline %s, %+v", attempts, d, msg)
				}
				return protocol.Response{Code: tc.code}, nil
			}
			res := r.Route(ctx, "same", "GET", "alpha", nil)
			want := 0
			if tc.refresh {
				want = 1
			}
			counters := r.Counters.Snapshot()
			if res.Code != tc.code || refresh != want || attempts != want+1 || counters.RoutesForwarded != 1 || counters.RoutingRefreshRetries != int64(want) {
				t.Fatalf("result %s attempts %d refresh %d counters %+v", res.Code, attempts, refresh, counters)
			}
		})
	}
}

func TestRefreshReplacesWholeViewAndCanBecomeLocal(t *testing.T) {
	r := remoteRouter()
	r.Forward = func(context.Context, protocol.Request) (protocol.Response, error) {
		return protocol.Response{Code: "NOT_PRIMARY"}, nil
	}
	r.Refresh = func(ctx context.Context, p uint32) (protocol.Authority, string) {
		view, _ := r.Current(ctx, p)
		view.PrimaryNodeID = r.NodeID
		view.Epoch, view.MetadataRevision = 2, 3
		return view, ""
	}
	r.Primary = func(ctx context.Context, msg protocol.Request) protocol.Response {
		if msg.RouteHop != 0 || msg.MessageID != "" || msg.TargetNodeID != r.NodeID || msg.Epoch != 2 || msg.MetadataRevision != 3 {
			t.Fatalf("stale fields: %+v", msg)
		}
		return protocol.Response{Code: "NOT_FOUND", PartitionID: 13, Epoch: 2, MetadataRevision: 3}
	}
	if res := r.Route(t.Context(), "id", "GET", "alpha", nil); res.Code != "NOT_FOUND" || res.Epoch != 2 {
		t.Fatalf("%+v", res)
	}
}

func TestNoForwardAfterInjectedErrorOrCancellation(t *testing.T) {
	r := remoteRouter()
	r.Failpoints = failpoint.New(failpoint.Options{NodeID: r.NodeID, TestMode: true})
	rule, err := failpoint.ParseRule([]byte(`{"name":"routing.after-map-snapshot.before-forward","action":"RETURN_ERROR","filters":{"partitionId":13,"requestId":"paused"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Failpoints.Put("rule", rule); err != nil {
		t.Fatal(err)
	}
	res := r.Route(t.Context(), "paused", "DELETE", "alpha", nil)
	if res.Code != "INTERNAL_ERROR" || res.RequestID != "paused" || res.PartitionID != 13 || res.Epoch != 1 || r.Counters.Snapshot().RoutesForwarded != 0 {
		t.Fatalf("%+v", res)
	}
	want := failpoint.RouteSnapshot{RequestID: "paused", PartitionID: 13, MetadataRevision: 1, Epoch: 1, PrimaryNodeID: "storage-4"}
	route := r.Failpoints.Get("rule").LastRoute
	if route == nil || *route != want {
		t.Fatalf("wrong routing observation: %+v", route)
	}
	route.PrimaryNodeID = "storage-3"
	if *r.Failpoints.Get("rule").LastRoute != want {
		t.Fatal("route observation was mutable")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if res := r.Route(ctx, "cancelled", "GET", "alpha", nil); res.Code != "DEADLINE_EXCEEDED" {
		t.Fatal(res.Code)
	}
}

func TestRejectUnprovenMutation(t *testing.T) {
	r := remoteRouter()
	id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 7}
	digest, err := protocol.MutationDigest(id, record.KindDelete, []byte("alpha"), nil)
	if err != nil {
		t.Fatal(err)
	}
	valid := protocol.Response{PartitionID: 13, Epoch: 1, MetadataRevision: 1, Code: "COMMITTED", OperationID: &id, OperationDigest: digest.String(),
		QuorumReplicaIDs: []string{"storage-4", "storage-5"}, CommitIndex: 7, AppliedIndex: 7}
	for _, change := range []func(*protocol.Response){
		func(res *protocol.Response) { res.AppliedIndex-- },
		func(res *protocol.Response) { res.OperationDigest = "bogus" },
		func(res *protocol.Response) { res.QuorumReplicaIDs = []string{"storage-4", "storage-4"} },
		func(res *protocol.Response) { res.QuorumReplicaIDs = []string{"storage-4", "storage-3"} },
		func(res *protocol.Response) { res.QuorumReplicaIDs = []string{"storage-1", "storage-5"} },
		func(res *protocol.Response) { res.Code = "OK" },
	} {
		res := valid
		change(&res)
		r.Forward = func(context.Context, protocol.Request) (protocol.Response, error) { return res, nil }
		if got := r.Route(t.Context(), "id", "DELETE", "alpha", nil); got.Code != "INTERNAL_ERROR" {
			t.Fatalf("accepted %+v", res)
		}
	}
	r.Forward = func(context.Context, protocol.Request) (protocol.Response, error) { return valid, errors.New("lost") }
	if got := r.Route(t.Context(), "id", "DELETE", "alpha", nil); got.Code != "PARTITION_UNAVAILABLE" {
		t.Fatalf("lost response: %+v", got)
	}
}

func TestNoAuthorityOrRetryAfterExpiry(t *testing.T) {
	r := remoteRouter()
	r.Current = func(context.Context, uint32) (protocol.Authority, string) {
		return protocol.Authority{PrimaryNodeID: "storage-4", ReplicaIDs: []string{"storage-4", "storage-1", "storage-1"}, Epoch: 1, MetadataRevision: 1}, ""
	}
	if res := r.Route(t.Context(), "unassigned", "GET", "alpha", nil); res.Code != protocol.CodeMetadataUnavailable {
		t.Fatal(res)
	}
	r = remoteRouter()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.Refresh = func(ctx context.Context, p uint32) (protocol.Authority, string) {
		cancel()
		return r.Current(ctx, p)
	}
	calls := 0
	r.Forward = func(context.Context, protocol.Request) (protocol.Response, error) {
		calls++
		return protocol.Response{Code: protocol.CodeStaleEpoch}, nil
	}
	if res := r.Route(ctx, "expired", "PUT", "alpha", []byte("A")); res.Code != protocol.CodeDeadlineExceeded || calls != 1 {
		t.Fatal(calls, res)
	}
}

func TestLocalConflictCountsOnePublicRoute(t *testing.T) {
	r := remoteRouter()
	r.NodeID = "storage-4"
	r.Refresh = r.Current
	attempts := 0
	r.Primary = func(context.Context, protocol.Request) protocol.Response {
		attempts++
		return protocol.Response{Code: protocol.CodeNotPrimary}
	}
	if res := r.Route(t.Context(), "id", "GET", "alpha", nil); res.Code != protocol.CodeNotPrimary || attempts != 2 {
		t.Fatal(res, attempts)
	}
	counts := r.Counters.Snapshot()
	if counts.RoutesLocal != 1 || counts.RoutesForwarded != 0 || counts.RoutingRefreshRetries != 1 {
		t.Fatal(counts)
	}
}

func TestAuthorityConflictAfterAdmissionCannotRetry(t *testing.T) {
	for _, node := range []string{"storage-1", "storage-4"} {
		for _, conflict := range []protocol.Response{
			{Code: protocol.CodeNotPrimary, OperationID: &protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 1}},
			{Code: protocol.CodeStaleEpoch, OperationDigest: "assigned"},
			{Code: protocol.CodeMetadataRevisionMismatch, QuorumReplicaIDs: []string{"storage-4"}},
		} {
			r := remoteRouter()
			r.NodeID = node
			r.Primary = func(context.Context, protocol.Request) protocol.Response { return conflict }
			r.Forward = func(context.Context, protocol.Request) (protocol.Response, error) { return conflict, nil }
			if got := r.Route(t.Context(), "write", "PUT", "alpha", []byte("A")); got.Code != protocol.CodeInternalError || r.Counters.Snapshot().RoutingRefreshRetries != 0 {
				t.Fatalf("node %s: retried or accepted ambiguous write: %+v", node, got)
			}
		}
	}
}

func TestDeadlineDuringRefreshPreventsSecondDelivery(t *testing.T) {
	r := remoteRouter()
	attempts := 0
	r.Forward = func(context.Context, protocol.Request) (protocol.Response, error) {
		attempts++
		return protocol.Response{Code: protocol.CodeStaleEpoch}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	r.Refresh = func(c context.Context, p uint32) (protocol.Authority, string) {
		if c.Done() != ctx.Done() {
			t.Fatal("refresh lost original cancellation")
		}
		<-c.Done()
		return r.Current(c, p)
	}
	res := r.Route(ctx, "deadline", "PUT", "alpha", []byte("value"))
	if res.Code != protocol.CodeDeadlineExceeded || res.RequestID != "deadline" || attempts != 1 ||
		r.Counters.Snapshot().RoutingRefreshRetries != 1 {
		t.Fatalf("unexpected retry after expiry: %+v, attempts %d", res, attempts)
	}
}
