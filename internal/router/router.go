package router

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

// Lookup vraća nadležnost iz jednog potvrđenog pogleda. Refresh zamenjuje
// pogled samo posle uspešne provere cele mape (CP2 §10, §15).
type Lookup func(context.Context, uint32) (protocol.Authority, string)

type Router struct {
	NodeID           string
	PartitionOf      func(string) uint32
	Current, Refresh Lookup
	// Primary je ista funkcija koju peer poziva za ROUTED_GET i ROUTED_MUTATION.
	Primary    func(context.Context, protocol.Request) protocol.Response
	Forward    func(context.Context, protocol.Request) (protocol.Response, error)
	Counters   *stats.ClusterCounters
	Failpoints *failpoint.Registry
	Logger     *slog.Logger
}

// Route prima već proveren javni zahtev. Samo ulazni čvor može ponoviti
// odluku i to jednom, unutar neizmenjenog roka. Peer nikad ne zove Route.
func (r *Router) Route(ctx context.Context, id, method, key string, value []byte) protocol.Response {
	p := r.PartitionOf(key)
	if p >= protocol.PartitionCount {
		return protocol.Response{RequestID: id, Code: protocol.CodeInvalidPartition}
	}
	ctx = failpoint.WithPartitionID(failpoint.WithRequestID(ctx, id), int(p))
	req := protocol.Request{ProtocolVersion: protocol.Version, RequestID: id, SourceNodeID: r.NodeID, PartitionID: p, Key: key, MessageType: protocol.RoutedGet}
	if method != "GET" {
		req.MessageType = protocol.RoutedMutation
		req.Kind, req.Value = method, value
	}
	lookup := r.Current
	local, forwarded := false, false
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return failure(req, protocol.CodeDeadlineExceeded)
		}
		if lookup == nil {
			return failure(req, protocol.CodeMetadataUnavailable)
		}
		view, code := lookup(ctx, p)
		if ctx.Err() != nil {
			return failure(req, protocol.CodeDeadlineExceeded)
		}
		if code != "" {
			if protocol.HTTPStatus(code) < 400 {
				return failure(req, protocol.CodeMetadataUnavailable)
			}
			return failure(req, code)
		}
		if !view.Valid() {
			return failure(req, protocol.CodeMetadataUnavailable)
		}
		req.Epoch, req.MetadataRevision, req.TargetNodeID = view.Epoch, view.MetadataRevision, view.PrimaryNodeID
		req.RouteHop = 0
		var res protocol.Response
		if req.TargetNodeID == r.NodeID {
			if !local {
				r.Counters.Inc(stats.RoutesLocal)
				local = true
			}
			res = r.Primary(ctx, req)
		} else {
			req.RouteHop = 1
			if r.Failpoints != nil && r.Failpoints.TestMode() &&
				r.Failpoints.Hit(failpoint.WithRouteSnapshot(ctx, req), failpoint.RoutingBeforeForward) != nil {
				return failure(req, protocol.CodeInternalError)
			}
			if ctx.Err() != nil {
				return failure(req, protocol.CodeDeadlineExceeded)
			}
			if !forwarded {
				r.Counters.Inc(stats.RoutesForwarded)
				forwarded = true
			}
			var err error
			res, err = r.Forward(ctx, req)
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
					return failure(req, protocol.CodeDeadlineExceeded)
				}
				return failure(req, protocol.CodePartitionUnavailable)
			}
		}
		if r.Logger != nil {
			r.Logger.InfoContext(ctx, "routing.result", "requestId", id, "messageId", res.MessageID, "partitionId", p, "epoch", req.Epoch,
				"metadataRevision", req.MetadataRevision, "sourceNodeId", r.NodeID, "messageType", req.MessageType, "targetNodeId", req.TargetNodeID, "routeHop", req.RouteHop, "attempt", attempt,
				"code", res.Code, "operationId", res.OperationID, "operationDigest", res.OperationDigest, "quorumReplicaIds", res.QuorumReplicaIDs,
				"commitIndex", res.CommitIndex, "appliedIndex", res.AppliedIndex)
		}
		if ctx.Err() != nil {
			return failure(req, protocol.CodeDeadlineExceeded)
		}
		switch res.Code {
		case protocol.CodeNotPrimary, protocol.CodeStaleEpoch, protocol.CodeMetadataRevisionMismatch:
			// A conflict permits retry only before admission. An assigned
			// identity means that a second primary might repeat a write.
			if res.OperationID != nil || res.OperationDigest != "" || len(res.QuorumReplicaIDs) != 0 {
				return failure(req, protocol.CodeInternalError)
			}
			if attempt == 1 {
				r.Counters.Inc(stats.RoutingRefreshRetries)
				lookup = r.Refresh
				continue
			}
		case protocol.CodeOK, protocol.CodeNotFound, protocol.CodeCommitted:
			if !ValidPrimaryResult(req, res, view) {
				return failure(req, protocol.CodeInternalError)
			}
			return res
		}
		if protocol.HTTPStatus(res.Code) < 400 {
			return failure(req, protocol.CodeInternalError)
		}
		return failure(req, res.Code)
	}
}

func failure(req protocol.Request, code string) protocol.Response {
	return protocol.Response{Code: code, RequestID: req.RequestID, PartitionID: req.PartitionID, Epoch: req.Epoch, MetadataRevision: req.MetadataRevision}
}

// ValidPrimaryResult proverava da uspeh pripada upravo ovoj operaciji. Dva odgovora iste
// replike ne čine kvorum, niti je sam COMMIT dovoljan (CP2 §19.1, D6).
func ValidPrimaryResult(req protocol.Request, res protocol.Response, view protocol.Authority) bool {
	if (res.RequestID != "" && res.RequestID != req.RequestID) || (res.NodeID != "" && res.NodeID != req.TargetNodeID) ||
		(res.Status == "ERROR" && res.Code != protocol.CodeNotFound) || res.ScanResult != nil ||
		res.PartitionID != req.PartitionID || res.Epoch != req.Epoch || res.MetadataRevision != req.MetadataRevision {
		return false
	}
	if req.MessageType == protocol.RoutedGet {
		return (res.Key == "" || res.Key == req.Key) && res.ObservedMutationSequence >= 0 && (res.Code == protocol.CodeNotFound && res.Value == nil || res.Code == protocol.CodeOK && res.Value != nil && len(res.Value) <= record.MaxValueLen) &&
			res.CommitIndex == res.AppliedIndex
	}
	id := res.OperationID
	if res.Code != protocol.CodeCommitted || res.Value != nil || id == nil || id.PartitionID != req.PartitionID || id.Epoch != req.Epoch ||
		res.AppliedIndex < id.PartitionSequence || res.CommitIndex < res.AppliedIndex {
		return false
	}
	kind := record.KindPut
	if req.Kind == "DELETE" {
		kind = record.KindDelete
	}
	digest, err := protocol.MutationDigest(*id, kind, []byte(req.Key), req.Value)
	if err != nil || digest.String() != res.OperationDigest {
		return false
	}
	members := res.QuorumReplicaIDs
	if len(members) < 2 || !slices.Contains(members, view.PrimaryNodeID) {
		return false
	}
	for i, node := range members {
		if !slices.Contains(view.ReplicaIDs, node) || slices.Contains(members[:i], node) {
			return false
		}
	}
	return true
}
