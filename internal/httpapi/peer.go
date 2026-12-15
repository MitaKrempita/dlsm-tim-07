package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/router"
	"dlsm/internal/stats"
)

// Peer je ulaz skladišnog čvora na portu 8081 (CP2 §26.1). Handle ulazi
// neposredno u handler primarne ili pomoćne replike. Nema put do rutera
// niti ponovnog prosleđivanja. Servis metapodataka ima sopstvene rute.
type Peer struct {
	NodeID      string
	PartitionOf func(string) uint32
	Authority   func(context.Context, uint32) (protocol.Authority, string)
	Handle      func(context.Context, protocol.Request) protocol.Response
	Counters    *stats.ClusterCounters
	Logger      *slog.Logger
}

func (p *Peer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	received := time.Now()
	req, code := decodePeer(w, r)
	if !failpoint.ValidRequestID(req.RequestID) {
		req.RequestID = NewRequestIDs().assign()
		code = protocol.CodeInvalidProtocolMessage
	}
	res := protocol.Response{Code: code}
	if code == "" {
		ctx, cancel := context.WithDeadline(r.Context(), received.Add(time.Duration(req.RemainingTimeoutMs)*time.Millisecond))
		defer cancel()
		ctx = failpoint.WithPartitionID(failpoint.WithRequestID(ctx, req.RequestID), int(req.PartitionID))
		res = p.dispatch(ctx, req)
	}
	res = p.reply(req, res)
	if p.Logger != nil {
		p.Logger.InfoContext(r.Context(), "peer.receive", "requestId", req.RequestID, "messageId", req.MessageID,
			"peerId", req.SourceNodeID, "sourceNodeId", req.SourceNodeID, "targetNodeId", req.TargetNodeID, "messageType", req.MessageType,
			"partitionId", req.PartitionID, "epoch", req.Epoch, "metadataRevision", req.MetadataRevision,
			"operationId", res.OperationID, "operationDigest", res.OperationDigest, "routeHop", req.RouteHop, "code", res.Code)
	}
	writeJSON(w, protocol.HTTPStatus(res.Code), req.RequestID, false, res)
}

// decodePeer poredi putanju sa porukom bez ServeMux-a (ključevi "." i
// ".."). Nulta particija i zastarela epoha 0 se razlikuju od izostavljenih.
func decodePeer(w http.ResponseWriter, r *http.Request) (protocol.Request, string) {
	var req protocol.Request
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPutBody))
	if err != nil || !utf8.Valid(raw) {
		return req, protocol.CodeInvalidProtocolMessage
	}
	fields, err := failpoint.DecodeObject(raw, "peer")
	if err != nil {
		return req, protocol.CodeInvalidProtocolMessage
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		var field *json.UnmarshalTypeError
		if errors.As(err, &field) && (field.Field == "operationId" || strings.HasPrefix(field.Field, "operationId.")) {
			req.OperationID = nil
			return req, protocol.CodeInvalidOperationID
		}
		return req, protocol.CodeInvalidProtocolMessage
	}
	for _, name := range []string{"protocolVersion", "requestId", "messageId", "sourceNodeId", "targetNodeId", "partitionId", "epoch", "metadataRevision", "remainingTimeoutMs"} {
		if len(fields[name]) == 0 || string(fields[name]) == "null" {
			return req, protocol.CodeInvalidProtocolMessage
		}
	}
	if req.ProtocolVersion != protocol.Version || !failpoint.ValidRequestID(req.MessageID) ||
		req.RemainingTimeoutMs <= 0 || req.RemainingTimeoutMs > maxTimeoutMs || req.Bootstrap != nil {
		return req, protocol.CodeInvalidProtocolMessage
	}
	if ids := r.Header.Values(headerRequestID); len(ids) > 0 && (len(ids) != 1 || ids[0] != req.RequestID) {
		return req, protocol.CodeInvalidProtocolMessage
	}
	if len(r.Header.Values(headerTimeout)) > 0 {
		ms, ok := parseTimeout(r)
		if !ok {
			return req, protocol.CodeInvalidProtocolMessage
		}
		req.RemainingTimeoutMs = min(ms, req.RemainingTimeoutMs)
	}
	if id, ok := fields["operationId"]; ok {
		parts, err := failpoint.DecodeObject(id, "operationId")
		if err != nil || len(parts) != 3 || len(parts["partitionId"]) == 0 || string(parts["partitionId"]) == "null" ||
			len(parts["epoch"]) == 0 || len(parts["partitionSequence"]) == 0 {
			return req, protocol.CodeInvalidOperationID
		}
	}
	if code := peerPath(r, &req); code != "" {
		return req, code
	}
	if !validPeerFields(req.MessageType, fields) {
		return req, protocol.CodeInvalidProtocolMessage
	}
	return req, ""
}

// A field meaningful for another operation must never be silently ignored.
// In particular a COMMIT has no mutation body of its own (§18). Use exact
// JSON names because encoding/json also matches struct fields by case.
func validPeerFields(typ protocol.MessageType, fields map[string]json.RawMessage) bool {
	for name, value := range fields {
		switch name {
		case "protocolVersion", "requestId", "messageId", "sourceNodeId", "targetNodeId",
			"partitionId", "epoch", "metadataRevision", "remainingTimeoutMs", "routeHop", "messageType":
		case "key":
			if typ != protocol.RoutedGet && typ != protocol.RoutedMutation && typ != protocol.ReplicationPrepare {
				return false
			}
		case "kind", "value":
			if typ != protocol.RoutedMutation && typ != protocol.ReplicationPrepare {
				return false
			}
		case "start", "end", "limit":
			if typ != protocol.PartitionScan {
				return false
			}
		case "operationId":
			if typ != protocol.ReplicationPrepare && typ != protocol.ReplicationCommit && typ != protocol.ReplicationProgress {
				return false
			}
		case "operationDigest":
			if typ != protocol.ReplicationPrepare && typ != protocol.ReplicationCommit {
				return false
			}
		default:
			return false
		}
		if string(value) == "null" {
			return false
		}
	}
	return true
}

func peerPath(r *http.Request, req *protocol.Request) string {
	const prefix = "/internal/v1/partitions/"
	path, ok := strings.CutPrefix(r.URL.Path, prefix)
	if !ok {
		return protocol.CodeInvalidProtocolMessage
	}
	part, route, ok := strings.Cut(path, "/")
	if !ok || req.PartitionID >= protocol.PartitionCount || part != strconv.FormatUint(uint64(req.PartitionID), 10) {
		return protocol.CodeInvalidPartition
	}
	// §15.3 i §24 prikazuju poruke bez messageType. U tom slučaju
	// tip jednoznačno sledi iz rute. Izričit tip mora da se poklopi.
	var typ protocol.MessageType
	switch {
	case route == "mutations":
		typ = protocol.RoutedMutation
	case route == "scan":
		typ = protocol.PartitionScan
	case route == "replication/prepare":
		typ = protocol.ReplicationPrepare
	case route == "replication/commit":
		typ = protocol.ReplicationCommit
	case route == "replication/progress":
		typ = protocol.ReplicationProgress
	case strings.HasPrefix(route, "kv/"):
		typ = protocol.RoutedGet
		key := strings.TrimPrefix(route, "kv/")
		if req.Key != "" && req.Key != key {
			return protocol.CodeInvalidProtocolMessage
		}
		req.Key = key
	default:
		return protocol.CodeInvalidProtocolMessage
	}
	if req.MessageType != "" && req.MessageType != typ {
		return protocol.CodeInvalidProtocolMessage
	}
	req.MessageType = typ
	method, _ := req.Endpoint()
	if r.Method != method {
		return protocol.CodeInvalidProtocolMessage
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return protocol.CodeInvalidProtocolMessage
	}
	if typ == protocol.RoutedGet {
		if len(query["epoch"]) != 1 || len(query["metadataRevision"]) != 1 ||
			query.Get("epoch") != strconv.FormatUint(req.Epoch, 10) ||
			query.Get("metadataRevision") != strconv.FormatUint(req.MetadataRevision, 10) {
			return protocol.CodeInvalidProtocolMessage
		}
	}
	return ""
}

func (p *Peer) dispatch(ctx context.Context, req protocol.Request) (res protocol.Response) {
	defer func() {
		if v := recover(); v != nil {
			if v == http.ErrAbortHandler {
				panic(v)
			}
			res = protocol.Response{Code: protocol.CodeInternalError}
		}
	}()
	if p.Counters != nil {
		switch req.MessageType {
		case protocol.ReplicationPrepare:
			p.Counters.Inc(stats.ReplicationPrepareReceived)
		case protocol.ReplicationCommit:
			p.Counters.Inc(stats.ReplicationCommitReceived)
		}
	}
	if req.TargetNodeID != p.NodeID || !failpoint.ValidRequestID(req.SourceNodeID) {
		return protocol.Response{Code: protocol.CodeInvalidProtocolMessage}
	}
	if req.MessageType != protocol.ReplicationProgress && !protocol.ValidStorageNodeID(req.SourceNodeID) {
		return protocol.Response{Code: protocol.CodeInvalidProtocolMessage}
	}
	if req.RouteHop > 1 {
		return protocol.Response{Code: protocol.CodeRoutingLoop}
	}
	if ctx.Err() != nil {
		return protocol.Response{Code: protocol.CodeDeadlineExceeded}
	}
	if p.Authority == nil {
		return protocol.Response{Code: protocol.CodeMetadataUnavailable}
	}
	view, code := p.Authority(ctx, req.PartitionID)
	if ctx.Err() != nil {
		return protocol.Response{Code: protocol.CodeDeadlineExceeded}
	}
	if code != "" {
		if protocol.HTTPStatus(code) < 400 {
			return protocol.Response{Code: protocol.CodeMetadataUnavailable}
		}
		return protocol.Response{Code: code}
	}
	if code = checkAuthority(req, view); code != "" {
		return protocol.Response{Code: code}
	}
	if code = p.checkPayload(req); code != "" {
		return protocol.Response{Code: code}
	}
	if ctx.Err() != nil {
		return protocol.Response{Code: protocol.CodeDeadlineExceeded}
	}
	if p.Handle == nil {
		return protocol.Response{Code: protocol.CodeNodeNotReady}
	}
	if req.OperationID != nil {
		ctx = failpoint.WithOperationID(ctx, *req.OperationID)
	}
	res = p.Handle(ctx, req)
	if ctx.Err() != nil {
		return protocol.Response{Code: protocol.CodeDeadlineExceeded, OperationID: res.OperationID}
	}
	if protocol.HTTPStatus(res.Code) == http.StatusOK || res.Code == protocol.CodeNotFound {
		// Validate the actual observation before the reply fills in the
		// envelope. Copying authority from the request could mask a stale read.
		switch req.MessageType {
		case protocol.RoutedGet, protocol.RoutedMutation:
			if !router.ValidPrimaryResult(req, res, view) {
				return protocol.Response{Code: protocol.CodeInternalError}
			}
		case protocol.PartitionScan:
			if res.PartitionID != req.PartitionID || res.Epoch != req.Epoch || res.MetadataRevision != req.MetadataRevision {
				return protocol.Response{Code: protocol.CodeInternalError}
			}
		}
	}
	return res
}

// Svaka provera se završava pre ulaska u protokol replike (§15, §17.1).
func checkAuthority(req protocol.Request, view protocol.Authority) string {
	if !view.Valid() {
		return protocol.CodeMetadataUnavailable
	}
	if req.Epoch < view.Epoch {
		return protocol.CodeStaleEpoch
	}
	if req.Epoch > view.Epoch {
		return protocol.CodeFutureEpoch
	}
	if req.MetadataRevision != view.MetadataRevision {
		return protocol.CodeMetadataRevisionMismatch
	}
	switch req.MessageType {
	case protocol.RoutedMutation, protocol.RoutedGet, protocol.PartitionScan:
		if req.RouteHop != 1 {
			return protocol.CodeInvalidProtocolMessage
		}
		if req.TargetNodeID != view.PrimaryNodeID {
			return protocol.CodeNotPrimary
		}
	default:
		if req.RouteHop != 0 {
			return protocol.CodeInvalidProtocolMessage
		}
		if !slices.Contains(view.ReplicaIDs, req.TargetNodeID) {
			return protocol.CodeNotReplica
		}
		if req.MessageType != protocol.ReplicationProgress {
			if req.SourceNodeID != view.PrimaryNodeID {
				return protocol.CodeNotPrimary
			}
			if req.TargetNodeID == view.PrimaryNodeID {
				return protocol.CodeNotReplica
			}
		}
	}
	return ""
}

func (p *Peer) checkPayload(req protocol.Request) string {
	switch req.MessageType {
	case protocol.ReplicationPrepare, protocol.ReplicationCommit:
		id := req.OperationID
		if id == nil || id.Validate() != nil || id.PartitionID != req.PartitionID || id.Epoch != req.Epoch {
			return protocol.CodeInvalidOperationID
		}
		if _, err := protocol.ParseDigest(req.OperationDigest); err != nil {
			return protocol.CodeInvalidDigest
		}
	case protocol.ReplicationProgress:
		if id := req.OperationID; id != nil && (id.Validate() != nil || id.PartitionID != req.PartitionID || id.Epoch != req.Epoch) {
			return protocol.CodeInvalidOperationID
		}
	default:
		if req.OperationID != nil || req.OperationDigest != "" {
			return protocol.CodeInvalidProtocolMessage
		}
	}
	if req.MessageType == protocol.PartitionScan {
		if !validKey(req.Start) || !validKey(req.End) || req.Start >= req.End || req.Limit < minScanLimit || req.Limit > maxScanLimit {
			return protocol.CodeInvalidRequest
		}
		return ""
	}
	if req.MessageType == protocol.ReplicationCommit || req.MessageType == protocol.ReplicationProgress {
		return ""
	}
	if !validKey(req.Key) {
		return protocol.CodeInvalidRequest
	}
	if p.PartitionOf == nil {
		return protocol.CodeNodeNotReady
	}
	if p.PartitionOf(req.Key) != req.PartitionID {
		return protocol.CodeInvalidPartition
	}
	if req.MessageType == protocol.RoutedGet {
		return ""
	}
	// Backup.Prepare ponovo računa digest pod bravom, gde može razlikovati
	// poznat ID sa promenjenim sadržajem od novog ID-ja sa lošim digest-om.
	if !(req.Kind == "PUT" && req.Value != nil || req.Kind == "DELETE" && req.Value == nil) {
		return protocol.CodeInvalidProtocolMessage
	}
	return ""
}

// Greška dobija nov omotač, tako da eventualna vrednost, delimično
// skeniranje ili tekst greške handlera ne prelaze granicu procesa (§26.2).
func (p *Peer) reply(req protocol.Request, res protocol.Response) protocol.Response {
	switch res.Code {
	case protocol.CodeNotPrimary, protocol.CodeStaleEpoch, protocol.CodeMetadataRevisionMismatch:
		if req.MessageType == protocol.RoutedMutation && (res.OperationID != nil || res.OperationDigest != "" || len(res.QuorumReplicaIDs) != 0) {
			res.Code = protocol.CodeInternalError
		}
	}
	status := protocol.HTTPStatus(res.Code)
	if status == 0 || status == http.StatusTemporaryRedirect {
		res.Code = protocol.CodeInternalError
		status = 500
	}
	if status != 200 {
		errRes := protocol.Response{Status: "ERROR", Code: res.Code, Message: http.StatusText(status),
			Retryable: status == 409 || status == 503 || status == 504, OperationID: req.OperationID}
		if res.OperationID != nil {
			errRes.OperationID = res.OperationID
		}
		if res.Code == protocol.CodeOperationConflict {
			errRes.OperationDigest = res.OperationDigest
		}
		if res.Code == protocol.CodeNotFound {
			errRes.CommitIndex = res.CommitIndex
			errRes.AppliedIndex = res.AppliedIndex
			errRes.ObservedMutationSequence = res.ObservedMutationSequence
		}
		res = errRes
	} else {
		res.Status = res.Code
	}
	res.ProtocolVersion = protocol.Version
	res.NodeID = p.NodeID
	res.MessageID = req.MessageID
	res.RequestID = req.RequestID
	res.PartitionID = req.PartitionID
	res.Epoch = req.Epoch
	res.MetadataRevision = req.MetadataRevision
	if (status == http.StatusOK || res.Code == protocol.CodeNotFound) && res.Validate(req, status) != nil {
		return p.reply(req, protocol.Response{Code: protocol.CodeInternalError})
	}
	return res
}
