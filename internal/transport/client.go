package transport

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"mime"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"dlsm/internal/protocol"
	"dlsm/internal/stats"
)

var (
	ErrRejected        = errors.New("transport: connection rejected")
	ErrRequestDropped  = errors.New("transport: request dropped")
	ErrResponseDropped = errors.New("transport: response dropped")
	ErrInvalidResponse = errors.New("transport: invalid response")
)

// Client sends internal RPCs only to the configured peer base URLs. Set
// Logger (already carrying nodeId) and Counters before sharing a Client.
type Client struct {
	peers    map[string]string
	rules    *Rules
	http     *http.Transport
	Logger   *slog.Logger
	Counters *stats.ClusterCounters
}

// New expects peer URLs of the form http://host:8081. Pass nil for rules
// outside TEST_MODE. RoundTrip never follows a leader redirect, and a new
// connection for each attempt prevents Go's implicit retry on reused conns.
func New(peers map[string]string, rules *Rules) *Client {
	return &Client{
		peers: maps.Clone(peers),
		rules: rules,
		http:  &http.Transport{DisableKeepAlives: true, DisableCompression: true},
	}
}

// Do returns the verified envelope even for a peer error (e.g. STALE_EPOCH).
// Retry policy belongs to the caller. A duplicate injected by PI §22 gets a
// fresh messageId, same logical operation and the remainder of the same
// deadline. Only the original delivery can supply the caller's result.
func (c *Client) Do(ctx context.Context, msg protocol.Request) (protocol.Response, error) {
	return c.do(ctx, msg, false)
}

// DoMetadata follows at most one verified leader redirect for a map or
// bootstrap request (CP2 §10.1). A second 307 is returned to the caller.
// As in Do, each delivery has its own message ID and network rules.
func (c *Client) DoMetadata(ctx context.Context, msg protocol.Request) (protocol.Response, error) {
	if msg.MessageType != protocol.MetadataLookup || !protocol.ValidMetadataNodeID(msg.TargetNodeID) {
		return protocol.Response{}, errors.New("transport: expected metadata request to a metadata node")
	}
	return c.do(ctx, msg, true)
}

func (c *Client) do(ctx context.Context, msg protocol.Request, followLeader bool) (protocol.Response, error) {
	if !msg.MessageType.Valid() || c.peers[msg.TargetNodeID] == "" {
		return protocol.Response{}, errors.New("transport: unknown message type or target")
	}
	budget := 10 * time.Second
	if _, ok := ctx.Deadline(); !ok {
		budget = 5 * time.Second
	}
	if msg.RemainingTimeoutMs < 0 || msg.RemainingTimeoutMs > 10000 {
		return protocol.Response{}, errors.New("transport: invalid timeout")
	}
	if msg.RemainingTimeoutMs > 0 {
		budget = time.Duration(msg.RemainingTimeoutMs) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return protocol.Response{}, err
		}
		msg.RemainingTimeoutMs = time.Until(deadline).Milliseconds()
		if msg.RemainingTimeoutMs < 1 {
			return protocol.Response{}, context.DeadlineExceeded
		}
		msg.MessageID = rand.Text()
		rule := c.rules.hit(msg, request, "")
		res, err := c.attempt(ctx, ctx, msg, rule, attempt)
		if rule.action == DuplicateRequest {
			attempt++
		}
		if ctx.Err() != nil {
			return protocol.Response{}, ctx.Err()
		}
		if !followLeader || err != nil || res.Code != protocol.CodeNotMetadataLeader {
			return res, err
		}
		followLeader = false
		msg.TargetNodeID = res.LeaderID
	}
}

// Only the synthetic duplicate has a shorter-lived response context.
// Its delivery still uses the original request's deadline.
func (c *Client) attempt(ctx, responseCtx context.Context, msg protocol.Request, rule activation, attempt int) (res protocol.Response, err error) {
	deadline, _ := ctx.Deadline()
	var after activation
	var result protocol.Response
	if c.Logger != nil {
		defer func() {
			var operationID string
			if msg.OperationID != nil {
				operationID = msg.OperationID.String()
			}
			code := res.Code
			level := slog.LevelInfo
			if err != nil {
				level = slog.LevelError
				code = "TRANSPORT_ERROR"
				if errors.Is(err, context.DeadlineExceeded) {
					code = protocol.CodeDeadlineExceeded
				}
			}
			c.Logger.Log(ctx, level, "transport.attempt",
				"requestId", msg.RequestID, "messageId", msg.MessageID, "attempt", attempt,
				"messageType", msg.MessageType, "sourceNodeId", msg.SourceNodeID, "targetNodeId", msg.TargetNodeID,
				"peerId", msg.TargetNodeID, "partitionId", msg.PartitionID, "epoch", msg.Epoch,
				"metadataRevision", msg.MetadataRevision, "routeHop", msg.RouteHop, "remainingTimeoutMs", msg.RemainingTimeoutMs,
				"operationId", operationID, "operationDigest", msg.OperationDigest, "code", code,
				"leaderId", result.LeaderID, "responseCode", result.Code, "responseMetadataRevision", result.MetadataRevision,
				"requestToken", rule.token, "requestAction", rule.action,
				"responseToken", after.token, "responseAction", after.action)
		}()
	}
	switch rule.action {
	case ReturnError:
		return protocol.Response{ProtocolVersion: protocol.Version, MessageID: msg.MessageID, RequestID: msg.RequestID,
			NodeID: msg.TargetNodeID, PartitionID: msg.PartitionID, Epoch: msg.Epoch, MetadataRevision: msg.MetadataRevision,
			Code: rule.code, Status: "ERROR", Retryable: true, Message: "Injected routing conflict."}, nil
	case Reject:
		return protocol.Response{}, ErrRejected
	case DropRequest:
		return protocol.Response{}, ErrRequestDropped
	case DelayRequest:
		if err := rule.wait(ctx); err != nil {
			return protocol.Response{}, err
		}
	}
	msg.RemainingTimeoutMs = time.Until(deadline).Milliseconds()
	if msg.RemainingTimeoutMs < 1 {
		return protocol.Response{}, context.DeadlineExceeded
	}
	result, err = c.exchange(ctx, msg)
	original := msg
	// Only the primary can assign the routed mutation's identity. Use its
	// verified response for matching and logging, even if the caller loses it.
	if result.OperationID != nil {
		msg.OperationID = result.OperationID
	}
	if result.OperationDigest != "" {
		msg.OperationDigest = result.OperationDigest
	}
	if err == nil {
		after = c.rules.hit(msg, response, result.Code)
	}
	// CP2-REP-005: the original response may be delayed while the copy
	// arrives. Match the first response before starting the copy so that
	// the selected delay is deterministic. Never duplicate the copy.
	if rule.action == DuplicateRequest && ctx.Err() == nil {
		original.MessageID = rand.Text()
		copyResponse, discard := context.WithCancel(ctx)
		var duplicate sync.WaitGroup
		duplicate.Go(func() {
			_, _ = c.attempt(ctx, copyResponse, original, activation{}, attempt+1)
		})
		// Once the original is available, stop waiting on an injected
		// response delay of the redundant copy. Still join its actual RPC.
		defer duplicate.Wait()
		defer discard()
	}
	if err != nil {
		return protocol.Response{}, err
	}
	if after.action != "" {
		if after.action == DropResponse {
			return protocol.Response{}, ErrResponseDropped
		}
		if err := after.wait(responseCtx); err != nil {
			return protocol.Response{}, err
		}
	}
	return result, nil
}

func (c *Client) exchange(ctx context.Context, msg protocol.Request) (protocol.Response, error) {
	body, err := json.Marshal(msg)
	if err != nil {
		return protocol.Response{}, err
	}
	method, path := msg.Endpoint()
	endpoint := strings.TrimSuffix(c.peers[msg.TargetNodeID], "/") + path
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return protocol.Response{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", msg.RequestID)
	if err := ctx.Err(); err != nil {
		return protocol.Response{}, err
	}
	// CP2 §27.2: count only actual outbound attempts, including duplicates.
	if c.Counters != nil {
		switch msg.MessageType {
		case protocol.ReplicationPrepare:
			c.Counters.Inc(stats.ReplicationPrepareSent)
		case protocol.ReplicationCommit:
			c.Counters.Inc(stats.ReplicationCommitSent)
		}
	}
	reply, err := c.http.RoundTrip(req)
	if err != nil {
		return protocol.Response{}, err
	}
	defer reply.Body.Close()
	mediaType, _, err := mime.ParseMediaType(reply.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return protocol.Response{}, ErrInvalidResponse
	}
	limit := int64(512 << 10) // one Base64 value plus a small envelope
	if msg.MessageType == protocol.PartitionScan {
		limit = 512 << 20 // up to 1000 values, as in the public client
	}
	raw, err := io.ReadAll(io.LimitReader(reply.Body, limit+1))
	if err != nil {
		return protocol.Response{}, err
	}
	var res protocol.Response
	if int64(len(raw)) > limit || !utf8.Valid(raw) || json.Unmarshal(raw, &res) != nil || res.Validate(msg, reply.StatusCode) != nil {
		return protocol.Response{}, ErrInvalidResponse
	}
	if reply.StatusCode == http.StatusTemporaryRedirect {
		// CP2 §10.1: the caller may use the identified leader once. Never
		// submit the RPC to an arbitrary URL from a response header.
		leader := strings.TrimSuffix(c.peers[res.LeaderID], "/")
		if msg.MessageType != protocol.MetadataLookup || leader == "" || len(reply.Header.Values("Location")) != 1 ||
			reply.Header.Get("Location") != leader+path {
			return protocol.Response{}, ErrInvalidResponse
		}
	}
	return res, nil
}
