package harness

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// ClusterEndpoints identifies all listeners of a single test node. A
// metadata node has an empty PublicURL. The test runtime owns its lifetime.
type ClusterEndpoints struct {
	NodeID                       string
	PublicURL, PeerURL, AdminURL string
}

func (ep ClusterEndpoints) PublicBaseURL() string { return ep.PublicURL }
func (ep ClusterEndpoints) AdminBaseURL() string  { return ep.AdminURL }

func (c *Client) clusterNodeID() string {
	if c.cluster == nil {
		return ""
	}
	return c.cluster.NodeID
}

func NewClusterClient(ep ClusterEndpoints, trace *Trace, ids *RequestIDs, subcase string) *Client {
	c := NewClient(ep, trace, ids, subcase)
	c.cluster = &ep
	return c
}

// ClusterClient addresses a service by its name inside the isolated
// Compose network, sharing IDs and the scenario trace across nodes.
func (c *Case) ClusterClient(s *Subcase, nodeID string) (*Client, error) {
	if s == nil || s.c != c {
		return nil, errors.New("harness: subcase belongs to another case")
	}
	if err := c.gate(); err != nil {
		return nil, err
	}
	host := "http://" + nodeID
	ep := ClusterEndpoints{NodeID: nodeID, PeerURL: host + ":8081", AdminURL: host + ":8082"}
	switch nodeID {
	case "storage-1", "storage-2", "storage-3", "storage-4", "storage-5":
		ep.PublicURL = host + ":8080"
	case "meta-1", "meta-2", "meta-3":
	default:
		return nil, fmt.Errorf("harness: unknown cluster node %q", nodeID)
	}
	return NewClusterClient(ep, c.Trace, c.IDs, s.Name), nil
}

// The harness uses a wire description independent of the server (CP2 §31.3).
type OperationID struct {
	PartitionID       uint32 `json:"partitionId"`
	Epoch             uint64 `json:"epoch"`
	PartitionSequence uint64 `json:"partitionSequence"`
}

func (id *OperationID) UnmarshalJSON(raw []byte) error {
	type plain OperationID
	var fields struct {
		plain
		PartitionID *uint32 `json:"partitionId"`
	}
	if json.Unmarshal(raw, &fields) != nil || fields.PartitionID == nil {
		return errors.New("missing operation partition")
	}
	*id = OperationID(fields.plain)
	id.PartitionID = *fields.PartitionID
	return nil
}

// PeerEvidence contains no user values. Complete events add the reply's
// quorum and progress to the original attempt's routing fields.
type PeerEvidence struct {
	MessageID          string       `json:"messageId"`
	MessageType        string       `json:"messageType"`
	RequestID          string       `json:"requestId"`
	SourceNodeID       string       `json:"sourceNodeId"`
	TargetNodeID       string       `json:"targetNodeId"`
	PartitionID        *uint32      `json:"partitionId,omitempty"`
	Epoch              *uint64      `json:"epoch,omitempty"`
	MetadataRevision   uint64       `json:"metadataRevision"`
	RouteHop           int          `json:"routeHop"`
	RemainingTimeoutMs int64        `json:"remainingTimeoutMs"`
	OperationID        *OperationID `json:"operationId,omitempty"`
	OperationDigest    string       `json:"operationDigest,omitempty"`
	OperationState     string       `json:"operationState,omitempty"`
	QuorumReplicaIDs   []string     `json:"quorumReplicaIds,omitempty"`
	CommitIndex        *uint64      `json:"commitIndex,omitempty"`
	AppliedIndex       *uint64      `json:"appliedIndex,omitempty"`
	PreparedIndex      *uint64      `json:"preparedIndex,omitempty"`
}

func (c *Client) clusterTrace(ev *HTTPEvent, req Request, res *Result) {
	if c.cluster == nil {
		return
	}
	ev.NodeID = c.cluster.NodeID
	if req.Port == PublicPort && res != nil && res.Outcome == OutcomeResponse {
		if res.Envelope.PartitionID != nil {
			ev.PartitionID = new(*res.Envelope.PartitionID)
		}
		if res.Envelope.Epoch != nil {
			ev.Epoch = new(*res.Envelope.Epoch)
		}
	}
	if req.Port != PeerPort {
		return
	}
	var sent PeerEvidence
	if json.Unmarshal(req.Body, &sent) != nil {
		return
	} // intentional malformed request
	if res != nil && res.Outcome == OutcomeResponse {
		var reply PeerEvidence
		if json.Unmarshal(res.Body, &reply) == nil {
			sent.CommitIndex, sent.AppliedIndex = reply.CommitIndex, reply.AppliedIndex
			sent.QuorumReplicaIDs = reply.QuorumReplicaIDs
			sent.OperationState, sent.PreparedIndex = reply.OperationState, reply.PreparedIndex
			if reply.OperationID != nil {
				sent.OperationID, sent.OperationDigest = reply.OperationID, reply.OperationDigest
			}
		}
	}
	ev.Peer = &sent
}

// Peer requests deliberately accept raw paths and bodies, so scenarios can
// send a well-formed envelope to a wrong endpoint or corrupt one field.
func (c *Client) checkPeer(req Request, res *Result) error {
	if err := checkAdmin(res); err != nil {
		return err
	}
	var received struct {
		PeerEvidence
		ProtocolVersion int             `json:"protocolVersion"`
		NodeID          string          `json:"nodeId"`
		Code            string          `json:"code"`
		Value           json.RawMessage `json:"value"`
		Items           json.RawMessage `json:"items"`
	}
	if json.Unmarshal(res.Body, &received) != nil || received.ProtocolVersion != 1 || received.Code == "" || received.NodeID != c.cluster.NodeID {
		return errors.New("harness: invalid peer response envelope")
	}
	if res.HTTPStatus >= 400 && (received.Value != nil || received.Items != nil) {
		return errors.New("harness: peer error includes user values")
	}
	var sent PeerEvidence
	if json.Unmarshal(req.Body, &sent) != nil || sent.MessageID == "" {
		if res.HTTPStatus != 400 {
			return errors.New("harness: malformed peer message must be rejected")
		}
		return nil
	}
	if received.MessageID != sent.MessageID || received.RequestID != sent.RequestID ||
		(sent.PartitionID != nil && (received.PartitionID == nil || *sent.PartitionID != *received.PartitionID)) ||
		(sent.Epoch != nil && (received.Epoch == nil || *sent.Epoch != *received.Epoch)) {
		return errors.New("harness: peer reply does not identify the request")
	}
	if res.HTTPStatus >= 400 {
		if res.Envelope.Status != "ERROR" || res.Envelope.Message == nil || res.Envelope.Retryable == nil ||
			(sent.MessageType != "METADATA_LOOKUP" && received.MetadataRevision != sent.MetadataRevision) {
			return errors.New("harness: missing error fields or wrong metadata revision")
		}
		if sent.OperationID != nil && (received.OperationID == nil || *sent.OperationID != *received.OperationID) {
			return errors.New("harness: peer error does not identify known operation")
		}
		if received.Code == "OPERATION_CONFLICT" && !received.validIdentity() {
			return errors.New("harness: peer conflict missing original identity")
		}
	}
	if res.HTTPStatus == http.StatusOK {
		if sent.TargetNodeID != received.NodeID || (sent.MessageType != "METADATA_LOOKUP" && sent.MetadataRevision != received.MetadataRevision) {
			return errors.New("harness: wrong target or revision in peer success")
		}
		switch sent.MessageType {
		case "METADATA_LOOKUP":
			return checkMetadataReply(req, res)
		case "ROUTED_MUTATION":
			if received.Code != "COMMITTED" || !received.validMutation(received.NodeID) {
				return errors.New("harness: invalid commit evidence")
			}
		case "REPLICATION_PREPARE", "REPLICATION_COMMIT":
			if !received.validAck(sent.MessageType, received.Code) {
				return errors.New("harness: invalid replication acknowledgement")
			}
		case "REPLICATION_PROGRESS":
			if received.Code != "OK" || !received.validProgress(sent.OperationID) {
				return errors.New("harness: invalid replication progress")
			}
		}
		if sent.OperationID != nil && sent.MessageType != "REPLICATION_PROGRESS" &&
			(received.OperationID == nil || *sent.OperationID != *received.OperationID || sent.OperationDigest != received.OperationDigest) {
			return errors.New("harness: peer acknowledged a different operation")
		}
	}
	return nil
}

func (e PeerEvidence) validIdentity() bool {
	id := e.OperationID
	if id == nil || e.PartitionID == nil || e.Epoch == nil || id.PartitionID >= 16 ||
		id.PartitionID != *e.PartitionID || id.Epoch != *e.Epoch || id.Epoch == 0 || id.PartitionSequence == 0 {
		return false
	}
	digest, err := hex.DecodeString(e.OperationDigest)
	return err == nil && len(digest) == sha256.Size && e.OperationDigest == strings.ToLower(e.OperationDigest)
}

func (e PeerEvidence) validMutation(nodeID string) bool {
	if !e.validIdentity() || e.CommitIndex == nil || e.AppliedIndex == nil ||
		*e.CommitIndex < *e.AppliedIndex || *e.AppliedIndex < e.OperationID.PartitionSequence {
		return false
	}
	// The CP2 test oracle knows the fixed bootstrap assignment (PI §16.3).
	var members [3]string
	for i := range members {
		members[i] = fmt.Sprintf("storage-%d", (int(*e.PartitionID)+i)%5+1)
	}
	if nodeID != members[0] || len(e.QuorumReplicaIDs) < 2 || !slices.Contains(e.QuorumReplicaIDs, members[0]) {
		return false
	}
	for i, node := range e.QuorumReplicaIDs {
		if !slices.Contains(members[:], node) || slices.Contains(e.QuorumReplicaIDs[:i], node) {
			return false
		}
	}
	return true
}

func (e PeerEvidence) validAck(messageType, code string) bool {
	if !e.validIdentity() || e.PreparedIndex == nil || e.CommitIndex == nil || e.AppliedIndex == nil ||
		*e.PreparedIndex < *e.CommitIndex || *e.CommitIndex < *e.AppliedIndex {
		return false
	}
	seq := e.OperationID.PartitionSequence
	switch code {
	case "PREPARED", "ALREADY_PREPARED":
		return messageType == "REPLICATION_PREPARE" && *e.PreparedIndex >= seq
	case "ALREADY_COMMITTED":
		return messageType == "REPLICATION_PREPARE" && *e.CommitIndex >= seq
	case "COMMITTED":
		return messageType == "REPLICATION_COMMIT" && *e.AppliedIndex >= seq
	case "ALREADY_APPLIED":
		return *e.AppliedIndex >= seq
	}
	return false
}

func (e PeerEvidence) validProgress(requested *OperationID) bool {
	if e.PreparedIndex == nil || e.CommitIndex == nil || e.AppliedIndex == nil ||
		*e.PreparedIndex < *e.CommitIndex || *e.CommitIndex < *e.AppliedIndex {
		return false
	}
	if e.OperationID == nil {
		return e.OperationDigest == "" && e.OperationState == "" && (requested == nil || requested.PartitionSequence > *e.PreparedIndex)
	}
	if requested == nil || !e.validIdentity() || *e.OperationID != *requested {
		return false
	}
	seq := requested.PartitionSequence
	switch {
	case seq <= *e.AppliedIndex:
		return e.OperationState == "APPLIED"
	case seq <= *e.CommitIndex:
		return e.OperationState == "COMMITTED"
	case seq <= *e.PreparedIndex:
		return e.OperationState == "PREPARED"
	default:
		return false
	}
}

// CP2 §26.2 augments the PI §18.7 table. Keep standalone checks strict.
var clusterCodes = map[int][]string{
	400: {"INVALID_REQUEST", "VALUE_TOO_LARGE", "INVALID_PARTITION", "INVALID_OPERATION_ID", "INVALID_DIGEST", "INVALID_PROTOCOL_MESSAGE"},
	404: {"NOT_FOUND"},
	409: {"STALE_EPOCH", "NOT_PRIMARY", "FUTURE_EPOCH", "METADATA_REVISION_MISMATCH", "ROUTING_LOOP", "CLUSTER_CONFIG_MISMATCH"},
	500: {"STORAGE_IO", "INTERNAL_ERROR", "PARTITION_DATA_MISMATCH", "DUPLICATE_PARTITION_KEY", "UNASSIGNED_PARTITION_DATA"},
	503: {"NODE_NOT_READY", "METADATA_UNAVAILABLE", "NO_QUORUM", "PARTITION_UNAVAILABLE", "REPLICA_RECOVERING", "PARTITION_NOT_APPLIED"},
	504: {"DEADLINE_EXCEEDED"},
}

func checkClusterEnvelope(req Request, res *Result, bad func(string, ...any)) {
	// Test presence, including null, without interpreting numeric fields as floats.
	var fields struct {
		NodeID    json.RawMessage `json:"nodeId"`
		PrimaryID json.RawMessage `json:"primaryId"`
		QuorumIDs json.RawMessage `json:"quorumReplicaIds"`
		Items     json.RawMessage `json:"items"`
		Value     json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(res.Body, &fields); err != nil {
		bad("invalid cluster envelope: %v", err)
		return
	}
	if res.HTTPStatus != 200 {
		if fields.Value != nil || fields.Items != nil {
			bad("cluster error contains user values")
		}
		for i, p := range res.Envelope.FailedPartitionIDs {
			if p >= 16 || slices.Contains(res.Envelope.FailedPartitionIDs[:i], p) {
				bad("invalid failed partition %d", p)
			}
		}
		if res.HTTPStatus != 404 {
			return
		} // partition/epoch may be unknown
	} else if fields.NodeID != nil || fields.PrimaryID != nil || fields.QuorumIDs != nil {
		bad("internal IDs exposed in public success")
	}
	if req.Op == OpScan {
		if len(res.Envelope.FailedPartitionIDs) > 0 {
			bad("successful scan with failed partitions")
		}
		u, err := url.Parse(req.Path)
		if err != nil {
			bad("invalid scan path")
			return
		}
		query := u.Query()
		limit, err := strconv.Atoi(query.Get("limit"))
		if err != nil || res.Envelope.Count == nil || *res.Envelope.Count > limit {
			bad("invalid scan count or limit")
		}
		if items := res.Envelope.Items; items != nil {
			for _, it := range *items {
				if it.Key != nil && (*it.Key < query.Get("start") || *it.Key >= query.Get("end")) {
					bad("scan item outside requested range")
				}
			}
		}
		return
	}
	// Independently apply PI §16.2. The CP2 bootstrap epoch is fixed at 1.
	key := req.Key
	if key == "" {
		key = strings.TrimPrefix(req.Path, "/v1/kv/")
	}
	digest := sha256.Sum256([]byte(key))
	want := int64(binary.BigEndian.Uint32(digest[:4]) % 16)
	if id := res.Envelope.PartitionID; id == nil || *id != want {
		bad("partitionId %s, want %d", showInt(id), want)
	}
	if epoch := res.Envelope.Epoch; epoch == nil || *epoch != 1 {
		bad("epoch %s, want 1", showInt(epoch))
	}
}

func checkObservedPartitions(observed *[]PartitionEpoch, bad func(string, ...any)) {
	if observed == nil || len(*observed) != 16 {
		bad("want 16 observed partitions")
		return
	}
	for p, entry := range *observed {
		if entry.PartitionID != int64(p) || entry.Epoch != 1 {
			bad("observed partition %d: got %+v", p, entry)
		}
	}
}
