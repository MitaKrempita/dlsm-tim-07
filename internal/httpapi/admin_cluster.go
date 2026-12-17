// Owner: Fića. Storage node status and replication counters (CP2 §27).
package httpapi

import (
	"cmp"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"dlsm/internal/protocol"
	"dlsm/internal/stats"
)

const (
	metadataPath          = "/admin/v1/metadata"
	opMetadata            = "METADATA"
	replicationStatusPath = "/admin/v1/replication/status"
	replicationResetPath  = "/admin/v1/replication/stats/reset"
	opReplicationStatus   = "REPLICATION_STATUS"
	opReplicationReset    = "REPLICATION_STATS_RESET"
)

// ClusterAdmin is the consumer-side contract with the storage node. Status
// loads a published immutable snapshot, including all local replicas, even
// during recovery. It must not wait on the replication lock or counters.
type ClusterAdmin struct {
	Status      func() ClusterStatus
	Stats       *stats.ClusterCounters
	Maintenance func(uint32) (Maintenance, uint64, string)
}

type ClusterStatus struct {
	// Assignments comes from the same immutable snapshot as MetadataRevision.
	// Expose the complete map only through the diagnostic metadata endpoint.
	Assignments         []protocol.Assignment `json:"-"`
	NodeID              string                `json:"nodeId"`
	Lifecycle           string                `json:"lifecycle"`
	ClusterID           string                `json:"clusterId"`
	MetadataRevision    uint64                `json:"metadataRevision"`
	MetadataLeaderID    *string               `json:"metadataLeaderId"`
	ConfigurationDigest string                `json:"configurationDigest"`
	Partitions          []ReplicaStatus       `json:"partitions"`
	LastProtocolError   *ProtocolError        `json:"lastProtocolError,omitempty"`
}

// ReplicaStatus reports local durable transitions separately from the
// progress last acknowledged by each peer. ReplicaIDs keeps map order.
type ReplicaStatus struct {
	PartitionID           uint32   `json:"partitionId"`
	Role                  string   `json:"role"`
	Epoch                 uint64   `json:"epoch"`
	ReplicaIDs            []string `json:"replicaIds"`
	State                 string   `json:"state"`
	Ready                 bool     `json:"ready"`
	NextPartitionSequence *uint64  `json:"nextPartitionSequence"`
	PreparedIndex         uint64   `json:"preparedIndex"`
	CommitIndex           uint64   `json:"commitIndex"`
	AppliedIndex          uint64   `json:"appliedIndex"`
	// Published journal evidence for comparing snapshots before and after
	// rejected requests (RTE-004). The status path never reads the log.
	LogEnd              int64                 `json:"logEnd,omitempty"`
	LogDigest           string                `json:"logDigest,omitempty"`
	InFlightOperationID *protocol.OperationID `json:"inFlightOperationId"`
	OperationDigest     string                `json:"operationDigest,omitempty"`
	QuorumReplicaIDs    []string              `json:"quorumReplicaIds,omitempty"`
	LocalEngine         LocalEngineProgress   `json:"localEngine"`
	PeerProgress        []PeerProgress        `json:"peerProgress,omitempty"`
	LastProtocolError   *ProtocolError        `json:"lastProtocolError"`
}

type LocalEngineProgress struct {
	LastAcceptedSequence int64 `json:"lastAcceptedSequence"`
	LastDurableSequence  int64 `json:"lastDurableSequence"`
}

type PeerProgress struct {
	NodeID        string `json:"nodeId"`
	PreparedIndex uint64 `json:"preparedIndex"`
	CommitIndex   uint64 `json:"commitIndex"`
	AppliedIndex  uint64 `json:"appliedIndex"`
}

type ProtocolError struct {
	Code        string                `json:"code"`
	OperationID *protocol.OperationID `json:"operationId,omitempty"`
}

// A healthy transient state still permits serving. An unavailable replica
// must remain visible even when querying just one healthy replica (§30.1).
func (p ReplicaStatus) ready() bool {
	switch p.State {
	case "PRIMARY_READY", "MUTATING", "CONVERGING":
		return p.Role == "PRIMARY"
	case "BACKUP_READY":
		return p.Role == "BACKUP"
	}
	return false
}

func (c *ClusterAdmin) snapshot() ClusterStatus {
	s := c.Status()
	healthy := len(s.Partitions) > 0 && !slices.ContainsFunc(s.Partitions, func(p ReplicaStatus) bool { return !p.ready() })
	if s.Lifecycle == LifecycleReady && !healthy {
		s.Lifecycle = "DEGRADED"
	}
	return s
}

func (c *ClusterAdmin) statusResponse(w http.ResponseWriter, id, op, path string) adminOutcome {
	var node ClusterStatus
	counts := c.Stats.SnapshotWith(func() { node = c.snapshot() })
	if raw, found := strings.CutPrefix(path, replicationStatusPath+"/"); found {
		n, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || n >= protocol.PartitionCount {
			return node.fail(w, id, op, nil, &apiError{status: http.StatusBadRequest, code: protocol.CodeInvalidPartition, message: "Expected a partition from 0 to 15."})
		}
		p := uint32(n)
		i := slices.IndexFunc(node.Partitions, func(s ReplicaStatus) bool { return s.PartitionID == p })
		if i < 0 {
			return node.fail(w, id, op, &p, &apiError{status: http.StatusConflict, code: protocol.CodeNotReplica, message: "This node does not host the partition."})
		}
		node.Partitions = node.Partitions[i : i+1]
	}
	node.Partitions = nonNil(slices.Clone(node.Partitions))
	slices.SortFunc(node.Partitions, func(a, b ReplicaStatus) int { return cmp.Compare(a.PartitionID, b.PartitionID) })
	for i := range node.Partitions {
		p := &node.Partitions[i]
		p.Ready = p.ready()
		p.ReplicaIDs = nonNil(p.ReplicaIDs)
		if p.Role == "BACKUP" {
			p.NextPartitionSequence = nil
			p.PeerProgress = nil
		} else {
			p.PeerProgress = slices.Clone(p.PeerProgress)
			slices.SortFunc(p.PeerProgress, func(a, b PeerProgress) int { return cmp.Compare(a.NodeID, b.NodeID) })
		}
	}
	body := struct {
		ProtocolVersion int    `json:"protocolVersion"`
		NodeRole        string `json:"nodeRole"`
		ClusterStatus
		Stats *stats.ClusterSnapshot `json:"stats,omitempty"`
	}{ProtocolVersion: protocolVersion, NodeRole: "STORAGE", ClusterStatus: node}
	if op == opReplicationStatus {
		body.Stats = &counts
	}
	writeJSON(w, http.StatusOK, id, false, body)
	return adminOutcome{operation: op, status: http.StatusOK}
}

func (node ClusterStatus) fail(w http.ResponseWriter, id, op string, p *uint32, e *apiError) adminOutcome {
	body := struct {
		Status           string  `json:"status"`
		Code             string  `json:"code"`
		Message          string  `json:"message"`
		RequestID        string  `json:"requestId"`
		Retryable        bool    `json:"retryable"`
		NodeID           string  `json:"nodeId"`
		PartitionID      *uint32 `json:"partitionId,omitempty"`
		MetadataRevision uint64  `json:"metadataRevision"`
		Lifecycle        string  `json:"lifecycle,omitempty"`
	}{
		Status: "ERROR", Code: e.code, Message: e.message, RequestID: id, Retryable: e.retryable,
		NodeID: node.NodeID, PartitionID: p, MetadataRevision: node.MetadataRevision,
	}
	if op == opHealthReady {
		body.Lifecycle = node.Lifecycle
	}
	writeJSON(w, e.status, id, false, body)
	return adminOutcome{operation: op, status: e.status, code: e.code}
}

// A storage node reports its cached view (PI §20.2). This request never
// elects a leader, refreshes the cache or computes placement locally.
func (c *ClusterAdmin) metadata(w http.ResponseWriter, id string) adminOutcome {
	node := c.Status()
	if _, err := protocol.ParseDigest(node.ConfigurationDigest); err != nil || node.ClusterID == "" ||
		!protocol.ValidAssignments(node.MetadataRevision, node.Assignments) {
		return node.fail(w, id, opMetadata, nil, &apiError{status: http.StatusServiceUnavailable, code: protocol.CodeMetadataUnavailable,
			message: "A complete local metadata view is unavailable.", retryable: true})
	}
	body := struct {
		ProtocolVersion     int                   `json:"protocolVersion"`
		NodeID              string                `json:"nodeId"`
		ClusterID           string                `json:"clusterId"`
		MetadataRevision    uint64                `json:"metadataRevision"`
		LeaderID            *string               `json:"leaderId"`
		ConfigurationDigest string                `json:"configurationDigest"`
		Consistency         string                `json:"consistency"`
		PartitionCount      int                   `json:"partitionCount"`
		Partitions          []protocol.Assignment `json:"partitions"`
	}{
		ProtocolVersion: protocolVersion, NodeID: node.NodeID, ClusterID: node.ClusterID, MetadataRevision: node.MetadataRevision,
		LeaderID: node.MetadataLeaderID, ConfigurationDigest: node.ConfigurationDigest, Consistency: "LOCAL",
		PartitionCount: len(node.Assignments), Partitions: node.Assignments,
	}
	writeJSON(w, http.StatusOK, id, false, body)
	return adminOutcome{operation: opMetadata, status: http.StatusOK}
}
