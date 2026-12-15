// Owner: Fića. Independent test client for CP2 §27.
package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
)

type ReplicationStatus struct {
	ProtocolVersion     int              `json:"protocolVersion"`
	NodeID              string           `json:"nodeId"`
	Lifecycle           string           `json:"lifecycle"`
	ClusterID           string           `json:"clusterId"`
	MetadataRevision    uint64           `json:"metadataRevision"`
	ConfigurationDigest string           `json:"configurationDigest"`
	Partitions          []ReplicaStatus  `json:"partitions"`
	Stats               map[string]int64 `json:"stats"`
}

type ProgressIndices struct {
	Prepared  uint64 `json:"preparedIndex"`
	Committed uint64 `json:"commitIndex"`
	Applied   uint64 `json:"appliedIndex"`
}

type PeerProgress struct {
	NodeID string `json:"nodeId"`
	ProgressIndices
}

func (p *PeerProgress) UnmarshalJSON(raw []byte) error {
	var wire struct {
		NodeID    string  `json:"nodeId"`
		Prepared  *uint64 `json:"preparedIndex"`
		Committed *uint64 `json:"commitIndex"`
		Applied   *uint64 `json:"appliedIndex"`
	}
	if json.Unmarshal(raw, &wire) != nil || wire.NodeID == "" || wire.Prepared == nil || wire.Committed == nil || wire.Applied == nil {
		return errors.New("missing peer identity or index")
	}
	p.NodeID = wire.NodeID
	p.ProgressIndices = ProgressIndices{Prepared: *wire.Prepared, Committed: *wire.Committed, Applied: *wire.Applied}
	return nil
}

type ReplicaStatus struct {
	PartitionID           uint32       `json:"partitionId"`
	Epoch                 uint64       `json:"epoch"`
	Role                  string       `json:"role"`
	State                 string       `json:"state"`
	ReplicaIDs            []string     `json:"replicaIds"`
	NextPartitionSequence *uint64      `json:"nextPartitionSequence"`
	InFlight              *OperationID `json:"inFlightOperationId"`
	OperationDigest       string       `json:"operationDigest,omitempty"`
	QuorumReplicaIDs      []string     `json:"quorumReplicaIds,omitempty"`
	LogEnd                *int64       `json:"logEnd,omitempty"`
	LogDigest             string       `json:"logDigest,omitempty"`
	LocalEngine           struct {
		LastAccepted int64 `json:"lastAcceptedSequence"`
		LastDurable  int64 `json:"lastDurableSequence"`
	} `json:"localEngine"`
	ProgressIndices
	PeerProgress []PeerProgress `json:"peerProgress,omitempty"`
}

// A missing index must not pass as a valid zero on an empty replica.
func (p *ReplicaStatus) UnmarshalJSON(raw []byte) error {
	type plain ReplicaStatus
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, k := range []string{"partitionId", "preparedIndex", "commitIndex", "appliedIndex", "localEngine"} {
		if len(fields[k]) == 0 || string(fields[k]) == "null" {
			return fmt.Errorf("missing %s", k)
		}
	}
	var engine struct {
		Accepted *int64 `json:"lastAcceptedSequence"`
		Durable  *int64 `json:"lastDurableSequence"`
	}
	if json.Unmarshal(fields["localEngine"], &engine) != nil || engine.Accepted == nil || engine.Durable == nil {
		return errors.New("missing local sequence")
	}
	return json.Unmarshal(raw, (*plain)(p))
}

func (s *ReplicationStatus) Replica(p uint32) *ReplicaStatus {
	for i := range s.Partitions {
		if s.Partitions[i].PartitionID == p {
			return &s.Partitions[i]
		}
	}
	return nil
}

func (c *Client) ResetReplicationStats(ctx context.Context) (int64, error) {
	var r ResetResult
	_, err := c.adminCall(ctx, Request{Method: http.MethodPost, Path: "/admin/v1/replication/stats/reset", Op: "REPLICATION_STATS_RESET"}, &r)
	if err != nil {
		return 0, err
	}
	if r.ProtocolVersion != 1 || r.Status != "OK" || r.ResetEpoch < 1 {
		return 0, errors.New("harness: invalid replication reset")
	}
	return r.ResetEpoch, nil
}

func (c *Client) ReplicationStatus(ctx context.Context) (*ReplicationStatus, error) {
	return c.replicationStatus(ctx, false)
}

func (c *Client) replicationStatus(ctx context.Context, quiet bool) (*ReplicationStatus, error) {
	var s ReplicationStatus
	_, err := c.adminCall(ctx, Request{Method: http.MethodGet, Path: "/admin/v1/replication/status", Op: "REPLICATION_STATUS", quiet: quiet}, &s)
	if err != nil {
		return nil, err
	}
	if err := s.validate(c.clusterNodeID()); err != nil {
		return nil, fmt.Errorf("harness: %s: %w", c.clusterNodeID(), err)
	}
	return &s, nil
}

func (s *ReplicationStatus) validate(node string) error {
	if s.ProtocolVersion != 1 || node == "" || s.NodeID != node || s.Lifecycle == "" {
		return errors.New("invalid status envelope")
	}
	if s.MetadataRevision > 0 && (s.ClusterID == "" || !ValidDigest(s.ConfigurationDigest)) {
		return errors.New("missing cluster identity")
	}
	for i, r := range s.Partitions {
		if r.PartitionID >= 16 || (i > 0 && r.PartitionID <= s.Partitions[i-1].PartitionID) ||
			r.Prepared < r.Committed || r.Committed < r.Applied || r.LocalEngine.LastAccepted < r.LocalEngine.LastDurable || r.LocalEngine.LastDurable < 0 {
			return fmt.Errorf("invalid partition status at position %d", i)
		}
		for j, p := range r.PeerProgress {
			if p.NodeID == node || !slices.Contains(r.ReplicaIDs, p.NodeID) || (j > 0 && p.NodeID <= r.PeerProgress[j-1].NodeID) ||
				p.Prepared < p.Committed || p.Committed < p.Applied {
				return fmt.Errorf("invalid peer progress for p%d", r.PartitionID)
			}
		}
	}
	for _, name := range []string{
		"resetEpoch", "metadataMapRefreshes", "routesLocal", "routesForwarded", "routingRefreshRetries",
		"replicationPrepareSent", "replicationPrepareReceived", "replicationCommitSent", "replicationCommitReceived",
		"replicationDuplicateMessages", "replicationQuorumCompletions", "replicationOperationsApplied", "replicationConvergenceRetries",
		"distributedScansStarted", "partitionSubscansSent", "partitionSubscansReceived", "distributedScansSucceeded", "distributedScansFailed",
	} {
		if n, ok := s.Stats[name]; !ok || n < 0 {
			return fmt.Errorf("missing or negative %s", name)
		}
	}
	return nil
}

func ValidDigest(d string) bool {
	sum, err := hex.DecodeString(d)
	return err == nil && len(sum) == sha256.Size && d == strings.ToLower(d)
}

// WaitConverged waits for an exact prefix, not merely for readiness, which
// is also true during CONVERGING. A larger prefix means an unexpected write.
func WaitConverged(ctx context.Context, c *Client, partition uint32, want uint64) error {
	return poll(ctx, c, nil, "convergence", fmt.Sprintf("p%d-s%d", partition, want), func(ctx context.Context) (bool, string, error) {
		s, err := c.replicationStatus(ctx, true)
		if err != nil {
			return false, "", err
		}
		p := s.Replica(partition)
		if p == nil || p.Prepared > want {
			return false, "", fmt.Errorf("%s: missing p%d or extra mutation", s.NodeID, partition)
		}
		detail := fmt.Sprintf("%s %d/%d/%d", p.State, p.Prepared, p.Committed, p.Applied)
		ok := p.Applied == want && p.InFlight == nil && p.State == p.Role+"_READY"
		for _, peer := range p.PeerProgress {
			ok = ok && peer.Applied == want
		}
		return ok, detail, nil
	})
}
