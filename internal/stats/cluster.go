// Owner: Fića. CP2 §27 node-wide counters have their own reset epoch,
// independent of the counters of each partition's local engine.
package stats

import (
	"sync"
	"sync/atomic"
)

type ClusterCounter int

const (
	MetadataMapRefreshes ClusterCounter = iota
	RoutesLocal
	RoutesForwarded
	RoutingRefreshRetries
	ReplicationPrepareSent
	ReplicationPrepareReceived
	ReplicationCommitSent
	ReplicationCommitReceived
	ReplicationDuplicateMessages
	ReplicationQuorumCompletions
	ReplicationOperationsApplied
	ReplicationConvergenceRetries
	DistributedScansStarted
	PartitionSubscansSent
	PartitionSubscansReceived
	DistributedScansSucceeded
	DistributedScansFailed

	numClusterCounters
)

// ClusterCounters belongs to one process. The zero value is ready for use.
// Concurrent increments share the read lock. Snapshot and Reset exclude
// increments so no operation can straddle two epochs.
type ClusterCounters struct {
	mu         sync.RWMutex
	resetEpoch int64
	values     [numClusterCounters]atomic.Int64
}

func (c *ClusterCounters) Inc(k ClusterCounter) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	c.values[k].Add(1)
}

// The scan coordinator counts logical subscans independently of retries.
func (c *ClusterCounters) DistributedScanStarted()   { c.Inc(DistributedScansStarted) }
func (c *ClusterCounters) PartitionSubscanSent()     { c.Inc(PartitionSubscansSent) }
func (c *ClusterCounters) PartitionSubscanReceived() { c.Inc(PartitionSubscansReceived) }
func (c *ClusterCounters) DistributedScanSucceeded() { c.Inc(DistributedScansSucceeded) }
func (c *ClusterCounters) DistributedScanFailed()    { c.Inc(DistributedScansFailed) }

// ClusterSnapshot is the stats object of GET /admin/v1/replication/status.
type ClusterSnapshot struct {
	ResetEpoch                    int64 `json:"resetEpoch"`
	MetadataMapRefreshes          int64 `json:"metadataMapRefreshes"`
	RoutesLocal                   int64 `json:"routesLocal"`
	RoutesForwarded               int64 `json:"routesForwarded"`
	RoutingRefreshRetries         int64 `json:"routingRefreshRetries"`
	ReplicationPrepareSent        int64 `json:"replicationPrepareSent"`
	ReplicationPrepareReceived    int64 `json:"replicationPrepareReceived"`
	ReplicationCommitSent         int64 `json:"replicationCommitSent"`
	ReplicationCommitReceived     int64 `json:"replicationCommitReceived"`
	ReplicationDuplicateMessages  int64 `json:"replicationDuplicateMessages"`
	ReplicationQuorumCompletions  int64 `json:"replicationQuorumCompletions"`
	ReplicationOperationsApplied  int64 `json:"replicationOperationsApplied"`
	ReplicationConvergenceRetries int64 `json:"replicationConvergenceRetries"`
	DistributedScansStarted       int64 `json:"distributedScansStarted"`
	PartitionSubscansSent         int64 `json:"partitionSubscansSent"`
	PartitionSubscansReceived     int64 `json:"partitionSubscansReceived"`
	DistributedScansSucceeded     int64 `json:"distributedScansSucceeded"`
	DistributedScansFailed        int64 `json:"distributedScansFailed"`
}

func (c *ClusterCounters) Snapshot() ClusterSnapshot {
	return c.SnapshotWith(nil)
}

// SnapshotWith pairs node status with the counters of the same instant.
// read may only load a published immutable view, without taking protocol
// locks, running hooks or calling methods on c.
func (c *ClusterCounters) SnapshotWith(read func()) ClusterSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	if read != nil {
		read()
	}
	return c.snapshotLocked()
}

func (c *ClusterCounters) Reset() (int64, ClusterSnapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ended := c.snapshotLocked()
	for i := range c.values {
		c.values[i].Store(0)
	}
	c.resetEpoch++
	return c.resetEpoch, ended
}

func (c *ClusterCounters) snapshotLocked() ClusterSnapshot {
	return ClusterSnapshot{
		ResetEpoch:                    c.resetEpoch,
		MetadataMapRefreshes:          c.values[MetadataMapRefreshes].Load(),
		RoutesLocal:                   c.values[RoutesLocal].Load(),
		RoutesForwarded:               c.values[RoutesForwarded].Load(),
		RoutingRefreshRetries:         c.values[RoutingRefreshRetries].Load(),
		ReplicationPrepareSent:        c.values[ReplicationPrepareSent].Load(),
		ReplicationPrepareReceived:    c.values[ReplicationPrepareReceived].Load(),
		ReplicationCommitSent:         c.values[ReplicationCommitSent].Load(),
		ReplicationCommitReceived:     c.values[ReplicationCommitReceived].Load(),
		ReplicationDuplicateMessages:  c.values[ReplicationDuplicateMessages].Load(),
		ReplicationQuorumCompletions:  c.values[ReplicationQuorumCompletions].Load(),
		ReplicationOperationsApplied:  c.values[ReplicationOperationsApplied].Load(),
		ReplicationConvergenceRetries: c.values[ReplicationConvergenceRetries].Load(),
		DistributedScansStarted:       c.values[DistributedScansStarted].Load(),
		PartitionSubscansSent:         c.values[PartitionSubscansSent].Load(),
		PartitionSubscansReceived:     c.values[PartitionSubscansReceived].Load(),
		DistributedScansSucceeded:     c.values[DistributedScansSucceeded].Load(),
		DistributedScansFailed:        c.values[DistributedScansFailed].Load(),
	}
}
