package stats_test

import (
	"sync"
	"testing"

	"dlsm/internal/stats"
)

func TestClusterResetBoundary(t *testing.T) {
	var c stats.ClusterCounters
	const workers, increments = 6, 1000
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			for range increments {
				c.Inc(stats.ReplicationOperationsApplied)
			}
		})
	}
	var total int64
	for i := int64(1); i <= 100; i++ {
		epoch, ended := c.Reset()
		if epoch != i || ended.ResetEpoch != i-1 || c.Snapshot().ResetEpoch != i {
			t.Fatalf("reset %d: ended %+v, epoch %d", i, ended, epoch)
		}
		total += ended.ReplicationOperationsApplied
	}
	group.Wait()
	total += c.Snapshot().ReplicationOperationsApplied
	if total != workers*increments {
		t.Fatalf("count across all epochs = %d", total)
	}
}

func TestClusterScanCounters(t *testing.T) {
	var c stats.ClusterCounters
	c.DistributedScanStarted()
	for range 16 {
		c.PartitionSubscanSent()
		c.PartitionSubscanReceived()
	}
	c.DistributedScanSucceeded()
	c.DistributedScanStarted()
	c.DistributedScanFailed()
	want := stats.ClusterSnapshot{
		DistributedScansStarted: 2,
		PartitionSubscansSent:   16, PartitionSubscansReceived: 16,
		DistributedScansSucceeded: 1, DistributedScansFailed: 1,
	}
	if epoch, got := c.Reset(); epoch != 1 || got != want || c.Snapshot() != (stats.ClusterSnapshot{ResetEpoch: 1}) {
		t.Fatalf("ended %+v, epoch %d, now %+v", got, epoch, c.Snapshot())
	}
}
