package metadata

import (
	"testing"

	"dlsm/internal/protocol"
)

func TestBootstrapPublication(t *testing.T) {
	var state State
	bad := Initial()
	bad.Partitions[15].ReplicaIDs[1] = bad.Partitions[15].PrimaryID
	if state.Apply(bad) != protocol.CodeInvalidRequest {
		t.Fatal("accepted invalid last assignment")
	}
	if _, ok := state.Snapshot(); ok {
		t.Fatal("published a partial map")
	}
	cmd := Initial()
	if cmd.ConfigurationDigest != "ee1f6d3b6a45cc6bcf392927bb57d48684bbe7349956370cb6af8f4819edf8c3" {
		t.Fatalf("canonical digest = %s", cmd.ConfigurationDigest)
	}
	results := make(chan string, 2)
	for range 2 {
		go func() { results <- state.Apply(cmd) }()
	}
	first, second := <-results, <-results
	if first != protocol.CodeBootstrapped {
		first, second = second, first
	}
	if first != protocol.CodeBootstrapped || second != protocol.CodeAlreadyBootstrapped {
		t.Fatalf("bootstrap results = %s and %s", first, second)
	}
	cmd.ClusterID = "other"
	if state.Apply(cmd) != protocol.CodeClusterConfigMismatch {
		t.Fatal("accepted a different cluster identity")
	}
	snap, ok := state.Snapshot()
	if !ok || snap.ClusterID != ClusterID || len(snap.Partitions) != 16 {
		t.Fatal("missing original committed map")
	}
	cmd.Partitions[0].ReplicaIDs[0] = "changed input"
	snap.Partitions[0].ReplicaIDs[0] = "changed snapshot"
	again, _ := state.Snapshot()
	if again.Partitions[0].ReplicaIDs[0] != "storage-1" {
		t.Fatal("caller mutated committed state through a replica slice")
	}
}
