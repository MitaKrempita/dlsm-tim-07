package metadata

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"dlsm/internal/partition"
	"dlsm/internal/protocol"
)

const ClusterID = "dlsm-course"

var clusterIDPattern = regexp.MustCompile("^[A-Za-z0-9._:-]{1,64}$")

var storageNodes = [...]string{"storage-1", "storage-2", "storage-3", "storage-4", "storage-5"}

func Initial() protocol.Bootstrap {
	cmd := protocol.Bootstrap{
		Command: "BOOTSTRAP_CLUSTER", ClusterID: ClusterID,
		PartitionCount: partition.Count, ReplicationFactor: 3, WriteQuorum: 2,
		StorageNodeIDs: slices.Clone(storageNodes[:]),
		Partitions:     make([]protocol.Assignment, partition.Count),
	}
	for p := range cmd.Partitions {
		replicas := make([]string, 3)
		for i := range replicas {
			replicas[i] = storageNodes[(p+i)%len(storageNodes)]
		}
		cmd.Partitions[p] = protocol.Assignment{
			PartitionID: uint32(p), PrimaryID: replicas[0], ReplicaIDs: replicas, Epoch: 1, State: "ACTIVE",
		}
	}
	cmd.ConfigurationDigest = fmt.Sprintf("%x", sha256.Sum256(CanonicalConfig(cmd)))
	return cmd
}

func CanonicalConfig(cmd protocol.Bootstrap) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "%s\n%s\n%d %d %d\n%s\n", cmd.Command, cmd.ClusterID,
		cmd.PartitionCount, cmd.ReplicationFactor, cmd.WriteQuorum, strings.Join(cmd.StorageNodeIDs, " "))
	for _, p := range cmd.Partitions {
		fmt.Fprintf(&b, "%d %d %s %s %s\n", p.PartitionID, p.Epoch, p.State, p.PrimaryID, strings.Join(p.ReplicaIDs, " "))
	}
	return b.Bytes()
}

func ValidBootstrap(cmd protocol.Bootstrap) bool {
	expected := Initial()
	_, err := protocol.ParseDigest(cmd.ConfigurationDigest)
	return err == nil && clusterIDPattern.MatchString(cmd.ClusterID) &&
		cmd.Command == expected.Command && cmd.PartitionCount == expected.PartitionCount &&
		cmd.ReplicationFactor == expected.ReplicationFactor && cmd.WriteQuorum == expected.WriteQuorum &&
		slices.Equal(cmd.StorageNodeIDs, expected.StorageNodeIDs) && validPlacement(cmd.Partitions, expected.Partitions)
}

func validPlacement(actual, expected []protocol.Assignment) bool {
	return slices.EqualFunc(actual, expected, func(a, b protocol.Assignment) bool {
		return a.PartitionID == b.PartitionID && a.Epoch == b.Epoch && a.State == b.State &&
			a.PrimaryID == b.PrimaryID && slices.Equal(a.ReplicaIDs, b.ReplicaIDs)
	})
}

func ValidMap(res protocol.Response) bool {
	expected := Initial()
	return res.Code == protocol.CodeOK && res.Consistency == "LINEARIZABLE" &&
		res.ProtocolVersion == protocol.Version && protocol.ValidMetadataNodeID(res.LeaderID) &&
		res.MetadataRevision == 1 && res.ClusterID == expected.ClusterID &&
		res.ConfigurationDigest == expected.ConfigurationDigest &&
		res.PartitionCount == expected.PartitionCount && validPlacement(res.Partitions, expected.Partitions)
}
