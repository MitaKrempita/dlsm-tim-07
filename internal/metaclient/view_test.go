package metaclient

import (
	"context"
	"testing"

	"dlsm/internal/metadata"
	"dlsm/internal/protocol"
)

func TestRefreshPreservesPublishedView(t *testing.T) {
	cmd := metadata.Initial()
	reply := protocol.Response{
		Code: protocol.CodeOK, ProtocolVersion: protocol.Version, Consistency: "LINEARIZABLE",
		ClusterID: cmd.ClusterID, ConfigurationDigest: cmd.ConfigurationDigest,
		MetadataRevision: 1, LeaderID: "meta-2", PartitionCount: 16, Partitions: cmd.Partitions,
	}
	published := 0
	c := Client{
		Lookup:    func(context.Context, protocol.Request) (protocol.Response, error) { return reply, nil },
		Published: func() { published++ },
	}
	view, err := c.Refresh(t.Context(), protocol.Request{})
	if err != nil {
		t.Fatal(err)
	}
	view.Authority(13).ReplicaIDs[0] = "storage-2"
	view.Response().Partitions[13].ReplicaIDs[0] = "storage-2"
	reply.Partitions[13].ReplicaIDs[0] = "storage-2"
	if _, err := c.Refresh(t.Context(), protocol.Request{}); err == nil {
		t.Fatal("accepted altered assignment")
	}
	if c.Current() != view || view.Authority(13).ReplicaIDs[0] != "storage-4" || published != 1 {
		t.Fatal("published view changed after invalid refresh")
	}
}
