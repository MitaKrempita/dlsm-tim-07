package cp2

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"dlsm/test/harness"
)

func (f *fixture) metadataRejections(ctx context.Context, leader int, cmd *harness.BootstrapCommand) error {
	before, err := metadataCounts(ctx, f.meta[leader])
	if err != nil {
		return err
	}
	for _, test := range []struct {
		status int
		code   string
		change func(*harness.BootstrapCommand)
	}{
		{409, "CLUSTER_CONFIG_MISMATCH", func(c *harness.BootstrapCommand) { c.ClusterID = "different" }},
		{409, "CLUSTER_CONFIG_MISMATCH", func(c *harness.BootstrapCommand) { c.ConfigurationDigest = strings.Repeat("f", 64) }},
		{400, "INVALID_REQUEST", func(c *harness.BootstrapCommand) { c.Partitions = c.Partitions[:15] }},
		{400, "INVALID_REQUEST", func(c *harness.BootstrapCommand) { c.Partitions[15].ReplicaIDs[2] = c.Partitions[15].ReplicaIDs[1] }},
		{400, "INVALID_REQUEST", func(c *harness.BootstrapCommand) { c.Partitions[15].PrimaryID = "storage-5" }},
	} {
		invalid := *cmd
		invalid.Partitions = slices.Clone(cmd.Partitions)
		for i := range invalid.Partitions {
			invalid.Partitions[i].ReplicaIDs = slices.Clone(invalid.Partitions[i].ReplicaIDs)
		}
		test.change(&invalid)
		id, _ := f.env.Case.IDs.Reserve()
		reply, err := harness.MetadataCallExpect(ctx, f.meta, leader, id, &invalid, test.status, test.code)
		if err != nil {
			return err
		}
		if _, err := f.env.Case.SaveArtifact(fmt.Sprintf("metadata/rejected-%s.json", id), reply.Body); err != nil {
			return err
		}
	}
	result, err := harness.MetadataCall(ctx, f.meta, leader, "metadata-final", nil)
	if err != nil {
		return err
	}
	after, err := metadataCounts(ctx, f.meta[leader])
	if err != nil {
		return err
	}
	if after != before || after.Transitions != 1 {
		return fmt.Errorf("rejected bootstrap changed proposal or transition counts: before=%+v after=%+v", before, after)
	}
	return harness.VerifyMap(result, cmd)
}

type bootstrapCounts struct {
	Proposals   uint64
	Transitions uint64
}

func metadataCounts(ctx context.Context, peer *harness.Client) (bootstrapCounts, error) {
	res := peer.Call(ctx, harness.Request{Port: harness.AdminPort, Method: "GET", Path: "/admin/v1/status"})
	var wire struct {
		Proposals   *uint64 `json:"bootstrapProposals"`
		Transitions *uint64 `json:"bootstrapTransitions"`
	}
	if res.HTTPStatus != 200 || json.Unmarshal(res.Body, &wire) != nil || wire.Proposals == nil || wire.Transitions == nil {
		return bootstrapCounts{}, fmt.Errorf("metadata status missing bootstrap counts")
	}
	return bootstrapCounts{*wire.Proposals, *wire.Transitions}, nil
}
