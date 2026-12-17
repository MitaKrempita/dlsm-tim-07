package cp2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
)

func metadataCase(mode int) scenarios.RunFunc {
	return func(ctx context.Context, env *scenarios.Env) error {
		if os.Getenv("DLSM_TESTS_CLUSTER_CASE") != env.Case.ID() {
			return errors.New("requires an isolated metadata group")
		}
		f := &fixture{ctx: ctx, env: env, metadataOnly: true, evidence: scenarios.ClusterEvidence{Coverage: make(map[string]int)}}
		sub, err := env.Case.Subcase("metadata")
		if err != nil {
			return err
		}
		for i := range f.meta {
			f.meta[i], err = env.Case.ClusterClient(sub, fmt.Sprintf("meta-%d", i+1))
			if err != nil {
				return err
			}
		}
		f.host = hostTransitions(os.Getenv("DLSM_TESTS_CONTROL"), env.Case.Trace)
		cmd, err := harness.ReadBootstrap(os.Getenv("DLSM_TESTS_BOOTSTRAP"))
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
		defer cancel()
		leader, err := waitMetadataLeader(ctx, f.meta)
		if err != nil {
			return err
		}
		if mode == 3 {
			if err := f.bootstrapBoundary(ctx, cmd); err != nil {
				return err
			}
			if err := f.metadataRejections(ctx, leader, cmd); err != nil {
				return err
			}
			return f.verifyMetadataViews(ctx, cmd)
		}
		reply, err := harness.MetadataCall(ctx, f.meta, (leader+1)%3, "metadata-first", cmd)
		if err != nil {
			return err
		}
		if err := reply.Expect(200, "BOOTSTRAPPED"); err != nil {
			return err
		}
		counts, err := metadataCounts(ctx, f.meta[leader])
		if err != nil {
			return err
		}
		if counts != (bootstrapCounts{Proposals: 1, Transitions: 1}) {
			return fmt.Errorf("first bootstrap did not produce exactly one proposal and transition: %+v", counts)
		}
		if mode == 4 {
			before, err := harness.MetadataCall(ctx, f.meta, leader, "metadata-before-restart", nil)
			if err != nil {
				return err
			}
			if err := harness.VerifyMap(before, cmd); err != nil {
				return err
			}
			if _, err := env.Case.SaveArtifact("metadata/before-restart.json", before.Body); err != nil {
				return err
			}
			if err := f.transition(ctx, "restart-metadata"); err != nil {
				return err
			}
			leader, err = waitMetadataLeader(ctx, f.meta)
			if err != nil {
				return err
			}
		}
		entries := []int{leader}
		if mode != 1 {
			entries = []int{0, 1, 2}
		}
		if mode == 2 {
			if err := f.checkMetadataReadRounds(ctx, leader, cmd); err != nil {
				return err
			}
			return f.verifyMetadataViews(ctx, cmd)
		}
		env.RecordCluster(scenarios.ClusterEvidence{ConfigurationDigest: cmd.ConfigurationDigest, MetadataRevision: 1})
		for i, entry := range entries {
			result, err := harness.MetadataCall(ctx, f.meta, entry, fmt.Sprintf("metadata-map-%d", i), nil)
			if err != nil {
				return err
			}
			if err := harness.VerifyMap(result, cmd); err != nil {
				return err
			}
			if _, err = env.Case.SaveArtifact(fmt.Sprintf("metadata/map-%d.json", i), result.Body); err != nil {
				return err
			}
		}
		if mode == 4 {
			result, err := harness.MetadataCall(ctx, f.meta, leader, "metadata-repeat", cmd)
			if err != nil {
				return err
			}
			if err := result.Expect(200, "ALREADY_BOOTSTRAPPED"); err != nil {
				return err
			}
		}
		return f.verifyMetadataViews(ctx, cmd)
	}
}

func (f *fixture) verifyMetadataViews(ctx context.Context, cmd *harness.BootstrapCommand) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for i, peer := range f.meta {
		for {
			res := peer.Call(ctx, harness.Request{Port: harness.AdminPort, Method: "GET", Path: "/admin/v1/metadata"})
			if res.HTTPStatus == 200 {
				if err := harness.VerifyMetadataBody(res.Body, cmd, "LOCAL"); err != nil {
					return err
				}
				if _, err := f.env.Case.SaveArtifact(fmt.Sprintf("metadata/local-%d.json", i), res.Body); err != nil {
					return err
				}
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		}
	}
	data, err := f.host(ctx, "inspect-metadata")
	if err != nil {
		return err
	}
	if err := harness.VerifyMetadataBody(data, cmd, "LINEARIZABLE"); err != nil {
		return err
	}
	_, err = f.env.Case.SaveArtifact("metadata/inspect.json", data)
	return err
}

func waitMetadataLeader(ctx context.Context, nodes [3]*harness.Client) (int, error) {
	if err := harness.WaitMetadataLive(ctx, nodes); err != nil {
		return 0, err
	}
	ids := []string{"meta-1", "meta-2", "meta-3"}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		leader := -1
		observations := [3]int{-1, -1, -1}
		for i, node := range nodes {
			reply := node.Call(ctx, harness.Request{Port: harness.AdminPort, Method: "GET", Path: "/admin/v1/status"})
			var status struct {
				LeaderID string `json:"leaderId"`
				RaftRole string `json:"raftRole"`
			}
			if reply.HTTPStatus == 200 && json.Unmarshal(reply.Body, &status) == nil {
				observations[i] = slices.Index(ids, status.LeaderID)
				if observations[i] == i && status.RaftRole == "Leader" {
					leader = i
				}
			}
		}
		if leader >= 0 && observations == [3]int{leader, leader, leader} {
			return leader, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ticker.C:
		}
	}
}
