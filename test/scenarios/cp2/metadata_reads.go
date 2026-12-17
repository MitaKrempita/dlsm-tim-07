package cp2

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"dlsm/test/harness"
)

type metadataReadStatus struct {
	LeaderID           string `json:"leaderId"`
	RaftTerm           uint64 `json:"raftTerm"`
	CommitIndex        uint64 `json:"commitIndex"`
	HeartbeatTimeoutMS int64  `json:"heartbeatTimeoutMs"`
}

func readMetadataStatus(ctx context.Context, node *harness.Client) (metadataReadStatus, error) {
	var status metadataReadStatus
	res := node.Call(ctx, harness.Request{Port: harness.AdminPort, Method: "GET", Path: "/admin/v1/status"})
	if res.HTTPStatus != 200 || json.Unmarshal(res.Body, &status) != nil ||
		status.LeaderID == "" || status.RaftTerm == 0 || status.HeartbeatTimeoutMS <= 0 {
		return status, fmt.Errorf("metadata peer did not report Raft status")
	}
	return status, nil
}

func (f *fixture) checkMetadataReadRounds(ctx context.Context, leader int, cmd *harness.BootstrapCommand) error {
	for round := range 2 {
		for entry := range f.meta {
			before, err := readMetadataStatus(ctx, f.meta[leader])
			if err != nil {
				return err
			}
			id := fmt.Sprintf("metadata-read-%d-%d", round, entry)
			res, err := harness.MetadataCall(ctx, f.meta, entry, id, nil)
			if err != nil {
				return err
			}
			if err := harness.VerifyMap(res, cmd); err != nil {
				return err
			}
			var response struct {
				LeaderID  string `json:"leaderId"`
				NodeID    string `json:"nodeId"`
				MessageID string `json:"messageId"`
			}
			term, termErr := strconv.ParseUint(res.Header.Get("X-Raft-Read-Term"), 10, 64)
			index, indexErr := strconv.ParseUint(res.Header.Get("X-Raft-Commit-Index"), 10, 64)
			attempt := 0
			if entry != leader {
				attempt = 1
			}
			if json.Unmarshal(res.Body, &response) != nil || response.LeaderID != before.LeaderID ||
				response.NodeID != before.LeaderID || response.MessageID != fmt.Sprintf("%s.m%d", id, attempt) ||
				termErr != nil || indexErr != nil || term != before.RaftTerm || index <= before.CommitIndex {
				return fmt.Errorf("%s did not prove a new Raft barrier on the leader", id)
			}
			after, err := readMetadataStatus(ctx, f.meta[leader])
			if err != nil {
				return err
			}
			if after.RaftTerm != term || after.LeaderID != response.LeaderID || after.CommitIndex < index {
				return fmt.Errorf("%s read evidence differs from leader status", id)
			}
			evidence, err := json.Marshal(struct {
				Response                  json.RawMessage
				Before, After             metadataReadStatus
				ReadTerm, ReadCommitIndex uint64
			}{res.Body, before, after, term, index})
			if err != nil {
				return err
			}
			if _, err := f.env.Case.SaveArtifact("metadata/"+id+".json", evidence); err != nil {
				return err
			}
		}
		if round == 0 {
			status, err := readMetadataStatus(ctx, f.meta[leader])
			if err != nil {
				return err
			}
			if err := waitMetadataHeartbeat(ctx, time.Duration(status.HeartbeatTimeoutMS)*time.Millisecond); err != nil {
				return err
			}
			leader, err = waitMetadataLeader(ctx, f.meta)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func waitMetadataHeartbeat(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
