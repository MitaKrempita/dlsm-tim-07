// Owner: Fića. Independent CP2 §9–10 checks for bootstrap and map replies.
package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"slices"
	"time"
)

type metadataReply struct {
	ClusterID           string              `json:"clusterId"`
	ConfigurationDigest string              `json:"configurationDigest"`
	MetadataRevision    uint64              `json:"metadataRevision"`
	LeaderID            string              `json:"leaderId"`
	Consistency         string              `json:"consistency"`
	PartitionCount      int                 `json:"partitionCount"`
	Partitions          []metadataPartition `json:"partitions"`
}

type metadataPartition struct {
	PartitionID *uint32  `json:"partitionId"`
	ReplicaIDs  []string `json:"replicaIds"`
	PrimaryID   string   `json:"primaryId"`
	Epoch       uint64   `json:"epoch"`
	State       string   `json:"state"`
}

// The assignment formula is an oracle only. It never produces a map to
// serve requests when the Raft group cannot return a committed view.
func checkMetadataReply(req Request, res *Result) error {
	var m metadataReply
	if err := json.Unmarshal(res.Body, &m); err != nil {
		return err
	}
	if m.ClusterID != "dlsm-course" || !ValidDigest(m.ConfigurationDigest) || m.MetadataRevision != 1 ||
		(m.LeaderID != "meta-1" && m.LeaderID != "meta-2" && m.LeaderID != "meta-3") {
		return errors.New("harness: invalid metadata identity, leader or revision")
	}
	if req.Method == "POST" && req.Path == "/internal/v1/metadata/bootstrap" {
		var cmd struct {
			ClusterID           string `json:"clusterId"`
			ConfigurationDigest string `json:"configurationDigest"`
		}
		if json.Unmarshal(req.Body, &cmd) != nil || cmd.ClusterID != m.ClusterID || cmd.ConfigurationDigest != m.ConfigurationDigest ||
			!slices.Contains([]string{"BOOTSTRAPPED", "ALREADY_BOOTSTRAPPED", "OK"}, res.Envelope.Code) {
			return errors.New("harness: bootstrap response does not match command")
		}
		return nil
	}
	if req.Method != "GET" || req.Path != "/internal/v1/metadata/map?consistency=linearizable" ||
		res.Envelope.Code != "OK" || m.Consistency != "LINEARIZABLE" || m.PartitionCount != 16 || len(m.Partitions) != 16 {
		return errors.New("harness: incomplete or non-linearizable map")
	}
	return checkAssignments(m.Partitions)
}

func checkAssignments(partitions []metadataPartition) error {
	if len(partitions) != 16 {
		return errors.New("harness: expected exactly 16 assignments")
	}
	for i, p := range partitions {
		if p.PartitionID == nil || *p.PartitionID != uint32(i) || p.Epoch != 1 || p.State != "ACTIVE" ||
			len(p.ReplicaIDs) != 3 || p.PrimaryID != p.ReplicaIDs[0] {
			return fmt.Errorf("harness: invalid assignment p%d", i)
		}
		for j, node := range p.ReplicaIDs {
			if node != fmt.Sprintf("storage-%d", (i+j)%5+1) {
				return fmt.Errorf("harness: wrong replica %d for p%d", j, i)
			}
		}
	}
	return nil
}

// BootstrapCommand is supplied by the metadata implementation. Do not
// hash JSON or invent a canonical digest in the test runner.
type BootstrapCommand struct {
	Command             string              `json:"command"`
	ClusterID           string              `json:"clusterId"`
	ConfigurationDigest string              `json:"configurationDigest"`
	PartitionCount      int                 `json:"partitionCount"`
	ReplicationFactor   int                 `json:"replicationFactor"`
	WriteQuorum         int                 `json:"writeQuorum"`
	StorageNodeIDs      []string            `json:"storageNodeIds"`
	Partitions          []metadataPartition `json:"partitions"`
}

func ReadBootstrap(path string) (*BootstrapCommand, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cmd BootstrapCommand
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cmd); err != nil {
		return nil, err
	}
	if dec.Decode(new(any)) != io.EOF || cmd.Command != "BOOTSTRAP_CLUSTER" || cmd.ClusterID != "dlsm-course" || !ValidDigest(cmd.ConfigurationDigest) ||
		cmd.ReplicationFactor != 3 || cmd.WriteQuorum != 2 || cmd.PartitionCount != 16 ||
		!slices.Equal(cmd.StorageNodeIDs, []string{"storage-1", "storage-2", "storage-3", "storage-4", "storage-5"}) {
		return nil, errors.New("harness: invalid bootstrap command")
	}
	if err := checkAssignments(cmd.Partitions); err != nil {
		return nil, err
	}
	return &cmd, nil
}

// MetadataCall records both deliveries when a follower returns a valid
// redirect. The caller owns the original deadline and the logical ID.
func MetadataCall(ctx context.Context, nodes [3]*Client, entry int, requestID string, command *BootstrapCommand) (*Result, error) {
	return MetadataCallExpect(ctx, nodes, entry, requestID, command, 200, "")
}

func MetadataCallExpect(ctx context.Context, nodes [3]*Client, entry int, requestID string, command *BootstrapCommand, status int, code string) (*Result, error) {
	if !ValidRequestID(requestID) {
		return nil, errors.New("harness: invalid metadata request ID")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	end, _ := ctx.Deadline()
	method, path := "GET", "/internal/v1/metadata/map?consistency=linearizable"
	if command != nil {
		method, path = "POST", "/internal/v1/metadata/bootstrap"
	}
	for attempt := range 2 {
		if entry < 0 || entry >= len(nodes) || nodes[entry] == nil {
			return nil, errors.New("harness: missing metadata client")
		}
		node := nodes[entry]
		timeout := time.Until(end).Milliseconds()
		if timeout < 1 {
			return nil, context.DeadlineExceeded
		}
		msg := struct {
			ProtocolVersion int `json:"protocolVersion"`
			PeerEvidence
			*BootstrapCommand
		}{1, PeerEvidence{
			MessageID: fmt.Sprintf("%s.m%d", requestID, attempt), RequestID: requestID,
			SourceNodeID: "dbctl", TargetNodeID: node.clusterNodeID(), MessageType: "METADATA_LOOKUP",
			PartitionID: new(uint32(0)), Epoch: new(uint64(0)), RemainingTimeoutMs: timeout,
		}, command}
		body, err := json.Marshal(msg)
		if err != nil {
			return nil, err
		}
		result := node.Call(ctx, Request{Port: PeerPort, Method: method, Path: path, Op: "METADATA_LOOKUP",
			RequestID: requestID, Body: body, TimeoutMs: int(timeout)})
		if result.HTTPStatus != http.StatusTemporaryRedirect {
			return result, result.Expect(status, code)
		}
		if err := result.Expect(307, "NOT_METADATA_LEADER"); err != nil {
			return result, err
		}
		var redirect metadataReply
		if attempt != 0 || json.Unmarshal(result.Body, &redirect) != nil ||
			result.Envelope.Retryable == nil || !*result.Envelope.Retryable || len(result.Header.Values("Location")) != 1 ||
			result.Header.Get("Location") != "http://"+redirect.LeaderID+":8081"+path || redirect.LeaderID == node.clusterNodeID() {
			return result, errors.New("harness: invalid or repeated metadata redirect")
		}
		entry = slices.Index([]string{"meta-1", "meta-2", "meta-3"}, redirect.LeaderID)
	}
	return nil, errors.New("harness: redirect limit exceeded")
}

func VerifyMap(res *Result, cmd *BootstrapCommand) error {
	if res == nil || cmd == nil {
		return errors.New("harness: missing map or command")
	}
	if err := res.Expect(200, "OK"); err != nil {
		return err
	}
	return VerifyMetadataBody(res.Body, cmd, "LINEARIZABLE")
}

func VerifyMetadataBody(body []byte, cmd *BootstrapCommand, consistency string) error {
	var m metadataReply
	if err := json.Unmarshal(body, &m); err != nil {
		return err
	}
	if m.ConfigurationDigest != cmd.ConfigurationDigest || m.ClusterID != cmd.ClusterID ||
		m.MetadataRevision != 1 || m.Consistency != consistency || m.PartitionCount != cmd.PartitionCount ||
		!reflect.DeepEqual(m.Partitions, cmd.Partitions) {
		return errors.New("harness: metadata map differs from bootstrap")
	}
	return nil
}

// Before bootstrap the metadata group may be live without being ready.
func WaitMetadataLive(ctx context.Context, nodes [3]*Client) error {
	for _, node := range nodes {
		if node == nil {
			return errors.New("harness: missing metadata client")
		}
		if err := poll(ctx, node, nil, "live", node.clusterNodeID(), func(ctx context.Context) (bool, string, error) {
			res := node.Live(ctx)
			return res.Outcome == OutcomeResponse && res.HTTPStatus == 200, fmt.Sprintf("%s HTTP %d", res.Outcome, res.HTTPStatus), nil
		}); err != nil {
			return err
		}
	}
	return nil
}
