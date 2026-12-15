package protocol

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"math"
	"strings"
	"testing"
)

func TestRequestRoundTrip(t *testing.T) {
	req := Request{ProtocolVersion: 1, MessageType: ReplicationPrepare, RequestID: "put", MessageID: "m", SourceNodeID: "storage-1", TargetNodeID: "storage-2",
		OperationID: &OperationID{Epoch: math.MaxUint64, PartitionSequence: math.MaxUint64}, Epoch: math.MaxUint64,
		Kind: "PUT", Key: "a", Value: []byte{}}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(`"value":""`)) || !bytes.Contains(raw, []byte(`"partitionId":0`)) {
		t.Fatal(string(raw))
	}
	var decoded Request
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded.Value == nil || *decoded.OperationID != *req.OperationID || decoded.Epoch != req.Epoch {
		t.Fatal(decoded, err)
	}
	req.Kind, req.Value = "DELETE", nil
	raw, err = json.Marshal(req)
	if err != nil || bytes.Contains(raw, []byte(`"value"`)) {
		t.Fatal(string(raw), err)
	}
	for _, raw := range []string{`null`, `"QQ"`, `"QR=="`, `"Q\nQ=="`, `[1,2]`} {
		var v Value
		if err := json.Unmarshal([]byte(raw), &v); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestResponseMustProveRead(t *testing.T) {
	req := Request{MessageType: RoutedGet, MessageID: "m", RequestID: "r", TargetNodeID: "storage-1", Key: ".", Epoch: 1, MetadataRevision: 1}
	res := Response{ProtocolVersion: 1, MessageID: "m", RequestID: "r", NodeID: "storage-1", Epoch: 1, MetadataRevision: 1,
		Code: CodeOK, Status: "OK", Key: ".", Value: []byte{}}
	for _, found := range []bool{true, false} {
		if !found {
			res.Code, res.Status, res.Value = CodeNotFound, "ERROR", nil
			res.Message = "Not Found"
		}
		raw, err := json.Marshal(res)
		if err != nil {
			t.Fatal(err)
		}
		var got Response
		if err := json.Unmarshal(raw, &got); err != nil || got.Validate(req, HTTPStatus(res.Code)) != nil {
			t.Fatal(err, string(raw))
		}
		for _, field := range []string{"partitionId", "commitIndex", "appliedIndex", "observedMutationSequence"} {
			bad := bytes.Replace(raw, []byte(`"`+field+`":0`), []byte(`"`+field+`":null`), 1)
			if err := json.Unmarshal(bad, &got); err == nil {
				t.Errorf("accepted %s", bad)
			}
		}
		for _, change := range []func(*Response){
			func(r *Response) { r.CommitIndex++ },
			func(r *Response) { r.MetadataRevision++ },
			func(r *Response) { r.MessageID = "other" },
			func(r *Response) { r.NodeID = "storage-2" },
			func(r *Response) { r.PartitionID++ },
			func(r *Response) { r.Key = "other" },
		} {
			bad := res
			change(&bad)
			if bad.Validate(req, HTTPStatus(res.Code)) == nil {
				t.Fatal(bad)
			}
		}
	}
	res.Value = []byte("private")
	if res.Validate(req, 404) == nil {
		t.Fatal("value in error")
	}
}

func TestValidateReplicationAck(t *testing.T) {
	id := OperationID{Epoch: 1, PartitionSequence: 5}
	req := Request{MessageType: ReplicationCommit, MessageID: "m", RequestID: "r", TargetNodeID: "storage-2", Epoch: 1, MetadataRevision: 1,
		OperationID: &id, OperationDigest: strings.Repeat("1", 64)}
	res := Response{ProtocolVersion: 1, MessageID: "m", RequestID: "r", NodeID: "storage-2", Epoch: 1, MetadataRevision: 1, Code: CodeCommitted,
		OperationID: &id, OperationDigest: req.OperationDigest, PreparedIndex: 5, CommitIndex: 5, AppliedIndex: 5, LogEnd: 200}
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	res.AppliedIndex--
	if res.Validate(req, 200) == nil {
		t.Fatal("counted COMMIT before APPLIED")
	}
	res.Code = CodeAlreadyCommitted
	if res.Validate(req, 200) == nil {
		t.Fatal("PREPARE response to COMMIT")
	}
	req.MessageType = ReplicationPrepare
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	res.OperationDigest = strings.Repeat("2", 64)
	if res.Validate(req, 200) == nil {
		t.Fatal("accepted unrelated digest")
	}
}

func TestMetadataResponse(t *testing.T) {
	req := Request{MessageType: MetadataLookup, TargetNodeID: "meta-1", RequestID: "dbctl", MessageID: "m",
		Bootstrap: &Bootstrap{Command: "BOOTSTRAP_CLUSTER", ClusterID: "cluster", ConfigurationDigest: strings.Repeat("a", 64)}}
	res := Response{ProtocolVersion: 1, RequestID: "dbctl", MessageID: "m", NodeID: "meta-1", LeaderID: "meta-1", MetadataRevision: 1,
		Code: CodeAlreadyBootstrapped, ClusterID: req.ClusterID, ConfigurationDigest: req.ConfigurationDigest}
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	req.Bootstrap = nil
	if res.Validate(req, 200) == nil {
		t.Fatal("accepted bootstrap ack instead of map")
	}
	res.Code, res.LeaderID, res.Retryable = CodeNotMetadataLeader, "meta-2", true
	if err := res.Validate(req, 307); err != nil {
		t.Fatal(err)
	}
	res.Retryable = false
	if res.Validate(req, 307) == nil {
		t.Fatal("accepted non-retryable redirect")
	}
}

func TestPublicCodes(t *testing.T) {
	for _, tc := range []struct {
		internal, public string
		status           int
	}{
		{"REPLICATION_STORAGE_IO", "STORAGE_IO", 500}, {"REPLICATION_CORRUPT", "STORAGE_IO", 500},
		{"PARTITION_RECOVERY_REQUIRED", "REPLICA_RECOVERING", 503}, {"PARTITION_NOT_READY", "PARTITION_UNAVAILABLE", 503},
		{"PARTITION_NOT_APPLIED", "PARTITION_NOT_APPLIED", 503}, {"NO_QUORUM", "NO_QUORUM", 503},
		{"NOT_PRIMARY", "NOT_PRIMARY", 409}, {"INVALID_DIGEST", "INVALID_DIGEST", 400}, {"NOT_FOUND", "NOT_FOUND", 404},
		{"DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED", 504}, {"PREPARED", "INTERNAL_ERROR", 500}, {"unknown", "INTERNAL_ERROR", 500},
	} {
		if public := PublicCode(tc.internal); public != tc.public || HTTPStatus(public) != tc.status {
			t.Errorf("got %s for %+v", public, tc)
		}
	}
}

func TestProgressIdentityAndIndices(t *testing.T) {
	id := OperationID{Epoch: 1, PartitionSequence: 1}
	req := Request{MessageType: ReplicationProgress, MessageID: "m", RequestID: "r", TargetNodeID: "storage-2", Epoch: 1, MetadataRevision: 1, OperationID: &id}
	res := Response{ProtocolVersion: 1, MessageID: "m", RequestID: "r", NodeID: "storage-2", Epoch: 1, MetadataRevision: 1, Code: CodeOK, LogEnd: 64}
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	res.PreparedIndex = 1
	if res.Validate(req, 200) == nil {
		t.Fatal("missing known operation")
	}
	res.OperationID, res.OperationDigest, res.OperationState = &id, strings.Repeat("b", 64), "PREPARED"
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	res.CommitIndex = 1
	if res.Validate(req, 200) == nil {
		t.Fatal("reported PREPARED after COMMIT")
	}
	res.OperationState = "COMMITTED"
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	res.AppliedIndex = 1
	if res.Validate(req, 200) == nil {
		t.Fatal("reported COMMITTED after APPLIED")
	}
	res.OperationState = "APPLIED"
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	bad := bytes.Replace(raw, []byte(`"operationId":{"partitionId":0,`), []byte(`"operationId":{`), 1)
	var decoded Response
	if json.Unmarshal(bad, &decoded) == nil {
		t.Fatal("missing operation partition was treated as zero")
	}
	res.OperationID = &OperationID{PartitionID: 1, Epoch: 1, PartitionSequence: 1}
	if res.Validate(req, 200) == nil {
		t.Fatal("wrong partition")
	}
}

func TestOpIDLogValue(t *testing.T) {
	id := OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 2}
	var absent *OperationID
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("event", "id", &id, "absent", absent)
	if !strings.Contains(buf.String(), `"id":"p13-e1-s2"`) || !strings.Contains(buf.String(), `"absent":null`) {
		t.Fatal(buf.String())
	}
}

func TestAuthorityAndMetadataAssignments(t *testing.T) {
	valid := Authority{MetadataRevision: 2, Epoch: 1, PrimaryNodeID: "storage-1", ReplicaIDs: []string{"storage-5", "storage-1", "storage-3"}}
	if !valid.Valid() {
		t.Fatal("valid primary need not be the first element")
	}
	for _, change := range []func(*Authority){
		func(a *Authority) { a.MetadataRevision = 0 },
		func(a *Authority) { a.Epoch = 0 },
		func(a *Authority) { a.PrimaryNodeID = "storage-2" },
		func(a *Authority) { a.ReplicaIDs = a.ReplicaIDs[:2] },
		func(a *Authority) { a.ReplicaIDs = []string{"storage-1", "storage-1", "storage-2"} },
		func(a *Authority) { a.ReplicaIDs = []string{"storage-1", "storage-6", "storage-2"} },
	} {
		a := valid
		change(&a)
		if a.Valid() {
			t.Fatalf("accepted %+v", a)
		}
	}
	req := Request{MessageType: MetadataLookup, TargetNodeID: "meta-1", RequestID: "r", MessageID: "m"}
	res := Response{ProtocolVersion: Version, MessageID: "m", RequestID: "r", NodeID: "meta-1", LeaderID: "meta-2",
		ClusterID: "dlsm-course", Code: CodeOK, MetadataRevision: 2, Consistency: "LINEARIZABLE", ConfigurationDigest: strings.Repeat("1", 64),
		PartitionCount: PartitionCount}
	for i := range PartitionCount {
		res.Partitions = append(res.Partitions, Assignment{PartitionID: uint32(i), ReplicaIDs: valid.ReplicaIDs, PrimaryID: valid.PrimaryNodeID, Epoch: 1, State: "ACTIVE"})
	}
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Response
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded.Validate(req, 200) != nil {
		t.Fatal(err)
	}
	bad := bytes.Replace(raw, []byte(`"partitions":[{"partitionId":0,`), []byte(`"partitions":[{`), 1)
	if json.Unmarshal(bad, &decoded) == nil {
		t.Fatal("missing ID for first assignment")
	}
	res.Partitions[1].PartitionID = 0
	if res.Validate(req, 200) == nil {
		t.Fatal("repeated partition ID")
	}
}

func TestSubscanPresenceAndEmptyValue(t *testing.T) {
	req := Request{MessageType: PartitionScan, MessageID: "m", RequestID: "r", TargetNodeID: "storage-1", Epoch: 1, MetadataRevision: 2, Start: ".", End: "z", Limit: 2}
	res := Response{ProtocolVersion: Version, MessageID: "m", RequestID: "r", NodeID: req.TargetNodeID, Epoch: 1, MetadataRevision: 2, Code: CodeOK,
		ScanResult: &ScanResult{Start: req.Start, End: req.End, Limit: req.Limit, Complete: true, Items: []ScanItem{}, ResultDigest: strings.Repeat("a", 64)}}
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	var got Response
	if err := json.Unmarshal(raw, &got); err != nil || got.Validate(req, 200) != nil {
		t.Fatal(err, string(raw))
	}
	for _, key := range []string{"count", "capturedCommitIndex", "capturedAppliedIndex"} {
		bad := bytes.Replace(raw, []byte(`"`+key+`":0,`), nil, 1)
		if json.Unmarshal(bad, &got) == nil {
			t.Fatalf("missing %s", key)
		}
	}
	res.Items = []ScanItem{{Key: "a", Value: Value{}}}
	res.Count = 1
	if err := res.Validate(req, 200); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*ScanResult){
		func(s *ScanResult) { s.Items = []ScanItem{{Key: "a"}} },
		func(s *ScanResult) { s.Start = "a" },
		func(s *ScanResult) { s.End = "x" },
		func(s *ScanResult) { s.Limit++ },
		func(s *ScanResult) { s.Complete = false },
		func(s *ScanResult) { s.CapturedCommitIndex++ },
		func(s *ScanResult) { s.Count++ },
		func(s *ScanResult) { s.ResultDigest = "bogus" },
	} {
		bad := res
		bad.ScanResult = new(*res.ScanResult)
		change(bad.ScanResult)
		if bad.Validate(req, 200) == nil {
			t.Fatalf("accepted %+v", bad.ScanResult)
		}
	}
}

func TestZeroReplicationProgressHasExplicitIndices(t *testing.T) {
	req := Request{MessageType: ReplicationProgress, RequestID: "r", MessageID: "m", TargetNodeID: "storage-2", Epoch: 1, MetadataRevision: 2}
	res := Response{ProtocolVersion: Version, MessageID: "m", RequestID: "r", NodeID: req.TargetNodeID, Epoch: 1, MetadataRevision: 2, Code: CodeOK}
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	var got Response
	if err := json.Unmarshal(raw, &got); err != nil || got.Validate(req, 200) != nil {
		t.Fatal(err, string(raw))
	}
	for _, key := range []string{"logEnd", "preparedIndex", "commitIndex", "appliedIndex"} {
		bad := bytes.Replace(raw, []byte(`"`+key+`":0,`), nil, 1)
		if json.Unmarshal(bad, &got) == nil {
			t.Fatalf("missing %s", key)
		}
	}
}
