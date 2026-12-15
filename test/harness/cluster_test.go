package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/httpapi"
	"dlsm/internal/protocol"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

func clusterTestClient(t *testing.T, ep ClusterEndpoints) *Client {
	t.Helper()
	ids, err := NewRequestIDs("CP2-RTE-002", 42)
	if err != nil {
		t.Fatal(err)
	}
	return NewClusterClient(ep, NewTrace("CP2-RTE-002", 42, "test"), ids, "main")
}

func TestClusterPublicChecks(t *testing.T) {
	var observations [16]PartitionEpoch
	for i := range observations {
		observations[i] = PartitionEpoch{PartitionID: int64(i), Epoch: 1}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		id := r.Header.Get("X-Request-Id")
		switch r.URL.Path {
		case "/v1/scan":
			seen := observations
			if r.URL.Query().Get("limit") == "2" {
				seen[15] = seen[0]
			}
			body, _ := json.Marshal(seen)
			fmt.Fprintf(w, `{"requestId":%q,"status":"OK","items":[],"count":0,"observedPartitions":%s}`, id, body)
		case "/v1/kv/alpha":
			fmt.Fprintf(w, `{"requestId":%q,"status":"OK","key":"alpha","value":"","partitionId":13,"epoch":1}`, id)
		case "/v1/kv/bad":
			fmt.Fprintf(w, `{"requestId":%q,"status":"OK","key":"bad","value":"","partitionId":0,"epoch":0}`, id)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, `{"requestId":%q,"status":"ERROR","code":"NO_QUORUM","message":"failed","retryable":true}`, id)
		}
	}))
	defer server.Close()
	client := clusterTestClient(t, ClusterEndpoints{NodeID: "storage-1", PublicURL: server.URL})
	if res := client.Get(t.Context(), "alpha"); res.Expect(200, "") != nil || !res.Found || res.Value == nil {
		t.Fatal(res)
	}
	if res := client.Get(t.Context(), "bad"); res.CheckErr == nil {
		t.Error("accepted standalone epoch")
	}
	if err := client.Put(t.Context(), "other", nil).Expect(503, "NO_QUORUM"); err != nil {
		t.Fatal(err)
	}
	if err := client.Scan(t.Context(), "a", "z", 1).Expect(200, ""); err != nil {
		t.Fatal(err)
	}
	if res := client.Scan(t.Context(), "a", "z", 2); res.CheckErr == nil {
		t.Error("accepted duplicate partition")
	}
}

func TestClusterNetworkEvidence(t *testing.T) {
	const node = "storage-1"
	engine := httpapi.NewPendingEngine(node)
	rules := &transport.Rules{}
	admin := httptest.NewServer(httpapi.NewAdmin(httpapi.AdminConfig{
		Status: engine, Maintenance: engine, Stats: stats.New(), TestMode: true,
		Failpoints: failpoint.New(failpoint.Options{TestMode: true}), NetworkRules: rules,
	}))
	defer admin.Close()
	client := clusterTestClient(t, ClusterEndpoints{NodeID: node, AdminURL: admin.URL})
	ctx := t.Context()
	rule := NetworkRule{Action: "REJECT", MessageType: "ROUTED_GET", PartitionID: new(uint32(0))}
	if _, err := client.ArmNetworkRule(ctx, "test", rule); err != nil {
		t.Fatal(err)
	}
	peer := transport.New(map[string]string{"storage-2": "http://storage-2:8081"}, rules)
	_, err := peer.Do(ctx, protocol.Request{RequestID: "g", SourceNodeID: node, TargetNodeID: "storage-2", MessageType: protocol.RoutedGet})
	if !errors.Is(err, transport.ErrRejected) {
		t.Fatal(err)
	}
	evidence, err := WaitNetworkRule(ctx, client, "test", 1)
	if err != nil || evidence.LastMessageID == "" || evidence.TriggerCount != 1 {
		t.Fatal(evidence, err)
	}
	events := client.trace.Events()
	last := events[len(events)-1]
	if last.Kind != EventNetworkEvident || last.Network.NodeID != node || last.Network.Status.LastMessageID != evidence.LastMessageID {
		t.Fatal(last)
	}
	if _, err := client.DeleteNetworkRule(ctx, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := WaitNetworkRule(ctx, client, "test", 1); err == nil {
		t.Error("UNKNOWN is not a trigger")
	}
	if _, err := client.DeleteAllNetworkRules(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestClusterPeerTrace(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var msg PeerEvidence
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Error(err)
		}
		fmt.Fprintf(w, `{"protocolVersion":1,"nodeId":"storage-1","partitionId":0,"epoch":1,"metadataRevision":1,"messageId":%q,"requestId":"r","code":"COMMITTED","operationId":{"partitionId":0,"epoch":1,"partitionSequence":1},"operationDigest":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","quorumReplicaIds":["storage-1","storage-3"],"commitIndex":1,"appliedIndex":1}`, msg.MessageID)
	}))
	defer server.Close()
	client := clusterTestClient(t, ClusterEndpoints{NodeID: "storage-1", PeerURL: server.URL})
	for i := range 2 {
		body := fmt.Sprintf(`{"protocolVersion":1,"requestId":"r","messageId":"m%d","sourceNodeId":"storage-2","targetNodeId":"storage-1","partitionId":0,"epoch":1,"metadataRevision":1,"messageType":"ROUTED_MUTATION","value":"secret"}`, i)
		res := client.Call(t.Context(), Request{Port: PeerPort, Method: "POST", Path: "/internal/v1/partitions/0/mutations", Body: []byte(body), RequestID: "r"})
		if err := res.Expect(200, "COMMITTED"); err != nil {
			t.Fatal(err)
		}
	}
	events := client.trace.Events()
	last := events[len(events)-1].HTTP
	if last.NodeID != "storage-1" || last.Peer.MessageID != "m1" || last.Peer.OperationID.PartitionSequence != 1 {
		t.Fatal(last)
	}
	data, err := json.Marshal(events)
	if err != nil || bytes.Contains(data, []byte("secret")) {
		t.Fatal("trace leaked payload", err)
	}
}

func TestReplicationAdminClient(t *testing.T) {
	const node = "storage-1"
	stats := new(stats.ClusterCounters)
	s := httpapi.ClusterStatus{NodeID: node, Lifecycle: "READY", ClusterID: "course", MetadataRevision: 1,
		ConfigurationDigest: fmt.Sprintf("%064x", 23), Partitions: []httpapi.ReplicaStatus{
			{PartitionID: 0, Role: "PRIMARY", Epoch: 1, State: "PRIMARY_READY", NextPartitionSequence: new(uint64(1)), ReplicaIDs: []string{node, "storage-2", "storage-3"}},
		}}
	admin := httptest.NewServer(httpapi.NewAdmin(httpapi.AdminConfig{Cluster: &httpapi.ClusterAdmin{
		Status: func() httpapi.ClusterStatus { return s }, Stats: stats}, TestMode: true, Failpoints: failpoint.New(failpoint.Options{TestMode: true})}))
	defer admin.Close()
	c := clusterTestClient(t, ClusterEndpoints{NodeID: node, AdminURL: admin.URL})
	epoch, err := c.ResetReplicationStats(t.Context())
	if err != nil || epoch != 1 {
		t.Fatalf("epoch %d %v", epoch, err)
	}
	got, err := c.ReplicationStatus(t.Context())
	if err != nil || got.Stats["resetEpoch"] != epoch || got.Replica(0) == nil {
		t.Fatal(got, err)
	}
	if err := WaitConverged(t.Context(), c, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := WaitConverged(t.Context(), c, 1, 0); err == nil {
		t.Fatal("accepted unassigned replica")
	}
	delete(got.Stats, "distributedScansFailed")
	if err := got.validate(node); err == nil {
		t.Fatal("treated missing counter as zero")
	}
	for _, invalid := range []string{
		`{"preparedIndex":0,"commitIndex":0,"appliedIndex":0,"localEngine":{"lastAcceptedSequence":0,"lastDurableSequence":0}}`,
		`{"partitionId":0,"preparedIndex":0,"commitIndex":0,"localEngine":{"lastAcceptedSequence":0,"lastDurableSequence":0}}`,
		`{"partitionId":0,"preparedIndex":0,"commitIndex":0,"appliedIndex":0,"localEngine":{}}`,
	} {
		if json.Unmarshal([]byte(invalid), &ReplicaStatus{}) == nil {
			t.Fatalf("accepted %s", invalid)
		}
	}
}

func TestPeerProgressRequiresAllIndices(t *testing.T) {
	var peer PeerProgress
	if err := json.Unmarshal([]byte(`{"nodeId":"storage-2","preparedIndex":0,"commitIndex":0,"appliedIndex":0}`), &peer); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{
		`{"nodeId":"storage-2","preparedIndex":0,"commitIndex":0}`,
		`{"nodeId":"storage-2","preparedIndex":null,"commitIndex":0,"appliedIndex":0}`,
		`{"nodeId":"storage-2","preparedIndex":0,"appliedIndex":0}`,
	} {
		if json.Unmarshal([]byte(raw), &peer) == nil {
			t.Fatalf("accepted incomplete peer progress: %s", raw)
		}
	}
}

func TestPeerEvidenceChecks(t *testing.T) {
	op := OperationID{PartitionID: 0, Epoch: 1, PartitionSequence: 1}
	proof := PeerEvidence{PartitionID: &op.PartitionID, Epoch: &op.Epoch, OperationID: &op, OperationState: "APPLIED",
		QuorumReplicaIDs: []string{"storage-1", "storage-2"}, OperationDigest: fmt.Sprintf("%064x", 42),
		PreparedIndex: new(uint64(1)), CommitIndex: new(uint64(1)), AppliedIndex: new(uint64(1))}
	if !proof.validMutation("storage-1") || !proof.validProgress(&op) || !proof.validAck("REPLICATION_COMMIT", "ALREADY_APPLIED") {
		t.Fatal("rejected valid evidence")
	}
	for _, nodes := range [][]string{{"storage-1"}, {"storage-1", "storage-1"}, {"storage-1", "storage-4"}, {"storage-2", "storage-3"}} {
		bad := proof
		bad.QuorumReplicaIDs = nodes
		if bad.validMutation("storage-1") {
			t.Fatal("accepted invalid quorum", nodes)
		}
	}
	proof.AppliedIndex = new(uint64(0))
	if proof.validProgress(&op) || proof.validMutation("storage-1") || proof.validAck("REPLICATION_COMMIT", "COMMITTED") {
		t.Fatal("accepted missing APPLIED")
	}
}

// A deterministic hit is evidence of a delay, not an actual outgoing RPC.
func TestDelayedCommitExpiresBeforeSend(t *testing.T) {
	rules := new(transport.Rules)
	if _, err := rules.Put("delay", []byte(`{"action":"DELAY_REQUEST","delayMs":30000,"messageType":"REPLICATION_COMMIT"}`)); err != nil {
		t.Fatal(err)
	}
	peer := transport.New(map[string]string{"storage-2": "http://storage-2:8081"}, rules)
	peer.Counters = new(stats.ClusterCounters)
	_, err := peer.Do(t.Context(), protocol.Request{ProtocolVersion: 1, SourceNodeID: "storage-1", TargetNodeID: "storage-2",
		RequestID: "deadline", Epoch: 1, MetadataRevision: 1, MessageType: protocol.ReplicationCommit, RemainingTimeoutMs: 100,
		OperationID: &protocol.OperationID{Epoch: 1, PartitionSequence: 1}, OperationDigest: fmt.Sprintf("%064x", 1)})
	if !errors.Is(err, context.DeadlineExceeded) || rules.Get("delay").TriggerCount != 1 || peer.Counters.Snapshot().ReplicationCommitSent != 0 {
		t.Fatal(err, peer.Counters.Snapshot())
	}
}

func TestJournalEvidenceRequiresExplicitZeroes(t *testing.T) {
	const data = `{"offset":0,"length":92,"recordType":"PREPARE","operationId":{"partitionId":0,"epoch":1,"partitionSequence":1},"operationDigest":"digest","bytesWritten":0,"forced":false}`
	var record JournalRecord
	if err := json.Unmarshal([]byte(data), &record); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"offset", "bytesWritten", "forced", "operationId"} {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal([]byte(data), &fields); err != nil {
			t.Fatal(err)
		}
		delete(fields, name)
		b, _ := json.Marshal(fields)
		if json.Unmarshal(b, &record) == nil {
			t.Fatalf("accepted missing %s", name)
		}
	}
}

func TestReleasePauseRequiresEvidence(t *testing.T) {
	hit := TokenStatus{Token: "pause", Name: "hook", Action: ActionPause, State: TokenTriggered, TriggerCount: 1,
		PausedOperations: new(1), PauseTimeouts: new(int64(0))}
	for _, mode := range []string{"timeout", "missing", "wrong-token", "still-paused"} {
		t.Run(mode, func(t *testing.T) {
			release := hit
			release.State, release.PausedOperations = TokenExhausted, new(0)
			switch mode {
			case "timeout":
				release.PauseTimeouts = new(int64(1))
			case "missing":
				release.PauseTimeouts = nil
			case "wrong-token":
				release.Token = "other"
			case "still-paused":
				release.State, release.PausedOperations = TokenTriggered, new(1)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(release)
			}))
			defer server.Close()
			client := clusterTestClient(t, ClusterEndpoints{NodeID: "storage-1", AdminURL: server.URL})
			if err := client.ReleasePause(t.Context(), hit); err == nil {
				t.Fatalf("accepted %s", mode)
			}
		})
	}
}

func TestMetadataEvidence(t *testing.T) {
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	req := Request{Method: "GET", Path: "/internal/v1/metadata/map?consistency=linearizable"}
	m := metadataReply{ClusterID: "dlsm-course", ConfigurationDigest: digest, MetadataRevision: 1,
		LeaderID: "meta-2", Consistency: "LINEARIZABLE", PartitionCount: 16}
	for i := range 16 {
		p := metadataPartition{PartitionID: new(uint32(i)), State: "ACTIVE", Epoch: 1}
		for j := range 3 {
			p.ReplicaIDs = append(p.ReplicaIDs, fmt.Sprintf("storage-%d", (i+j)%5+1))
		}
		p.PrimaryID = p.ReplicaIDs[0]
		m.Partitions = append(m.Partitions, p)
	}
	check := func(code string, valid bool) {
		t.Helper()
		body, _ := json.Marshal(m)
		err := checkMetadataReply(req, &Result{Body: body, Envelope: Envelope{Code: code}})
		if (err == nil) != valid {
			t.Fatalf("%s valid=%v: %v", code, valid, err)
		}
	}
	check("OK", true)
	m.Partitions[0].PartitionID = nil
	check("OK", false)
	m.Partitions[0].PartitionID = new(uint32(0))
	m.Partitions[15].ReplicaIDs[2] = "storage-2"
	check("OK", false)
	m.Partitions[15].ReplicaIDs[2] = "storage-3"
	m.Consistency = "LOCAL"
	check("OK", false)
	m.Partitions = nil
	req = Request{Method: "POST", Path: "/internal/v1/metadata/bootstrap",
		Body: []byte(`{"clusterId":"dlsm-course","configurationDigest":"` + digest + `"}`)}
	check("ALREADY_BOOTSTRAPPED", true)
	m.MetadataRevision++
	check("ALREADY_BOOTSTRAPPED", false)
	m.MetadataRevision = 1
	m.ConfigurationDigest = digest[1:] + "0"
	check("BOOTSTRAPPED", false)
}

func TestReadBootstrapRejectsInvalidCommand(t *testing.T) {
	cmd := BootstrapCommand{Command: "BOOTSTRAP_CLUSTER", ClusterID: "dlsm-course", ConfigurationDigest: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", PartitionCount: 16, ReplicationFactor: 3, WriteQuorum: 2, StorageNodeIDs: []string{"storage-1", "storage-2", "storage-3", "storage-4", "storage-5"}}
	for i := range 16 {
		p := metadataPartition{PartitionID: new(uint32(i)), PrimaryID: cmd.StorageNodeIDs[i%5], Epoch: 1, State: "ACTIVE"}
		for j := range 3 {
			p.ReplicaIDs = append(p.ReplicaIDs, cmd.StorageNodeIDs[(i+j)%5])
		}
		cmd.Partitions = append(cmd.Partitions, p)
	}
	path := t.TempDir() + "/command.json"
	check := func(want bool) {
		t.Helper()
		if err := WriteJSONFile(path, cmd); err != nil {
			t.Fatal(err)
		}
		_, err := ReadBootstrap(path)
		if (err == nil) != want {
			t.Fatal(want, err)
		}
	}
	check(true)
	cmd.WriteQuorum = 1
	check(false)
	cmd.WriteQuorum = 2
	cmd.Partitions[0].PartitionID = nil
	check(false)
	cmd.Partitions[0].PartitionID = new(uint32)
	cmd.Partitions[13].ReplicaIDs[1] = "storage-4"
	check(false)
	cmd.Partitions[13].ReplicaIDs[1] = "storage-5"
	cmd.ConfigurationDigest = ""
	check(false)
	var empty [3]*Client
	if _, err := MetadataCall(t.Context(), empty, 0, "request", nil); err == nil {
		t.Fatal("accepted missing client")
	}
	if WaitMetadataLive(t.Context(), empty) == nil || VerifyMap(nil, &cmd) == nil {
		t.Fatal("missing metadata evidence accepted")
	}
}
