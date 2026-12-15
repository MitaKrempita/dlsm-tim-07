package httpapi

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/stats"
)

func TestClusterAdminReplicationStatus(t *testing.T) {
	next := uint64(43)
	node := ClusterStatus{
		NodeID: "storage-4", Lifecycle: LifecycleReady, ClusterID: "dlsm-course", MetadataRevision: 1,
		Partitions: []ReplicaStatus{
			{PartitionID: 13, Role: "PRIMARY", Epoch: 1, State: "CONVERGING", NextPartitionSequence: &next,
				ReplicaIDs: []string{"storage-4", "storage-5", "storage-1"}, PreparedIndex: 42, CommitIndex: 42, AppliedIndex: 42,
				PeerProgress: []PeerProgress{{NodeID: "storage-5", AppliedIndex: 41}, {NodeID: "storage-1", AppliedIndex: 42}}},
			{PartitionID: 2, Role: "BACKUP", Epoch: 1, State: "BACKUP_READY"},
		},
	}
	reg := failpoint.New(failpoint.Options{TestMode: true, NodeID: node.NodeID})
	counts := new(stats.ClusterCounters)
	counts.Inc(stats.RoutesForwarded)
	c := &ClusterAdmin{Status: func() ClusterStatus { return node }, Stats: counts}
	h := NewAdmin(AdminConfig{Cluster: c, TestMode: true, Failpoints: reg})
	get := func(path string) adminResponse {
		t.Helper()
		r := checkAdmin(t, serveAdmin(h, http.MethodGet, path, "", nil))
		r.wantOK(t)
		return r
	}
	get(healthReadyPath)
	status := get(nodeStatusPath)
	if status.str("nodeRole") != "STORAGE" || status.str("nodeId") != "storage-4" || status.body["standaloneStorage"] != nil {
		t.Fatalf("node status %s", status.raw)
	}
	var got struct {
		ClusterStatus
		Stats stats.ClusterSnapshot `json:"stats"`
	}
	status = get(replicationStatusPath)
	if err := json.Unmarshal(status.raw, &got); err != nil || len(got.Partitions) != 2 || got.Stats.RoutesForwarded != 1 {
		t.Fatalf("replication status %s, %v", status.raw, err)
	}
	backup, primary := got.Partitions[0], got.Partitions[1]
	if backup.PartitionID != 2 || backup.NextPartitionSequence != nil || backup.PeerProgress != nil || !backup.Ready ||
		primary.PartitionID != 13 || primary.NextPartitionSequence == nil || *primary.NextPartitionSequence != 43 || !primary.Ready ||
		!slices.Equal(primary.ReplicaIDs, node.Partitions[0].ReplicaIDs) || len(primary.PeerProgress) != 2 || primary.PeerProgress[0].NodeID != "storage-1" {
		t.Fatalf("incorrect partitions: %s", status.raw)
	}
	if node.Partitions[0].PartitionID != 13 || node.Partitions[0].PeerProgress[0].NodeID != "storage-5" {
		t.Fatal("sorting modified the published snapshot")
	}
	node.Partitions[1].State = "RECOVERY_REQUIRED"
	status = get(replicationStatusPath + "/13")
	if err := json.Unmarshal(status.raw, &got); err != nil || len(got.Partitions) != 1 || got.Partitions[0].PartitionID != 13 || got.Lifecycle != "DEGRADED" {
		t.Fatalf("filtered status hid unavailable replica: %s", status.raw)
	}
	get(healthLivePath)
	if r := serveAdmin(h, http.MethodGet, healthReadyPath, "", nil); r.Code != 503 {
		t.Fatalf("readiness %d: %s", r.Code, r.Body)
	}
	for _, tc := range []struct {
		partition string
		code      string
		status    int
	}{
		{"16", "INVALID_PARTITION", 400}, {"2/3", "INVALID_PARTITION", 400}, {"", "INVALID_PARTITION", 400}, {"0", "NOT_REPLICA", 409},
	} {
		r := serveAdmin(h, http.MethodGet, replicationStatusPath+"/"+tc.partition, "", nil)
		var problem struct {
			Code, NodeID, RequestID string
			PartitionID             *uint32
		}
		if err := json.Unmarshal(r.Body.Bytes(), &problem); err != nil || r.Code != tc.status || problem.Code != tc.code ||
			problem.NodeID != node.NodeID || problem.RequestID != r.Header().Get("X-Request-Id") ||
			(tc.partition == "0" && (problem.PartitionID == nil || *problem.PartitionID != 0)) {
			t.Fatalf("partition %q: HTTP %d %s", tc.partition, r.Code, r.Body)
		}
	}
}

func TestClusterAdminControls(t *testing.T) {
	fp := failpoint.New(failpoint.Options{TestMode: true, NodeID: "storage-4"})
	counts := new(stats.ClusterCounters)
	counts.Inc(stats.ReplicationPrepareSent)
	c := &ClusterAdmin{Status: func() ClusterStatus { return ClusterStatus{NodeID: "storage-4", Lifecycle: LifecycleReady} }, Stats: counts}
	h := NewAdmin(AdminConfig{Cluster: c, TestMode: true, Failpoints: fp})
	status := checkAdmin(t, serveAdmin(h, http.MethodGet, failpointsPrefix+catalogSegment, "", nil))
	var catalog failpoint.CatalogResponse
	if err := json.Unmarshal(status.raw, &catalog); err != nil || len(catalog.Failpoints) != 38 {
		t.Fatalf("cluster catalog: %s", status.raw)
	}
	body := `{"name":"routing.after-map-snapshot.before-forward","action":"RETURN_ERROR","filters":{"nodeId":"storage-4"}}`
	checkAdmin(t, serveAdmin(h, http.MethodPut, failpointsPrefix+"route", body, nil)).wantOK(t)
	if err := fp.Hit(t.Context(), failpoint.RoutingBeforeForward); err == nil {
		t.Fatal("expected injected error")
	}
	disabled := NewAdmin(AdminConfig{Cluster: c})
	for _, r := range []struct {
		handler      http.Handler
		method, body string
	}{
		{disabled, http.MethodPost, ""}, {h, http.MethodGet, ""}, {h, http.MethodPost, "[]"},
	} {
		if rec := serveAdmin(r.handler, r.method, replicationResetPath, r.body, nil); rec.Code != 400 {
			t.Fatalf("invalid reset HTTP %d: %s", rec.Code, rec.Body)
		}
	}
	if got := counts.Snapshot(); got.ResetEpoch != 0 || got.ReplicationPrepareSent != 1 {
		t.Fatalf("rejected request changed counters: %+v", got)
	}
	res := checkAdmin(t, serveAdmin(h, http.MethodPost, replicationResetPath, "{}", nil))
	res.wantOK(t)
	if string(res.body["resetEpoch"]) != "1" || counts.Snapshot() != (stats.ClusterSnapshot{ResetEpoch: 1}) || fp.Get("route").TriggerCount != 1 {
		t.Fatalf("invalid reset: %s; counters %+v, token %+v", res.raw, counts.Snapshot(), fp.Get("route"))
	}
	standalone := newAdminHarness(t, true)
	standalone.do(http.MethodPost, replicationResetPath, "", nil).wantError(t, 400, "INVALID_REQUEST")
}

func TestStorageMetadataIsOnlyALocalSnapshot(t *testing.T) {
	node := ClusterStatus{NodeID: "storage-2", ClusterID: "dlsm-course", MetadataRevision: 1, ConfigurationDigest: strings.Repeat("a", 64)}
	h := NewAdmin(AdminConfig{Cluster: &ClusterAdmin{Status: func() ClusterStatus { return node }, Stats: new(stats.ClusterCounters)}})
	unavailable := func() {
		t.Helper()
		r := serveAdmin(h, http.MethodGet, metadataPath, "", nil)
		var body struct {
			Code, NodeID string
			PartitionID  *uint32
		}
		if r.Code != 503 || json.Unmarshal(r.Body.Bytes(), &body) != nil || body.Code != protocol.CodeMetadataUnavailable || body.NodeID != node.NodeID || body.PartitionID != nil {
			t.Fatalf("expected metadata unavailable: %d %s", r.Code, r.Body)
		}
	}
	unavailable()
	for i := range uint32(protocol.PartitionCount) {
		node.Assignments = append(node.Assignments, protocol.Assignment{PartitionID: i, Epoch: 1, PrimaryID: "storage-4", ReplicaIDs: []string{"storage-4", "storage-5", "storage-1"}, State: "ACTIVE"})
	}
	r := checkAdmin(t, serveAdmin(h, http.MethodGet, metadataPath, "", nil))
	r.wantOK(t)
	var partitions []protocol.Assignment
	if r.str("consistency") != "LOCAL" || json.Unmarshal(r.body["partitions"], &partitions) != nil || len(partitions) != 16 || partitions[0].PrimaryID != "storage-4" {
		t.Fatalf("incorrect diagnostic map: %s", r.raw)
	}
	node.Assignments[3].PartitionID = 2
	unavailable()
}
