package cp2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
)

func TestRecoveredPrefix(t *testing.T) {
	before, seq := convergedExample()
	after, _ := convergedExample()
	if err := recoveredPrefix(before, after, seq); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*harness.ReplicaStatus){
		"length":  func(r *harness.ReplicaStatus) { *r.LogEnd++ },
		"missing": func(r *harness.ReplicaStatus) { r.LogEnd = nil },
		"digest":  func(r *harness.ReplicaStatus) { r.LogDigest = strings.Repeat("a", 64) },
		"engine":  func(r *harness.ReplicaStatus) { r.LocalEngine.LastAccepted++; r.LocalEngine.LastDurable++ },
		"role":    func(r *harness.ReplicaStatus) { r.Role = "PRIMARY" },
		"prefix":  func(r *harness.ReplicaStatus) { r.Applied-- },
		"epoch":   func(r *harness.ReplicaStatus) { r.Epoch++ },
	} {
		after, _ := convergedExample()
		change(after[2].Replica(15))
		if recoveredPrefix(before, after, seq) == nil {
			t.Errorf("%s change accepted", name)
		}
	}
	before[3] = nil
	if recoveredPrefix(before, after, seq) == nil {
		t.Fatal("accepted incomplete checkpoint")
	}
}

func TestHostTransitions(t *testing.T) {
	dir := t.TempDir()
	f := fixture{host: hostTransitions(dir, harness.NewTrace("probe", 1, "unit"))}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for i, reply := range []string{"ok\n", "failed\n", "wrong\n", ""} {
		base := filepath.Join(dir, fmt.Sprint(i+1))
		if err := os.WriteFile(base+".reply", []byte(reply), 0600); err != nil {
			t.Fatal(err)
		}
		if err := f.transition(ctx, "restart"); (err == nil) != (i == 0) {
			t.Fatal(i, err)
		}
		data, err := os.ReadFile(base + ".request")
		if err != nil || string(data) != "restart\n" {
			t.Fatal(string(data), err)
		}
	}
	timeout, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	defer stop()
	if err := f.transition(timeout, "fresh"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	cancel()
	if err := f.transition(ctx, "fresh"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "6.request")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("cancelled action published")
	}
}

// HTTP contract test only. No Raft or scenario coverage is inferred.
func TestBootstrapBoundary(t *testing.T) {
	for _, mode := range []string{"success", "early", "revision", "second-commit", "wrong-redirect", "redirect-loop", "wrong-digest"} {
		t.Run(mode, func(t *testing.T) {
			c, err := harness.NewCase(harness.CaseConfig{CaseID: "probe", Seed: 1, RunID: "run", WorkRoot: t.TempDir(), ArtifactsRoot: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Cleanup(context.Background())
			f := fixture{env: scenarios.NewEnv(c, 1, scenarios.Params{}), evidence: scenarios.ClusterEvidence{Coverage: map[string]int{}}}
			f.record()
			var parts []map[string]any
			for i := range uint32(16) {
				parts = append(parts, map[string]any{"partitionId": i, "primaryId": replicas(i)[0], "replicaIds": replicas(i), "epoch": 1, "state": "ACTIVE"})
			}
			digest := strings.Repeat("b", 64)
			raw := map[string]any{"command": "BOOTSTRAP_CLUSTER", "configurationDigest": digest, "clusterId": "dlsm-course", "partitionCount": 16, "replicationFactor": 3, "writeQuorum": 2, "storageNodeIds": []string{storage(0), storage(1), storage(2), storage(3), storage(4)}, "partitions": parts}
			path := filepath.Join(t.TempDir(), "command.json")
			if err := harness.WriteJSONFile(path, raw); err != nil {
				t.Fatal(err)
			}
			cmd, err := harness.ReadBootstrap(path)
			if err != nil {
				t.Fatal(err)
			}
			var triggered, released atomic.Bool
			var reads, posts atomic.Int32
			gate := make(chan struct{})
			for i := range f.meta {
				name := fmt.Sprintf("meta-%d", i+1)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					if strings.HasPrefix(r.URL.Path, "/admin/") {
						st := harness.TokenStatus{Name: bootstrapPause, Token: "probe.1.0", Action: "PAUSE", State: "ARMED", PauseTimeouts: new(int64), PausedOperations: new(int)}
						if i == 1 && triggered.Load() {
							st.State = "TRIGGERED"
							st.TriggerCount = 1
							st.Hits = 1
							*st.PausedOperations = 1
							if strings.HasSuffix(r.URL.Path, "/release") && released.CompareAndSwap(false, true) {
								close(gate)
							}
							if released.Load() {
								st.State = "RELEASED"
								*st.PausedOperations = 0
							}
						}
						json.NewEncoder(w).Encode(st)
						return
					}
					var req harness.PeerEvidence
					if json.NewDecoder(r.Body).Decode(&req) != nil || req.TargetNodeID != name || req.RemainingTimeoutMs < 1 {
						t.Error("invalid metadata request")
						w.WriteHeader(400)
						return
					}
					body := map[string]any{"protocolVersion": 1, "nodeId": name, "requestId": req.RequestID, "messageId": req.MessageID, "partitionId": 0, "epoch": 0, "metadataRevision": 1, "clusterId": "dlsm-course", "configurationDigest": digest, "leaderId": "meta-2", "code": "OK"}
					if i == 0 || mode == "redirect-loop" {
						dest := "meta-2"
						if i == 1 {
							dest = "meta-3"
						}
						body["code"] = "NOT_METADATA_LEADER"
						body["retryable"] = true
						body["leaderId"] = dest
						if mode == "wrong-redirect" {
							dest = "meta-3"
						}
						w.Header().Set("Location", "http://"+dest+":8081"+r.URL.RequestURI())
						w.WriteHeader(307)
					} else if r.Method == "POST" {
						if posts.Add(1) == 1 {
							body["code"] = "BOOTSTRAPPED"
							if req.RequestID != "probe.1.0" || req.MessageID != "probe.1.0.m1" {
								t.Error("redirect changed request or reused message")
							}
							if mode != "early" {
								triggered.Store(true)
								select {
								case <-gate:
								case <-r.Context().Done():
									return
								}
							}
						} else if mode != "second-commit" {
							body["code"] = "ALREADY_BOOTSTRAPPED"
						}
					} else {
						reads.Add(1)
						body["partitions"] = parts
						body["partitionCount"] = 16
						body["consistency"] = "LINEARIZABLE"
						if mode == "revision" {
							body["metadataRevision"] = 2
						}
						if mode == "wrong-digest" {
							body["configurationDigest"] = strings.Repeat("a", 64)
						}
					}
					json.NewEncoder(w).Encode(body)
				}))
				defer server.Close()
				f.meta[i] = harness.NewClusterClient(harness.ClusterEndpoints{NodeID: name, AdminURL: server.URL, PeerURL: server.URL}, c.Trace, c.IDs, "cluster")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err = f.bootstrapBoundary(ctx, cmd)
			if mode == "success" {
				if err := linkEvidence(f.boundaries, c.Trace.Events(), f.evidence.Coverage); err != nil || len(f.boundaries) != 1 || f.boundaries[0].Release == nil {
					t.Fatal(err)
				}
				if err != nil || !released.Load() || reads.Load() != 3 || posts.Load() != 2 {
					t.Fatal(err, reads.Load(), posts.Load())
				}
			} else if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("wrong result", err)
			}
		})
	}
}

func TestEvidenceRejectsMissingOrUnrelatedDelivery(t *testing.T) {
	digest := strings.Repeat("a", 64)
	op := harness.OperationID{PartitionID: 2, Epoch: 1, PartitionSequence: 9}
	b := boundary{Node: "storage-3", Token: "net", Requirement: "DROP_RESPONSE", ModelDigest: digest, Operation: &op, Status: "status-004.json"}
	hit := harness.NetworkStatus{Token: b.Token, LastMessageID: "m1", LastRequestID: "req", LastTargetNodeID: "storage-4", TriggerCount: 1,
		NetworkRule: harness.NetworkRule{Action: "DROP_RESPONSE", SourceNodeID: b.Node, TargetNodeID: "storage-4"}, LastOperationID: &op, LastOperationDigest: digest}
	retry := hit
	retry.Token, retry.LastMessageID = "net.retry", "m2"
	event := func(h *harness.NetworkStatus) harness.Event {
		return harness.Event{Kind: harness.EventNetworkEvident, Network: &harness.NetworkEvent{NodeID: b.Node, Token: h.Token, Status: h}}
	}
	check := func(want bool, events ...harness.Event) {
		t.Helper()
		counts := map[string]int{b.Requirement: 1}
		rows := []boundary{b}
		err := linkEvidence(rows, events, counts)
		if (err == nil) != want || (counts[b.Requirement] == 1) != want || (rows[0].Oracle == "PASSED") != want {
			t.Fatal(err, rows, counts)
		}
	}
	check(true, event(&hit), event(&retry))
	check(false, event(&hit))
	retry.LastMessageID = hit.LastMessageID
	check(false, event(&hit), event(&retry))
	retry.LastMessageID, retry.LastRequestID = "m2", "changed"
	check(false, event(&hit), event(&retry))
}
