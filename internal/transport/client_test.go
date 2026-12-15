package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

func get() protocol.Request {
	return protocol.Request{ProtocolVersion: 1, SourceNodeID: "storage-2", TargetNodeID: "storage-4", RequestID: "get-1",
		PartitionID: 0, Epoch: 1, MetadataRevision: 1, RouteHop: 1, Key: "..", MessageType: protocol.RoutedGet}
}

func reply(msg protocol.Request) protocol.Response {
	return protocol.Response{ProtocolVersion: 1, Code: protocol.CodeOK, Status: "OK", RequestID: msg.RequestID, MessageID: msg.MessageID,
		NodeID: msg.TargetNodeID, MetadataRevision: msg.MetadataRevision, PartitionID: msg.PartitionID, Epoch: msg.Epoch, Key: msg.Key, Value: []byte("test")}
}

func setup(t *testing.T, rules *Rules, handler func(http.ResponseWriter, protocol.Request)) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg protocol.Request
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Error(err)
			return
		}
		method, path := msg.Endpoint()
		if r.Method != method || r.URL.RequestURI() != path || msg.MessageID == "" || msg.RequestID != r.Header.Get("X-Request-Id") || msg.RemainingTimeoutMs < 1 || msg.RemainingTimeoutMs > 10000 {
			t.Error("incorrect wire request", r.Method, r.URL, msg)
		}
		w.Header().Set("Content-Type", "application/json")
		handler(w, msg)
	}))
	t.Cleanup(server.Close)
	return New(map[string]string{"storage-4": server.URL}, rules)
}

func arm(t *testing.T, rules *Rules, body string) {
	t.Helper()
	if _, err := rules.Put("test", []byte(body)); err != nil {
		t.Fatal(err)
	}
}

func TestDirectedActions(t *testing.T) {
	for _, tc := range []struct {
		action     Action
		wantErr    error
		deliveries int32
	}{
		{Reject, ErrRejected, 0}, {DropRequest, ErrRequestDropped, 0}, {DropResponse, ErrResponseDropped, 1}, {DuplicateRequest, nil, 2},
	} {
		t.Run(string(tc.action), func(t *testing.T) {
			var rules Rules
			arm(t, &rules, fmt.Sprintf(`{"peerId":"storage-4","messageType":"ROUTED_GET","action":"%s","afterHits":1,"maxTriggers":1,"delayMs":0}`, tc.action))
			var count atomic.Int32
			var seen sync.Map
			client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
				if _, exists := seen.LoadOrStore(msg.MessageID, true); exists {
					t.Error("reused message ID")
				}
				count.Add(1)
				if msg.Key != ".." || msg.RequestID != "get-1" {
					t.Error("wrong payload")
				}
				json.NewEncoder(w).Encode(reply(msg))
			})
			for i := range 3 {
				res, err := client.Do(t.Context(), get())
				if i == 1 && tc.wantErr != nil {
					if !errors.Is(err, tc.wantErr) || res.Code != "" {
						t.Fatal(res, err)
					}
				} else if err != nil || string(res.Value) != "test" {
					t.Fatal(res, err)
				}
			}
			st := rules.Get("test")
			if count.Load() != 2+tc.deliveries || st.Hits != 3 || st.TriggerCount != 1 || st.State != "EXHAUSTED" || st.LastMessageID == "" {
				t.Fatal(count.Load(), st)
			}
			if _, arrived := seen.Load(st.LastMessageID); arrived != (tc.deliveries > 0) {
				t.Error("incorrect delivery evidence")
			}
		})
	}
}

func TestDelayConsumesBudget(t *testing.T) {
	for _, action := range []Action{DelayRequest, DelayResponse} {
		t.Run(string(action), func(t *testing.T) {
			var rules Rules
			arm(t, &rules, fmt.Sprintf(`{"action":"%s","delayMs":30000}`, action))
			var count atomic.Int32
			client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
				count.Add(1)
				json.NewEncoder(w).Encode(reply(msg))
			})
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			res, err := client.Do(ctx, get())
			if !errors.Is(err, context.DeadlineExceeded) || res.Code != "" || rules.Get("test").TriggerCount != 1 {
				t.Fatal(err, res)
			}
			if (action == DelayRequest && count.Load() != 0) || (action == DelayResponse && count.Load() != 1) {
				t.Fatal(count.Load())
			}
		})
	}
}

func TestDropResponseRequiresPeerReply(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{"action":"DROP_RESPONSE"}`)
	client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
		if rules.Get("test").Hits != 0 {
			t.Error("premature trigger")
		}
		r := reply(msg)
		r.MessageID = "wrong"
		json.NewEncoder(w).Encode(r)
	})
	if _, err := client.Do(t.Context(), get()); !errors.Is(err, ErrInvalidResponse) || rules.Get("test").Hits != 0 {
		t.Fatal(err)
	}
}

func TestResponseRuleUsesAssignedOperation(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{"action":"DELAY_REQUEST","delayMs":1}`)
	_, err := rules.Put("drop", []byte(`{"action":"DROP_RESPONSE","operationId":{"partitionId":13,"epoch":1,"partitionSequence":7}}`))
	if err != nil {
		t.Fatal(err)
	}
	id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 7}
	digest, err := protocol.MutationDigest(id, record.KindPut, []byte("alpha"), []byte("A"))
	if err != nil {
		t.Fatal(err)
	}
	client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
		if msg.OperationID != nil {
			t.Error("entry node assigned an operation")
		}
		res := reply(msg)
		res.Code, res.Status, res.Value = protocol.CodeCommitted, protocol.CodeCommitted, nil
		res.OperationID, res.OperationDigest = &id, digest.String()
		res.CommitIndex, res.AppliedIndex = 7, 7
		res.QuorumReplicaIDs = []string{"storage-4", "storage-5"}
		json.NewEncoder(w).Encode(res)
	})
	var logs bytes.Buffer
	client.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	msg := get()
	msg.MessageType, msg.PartitionID, msg.Kind, msg.Key, msg.Value = protocol.RoutedMutation, 13, "PUT", "alpha", []byte("A")
	if _, err := client.Do(t.Context(), msg); !errors.Is(err, ErrResponseDropped) {
		t.Fatal(err)
	}
	first, second := rules.Get("test"), rules.Get("drop")
	if first.TriggerCount != 1 || second.TriggerCount != 1 || first.LastMessageID != second.LastMessageID {
		t.Fatal(first, second)
	}
	var event struct {
		RequestToken, ResponseToken, RequestAction, ResponseAction, OperationID, PeerID, MessageID string
	}
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil || event.RequestToken != "test" || event.ResponseToken != "drop" ||
		event.RequestAction != "DELAY_REQUEST" || event.ResponseAction != "DROP_RESPONSE" || event.PeerID != msg.TargetNodeID ||
		event.OperationID != id.String() || event.MessageID != second.LastMessageID {
		t.Fatal(err, logs.String())
	}
}

func TestNoImplicitRedirectOrPartialResponse(t *testing.T) {
	for _, mode := range []string{"redirect", "trailing", "truncated", "wrong-status"} {
		t.Run(mode, func(t *testing.T) {
			var count atomic.Int32
			client := setup(t, nil, func(w http.ResponseWriter, msg protocol.Request) {
				count.Add(1)
				switch mode {
				case "redirect":
					w.Header().Set("Location", "/elsewhere")
					w.WriteHeader(http.StatusTemporaryRedirect)
				case "truncated":
					fmt.Fprint(w, `{"code":`)
					return
				case "wrong-status":
					w.WriteHeader(http.StatusInternalServerError)
				}
				json.NewEncoder(w).Encode(reply(msg))
				if mode == "trailing" {
					fmt.Fprint(w, "{}")
				}
			})
			if _, err := client.Do(t.Context(), get()); !errors.Is(err, ErrInvalidResponse) || count.Load() != 1 {
				t.Fatal(err, count.Load())
			}
		})
	}
}

func TestDuplicateReplicationIdentity(t *testing.T) {
	var rules Rules
	var count atomic.Int32
	client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
		count.Add(1)
		res := reply(msg)
		res.Value = nil
		res.OperationID, res.OperationDigest = msg.OperationID, msg.OperationDigest
		res.PreparedIndex = 1
		res.LogEnd = 128
		res.Code = protocol.CodePrepared
		if msg.MessageType == protocol.ReplicationCommit {
			res.Code = protocol.CodeCommitted
			res.CommitIndex, res.AppliedIndex = 1, 1
		}
		json.NewEncoder(w).Encode(res)
	})
	client.Counters = &stats.ClusterCounters{}
	msg := get()
	msg.OperationID = &protocol.OperationID{Epoch: 1, PartitionSequence: 1}
	msg.OperationDigest = strings.Repeat("b", 64)
	for _, kind := range []protocol.MessageType{protocol.ReplicationPrepare, protocol.ReplicationCommit} {
		arm(t, &rules, `{"action":"DUPLICATE_REQUEST","operationId":{"partitionId":0,"epoch":1,"partitionSequence":1}}`)
		msg.MessageType = kind
		res, err := client.Do(t.Context(), msg)
		if err != nil || res.OperationID == nil || *res.OperationID != *msg.OperationID {
			t.Fatal(res, err)
		}
	}
	snap := client.Counters.Snapshot()
	if count.Load() != 4 || snap.ReplicationPrepareSent != 2 || snap.ReplicationCommitSent != 2 {
		t.Fatal(count.Load(), snap)
	}
}

func TestRoutingConflictExtension(t *testing.T) {
	var rules Rules
	var arrived atomic.Int32
	client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
		arrived.Add(1)
		json.NewEncoder(w).Encode(reply(msg))
	})
	for _, invalid := range []string{
		`{"action":"RETURN_ERROR","errorCode":"NOT_PRIMARY","messageType":"ROUTED_GET"}`,
		`{"action":"RETURN_ERROR","errorCode":"NOT_PRIMARY","messageType":"REPLICATION_COMMIT","requestId":"get-1"}`,
		`{"action":"RETURN_ERROR","errorCode":"OK","messageType":"ROUTED_GET","requestId":"get-1"}`,
		`{"action":"RETURN_ERROR","errorCode":"NOT_PRIMARY","direction":"RESPONSE","messageType":"ROUTED_GET","requestId":"get-1"}`,
		`{"action":"REJECT","errorCode":"NOT_PRIMARY"}`,
	} {
		if _, err := rules.Put("bad", []byte(invalid)); err == nil {
			t.Fatal(invalid)
		}
	}
	for _, tc := range []struct{ token, code string }{{"b", "STALE_EPOCH"}, {"a", "NOT_PRIMARY"}} {
		_, err := rules.Put(tc.token, []byte(fmt.Sprintf(`{"action":"RETURN_ERROR","errorCode":%q,"messageType":"ROUTED_GET","requestId":"get-1"}`, tc.code)))
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var prev string
	for _, tc := range []struct{ token, code string }{{"a", "NOT_PRIMARY"}, {"b", "STALE_EPOCH"}} {
		msg := get()
		res, err := client.Do(ctx, msg)
		status := rules.Get(tc.token)
		msg.MessageID = res.MessageID
		if err != nil || res.Code != tc.code || res.Validate(msg, 409) != nil || arrived.Load() != 0 ||
			status.LastCode != res.Code || status.LastMessageID != msg.MessageID || status.LastMessageID == prev ||
			status.LastRequestID != msg.RequestID || status.LastRouteHop != 1 || status.LastTargetNodeID != msg.TargetNodeID ||
			status.LastMetadataRevision != msg.MetadataRevision || status.LastRemainingTimeoutMs < 1 || status.LastRemainingTimeoutMs > 2000 {
			t.Fatal(res, err, status.Counters)
		}
		prev = status.LastMessageID
	}
	if res, err := client.Do(ctx, get()); err != nil || res.Code != "OK" || arrived.Load() != 1 {
		t.Fatal(err, res)
	}
}

func TestMetadataRedirect(t *testing.T) {
	for _, mode := range []string{"map", "bootstrap", "second-redirect", "wrong-path", "self", "wrong-role", "unconfigured", "raw"} {
		t.Run(mode, func(t *testing.T) {
			var rules Rules
			arm(t, &rules, `{"action":"DELAY_RESPONSE","targetNodeId":"meta-1","delayMs":5,"messageType":"METADATA_LOOKUP"}`)
			var calls atomic.Int32
			seen := make(chan protocol.Request, 3)
			peers := map[string]string{}
			for _, target := range []string{"meta-1", "meta-2"} {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var msg protocol.Request
					if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
						t.Error(err)
						return
					}
					if calls.Add(1) > 2 {
						t.Error("extra redirect")
						return
					}
					seen <- msg
					method, path := msg.Endpoint()
					if r.Method != method || r.URL.RequestURI() != path || msg.TargetNodeID != target || msg.MessageID == "" || msg.RequestID != "lookup" {
						t.Errorf("bad request %+v", msg)
					}
					w.Header().Set("Content-Type", "application/json")
					res := reply(msg)
					res.Value = nil
					res.LeaderID = "meta-2"
					if target == "meta-1" || mode == "second-redirect" {
						res.Status, res.Code, res.Retryable = "ERROR", protocol.CodeNotMetadataLeader, true
						if target == "meta-2" || mode == "self" {
							res.LeaderID = "meta-1"
						}
						if mode == "wrong-role" {
							res.LeaderID = "storage-1"
						}
						if mode == "unconfigured" {
							res.LeaderID = "meta-3"
						}
						if mode == "wrong-path" {
							path = "/other"
						}
						w.Header().Set("Location", peers[res.LeaderID]+path)
						w.WriteHeader(http.StatusTemporaryRedirect)
					} else {
						res.MetadataRevision = 1
						res.ClusterID = "dlsm-course"
						res.ConfigurationDigest = strings.Repeat("a", 64)
						if mode == "bootstrap" {
							if msg.Bootstrap == nil || msg.Command != "BOOTSTRAP_CLUSTER" {
								t.Error("lost bootstrap on redirect")
							}
							res.Code = protocol.CodeAlreadyBootstrapped
						} else {
							res.Consistency = "LINEARIZABLE"
							res.PartitionCount = protocol.PartitionCount
							for p := range protocol.PartitionCount {
								res.Partitions = append(res.Partitions, protocol.Assignment{PartitionID: uint32(p), Epoch: 1, State: "ACTIVE", PrimaryID: "storage-1", ReplicaIDs: []string{"storage-1", "storage-2", "storage-3"}})
							}
						}
					}
					json.NewEncoder(w).Encode(res)
				}))
				t.Cleanup(server.Close)
				peers[target] = server.URL
			}
			peers["storage-1"] = peers["meta-2"]
			client := New(peers, &rules)
			msg := protocol.Request{ProtocolVersion: protocol.Version, SourceNodeID: "storage-1", TargetNodeID: "meta-1", RequestID: "lookup", MessageType: protocol.MetadataLookup, RemainingTimeoutMs: 2000}
			if mode == "bootstrap" {
				msg.Bootstrap = &protocol.Bootstrap{Command: "BOOTSTRAP_CLUSTER", ClusterID: "dlsm-course", ConfigurationDigest: strings.Repeat("a", 64)}
			}
			send := client.DoMetadata
			if mode == "raw" {
				send = client.Do
			}
			res, err := send(t.Context(), msg)
			switch mode {
			case "self", "wrong-role", "wrong-path", "unconfigured":
				if !errors.Is(err, ErrInvalidResponse) || calls.Load() != 1 || rules.Get("test").Hits != 0 {
					t.Fatal(err, calls.Load())
				}
				return
			case "raw":
				if err != nil || res.Code != protocol.CodeNotMetadataLeader || calls.Load() != 1 {
					t.Fatal(err, res)
				}
				return
			}
			if err != nil || calls.Load() != 2 {
				t.Fatal(err, calls.Load())
			}
			if (mode == "second-redirect" && res.Code != protocol.CodeNotMetadataLeader) ||
				(mode == "map" && res.Code != protocol.CodeOK) || (mode == "bootstrap" && res.Code != protocol.CodeAlreadyBootstrapped) {
				t.Fatal(res.Code)
			}
			first, second := <-seen, <-seen
			if first.MessageID == second.MessageID || first.RequestID != second.RequestID || first.RemainingTimeoutMs <= second.RemainingTimeoutMs ||
				first.RemainingTimeoutMs > msg.RemainingTimeoutMs || second.RemainingTimeoutMs <= 0 || rules.Get("test").LastMessageID != first.MessageID {
				t.Fatal(first, second)
			}
		})
	}
}

func TestDuplicateArrivesWhileOriginalResponseDelayed(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{"action":"DUPLICATE_REQUEST"}`)
	if _, err := rules.Put("delay", []byte(`{"action":"DELAY_RESPONSE","delayMs":30000}`)); err != nil {
		t.Fatal(err)
	}
	var count atomic.Int32
	client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
		if count.Add(1) == 2 {
			st := rules.Get("delay")
			if st.TriggerCount != 1 || st.LastMessageID == msg.MessageID || st.LastMessageID != rules.Get("test").LastMessageID {
				t.Error("original answer was not delayed")
			}
			rules.Delete("delay")
		}
		json.NewEncoder(w).Encode(reply(msg))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	res, err := client.Do(ctx, get())
	if err != nil || count.Load() != 2 || res.MessageID != rules.Get("test").LastMessageID {
		t.Fatal(err, res)
	}
}

func TestDelayedCopyCannotHideOriginal(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{"action":"DUPLICATE_REQUEST"}`)
	if _, err := rules.Put("copy", []byte(`{"action":"DELAY_RESPONSE","afterHits":1,"delayMs":30000}`)); err != nil {
		t.Fatal(err)
	}
	client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
		json.NewEncoder(w).Encode(reply(msg))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	res, err := client.Do(ctx, get())
	copyStatus := rules.Get("copy")
	if err != nil || copyStatus.Hits != 2 || copyStatus.TriggerCount != 1 || copyStatus.LastMessageID == res.MessageID ||
		res.MessageID != rules.Get("test").LastMessageID || res.Code != protocol.CodeOK {
		t.Fatal(err, res, copyStatus.Counters)
	}
}

func TestInvalidErrorCannotTriggerResponseRule(t *testing.T) {
	for _, change := range []func(*protocol.Response){
		func(r *protocol.Response) { r.Message = "" },
		func(r *protocol.Response) { r.Status = "" },
		func(r *protocol.Response) { r.MetadataRevision++ },
		func(r *protocol.Response) { r.OperationID = nil },
		func(r *protocol.Response) { r.OperationID.PartitionSequence++ },
		func(r *protocol.Response) { r.OperationDigest = "not-a-digest" },
	} {
		var rules Rules
		arm(t, &rules, `{"action":"DROP_RESPONSE"}`)
		client := setup(t, &rules, func(w http.ResponseWriter, msg protocol.Request) {
			res := reply(msg)
			res.Code, res.Status, res.Message, res.Value = protocol.CodeSequenceGap, "ERROR", "Conflict", nil
			res.OperationID = msg.OperationID
			change(&res)
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(res)
		})
		msg := get()
		msg.MessageType = protocol.ReplicationPrepare
		msg.OperationID = &protocol.OperationID{Epoch: 1, PartitionSequence: 2}
		msg.OperationDigest = strings.Repeat("a", 64)
		if _, err := client.Do(t.Context(), msg); !errors.Is(err, ErrInvalidResponse) || rules.Get("test").Hits != 0 {
			t.Fatal("accepted invalid conflict or triggered rule", err)
		}
	}
}
