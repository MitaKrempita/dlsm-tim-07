package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dlsm/internal/engine"
	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/httpapi"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/replication"
	"dlsm/internal/replog"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
	"dlsm/test/harness"
)

// One real HTTP backup, one journal and one CP1 engine. This verifies
// the adapter and its storage effects, independently of the primary's
// foreground quorum and of cluster startup (CP2 §17–18).
func TestBackupPeerRPC(t *testing.T) {
	for _, variant := range []string{"changed-digest", "old-digest", "changed-kind", "before-commit", "cancel-after-force"} {
		t.Run(variant, func(t *testing.T) { testBackupPeerRPC(t, variant) })
	}
	for _, hook := range []string{replog.FPBeforeRecordAppend, replog.FPAfterAppendBeforeSync} {
		for _, recordType := range []string{"PREPARE", "COMMIT", "APPLIED"} {
			t.Run(hook+"/"+recordType, func(t *testing.T) { testBackupPeerRPC(t, hook+"/"+recordType) })
		}
	}
}

func testBackupPeerRPC(t *testing.T, variant string) {
	ctx := t.Context()
	dir := t.TempDir()
	root := filepath.Join(dir, "partitions/p-13/replication")
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	const nodeID = "storage-5"
	w, err := replog.Create(ctx, root, replog.Header{NodeID: nodeID, PartitionID: 13, CreationEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	local := stats.New()
	e, err := engine.New(engine.Config{DataDir: filepath.Join(root, "engine"), NodeID: nodeID, Replica: true,
		MemtableMaxBytes: engine.DefaultMemtableMaxBytes, Stats: local, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}

	partitionOf := func(key []byte) uint32 {
		hash := sha256.Sum256(key)
		return binary.BigEndian.Uint32(hash[:4]) % 16
	}
	replica := &replication.Backup{NodeID: nodeID, State: replog.State{PartitionID: 13, Epoch: 1},
		Log: w, Engine: e, PartitionOf: partitionOf}
	var failure error
	adapter := &backupPeer{Backup: replica, Lock: testBackupLock(), Counters: &stats.ClusterCounters{},
		ServiceTimeout: 5 * time.Second, Fail: func(err error) { failure = err },
		Admission: func() string {
			if failure != nil {
				return protocol.CodePartitionNotReady
			}
			return ""
		}}
	peer := &httpapi.Peer{NodeID: nodeID, Handle: adapter.Handle, Counters: adapter.Counters,
		PartitionOf: func(key string) uint32 { return partitionOf([]byte(key)) },
		Authority: func(context.Context, uint32) (protocol.Authority, string) {
			return protocol.Authority{MetadataRevision: 1, Epoch: 1, PrimaryNodeID: "storage-4",
				ReplicaIDs: []string{"storage-4", nodeID, "storage-1"}}, ""
		}}
	server := httptest.NewServer(peer)
	defer server.Close()
	client := transport.New(map[string]string{nodeID: server.URL}, nil)
	id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 1}
	digest, err := protocol.MutationDigest(id, record.KindPut, []byte("alpha"), []byte("A"))
	if err != nil {
		t.Fatal(err)
	}
	req := protocol.Request{ProtocolVersion: 1, SourceNodeID: "storage-4", TargetNodeID: nodeID, RequestID: "put",
		PartitionID: 13, Epoch: 1, MetadataRevision: 1, OperationID: &id, OperationDigest: digest.String()}
	call := func(msg protocol.Request, code string) protocol.Response {
		t.Helper()
		res, err := client.Do(ctx, msg)
		if err != nil || res.Code != code {
			t.Fatalf("want %s got %+v, %v", code, res, err)
		}
		return res
	}
	progress := req
	progress.MessageType = protocol.ReplicationProgress
	progress.OperationDigest = ""
	commit := req
	commit.MessageType = protocol.ReplicationCommit
	prepare := req
	prepare.MessageType = protocol.ReplicationPrepare
	prepare.Kind, prepare.Key, prepare.Value = "PUT", "alpha", []byte("A")

	initial := call(progress, protocol.CodeOK)
	call(commit, protocol.CodeMissingPrepare)
	invalid := prepare
	invalid.OperationDigest = strings.Repeat("0", 64)
	call(invalid, protocol.CodeInvalidDigest)
	if after := call(progress, protocol.CodeOK); after.LogEnd != initial.LogEnd || after.PreparedIndex != 0 {
		t.Fatal("invalid request changed journal", after)
	}
	if hook, kind, ok := strings.Cut(variant, "/"); ok {
		reg := failpoint.New(failpoint.Options{NodeID: nodeID, TestMode: true})
		spec := fmt.Sprintf(`{"name":%q,"action":"IO_ERROR","filters":{"nodeId":"storage-5","partitionId":13,"recordType":%q,"requestId":"put","operationId":{"partitionId":13,"epoch":1,"partitionSequence":1}}}`, hook, kind)
		rule, err := reg.ParseRule([]byte(spec))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Put("fault", rule); err != nil {
			t.Fatal(err)
		}
		fsio.SetHook(reg.Hit)
		defer fsio.SetHook(nil)
		request, offset := prepare, initial.LogEnd
		var prepared, committed uint64
		if kind != "PREPARE" {
			offset = call(prepare, protocol.CodePrepared).LogEnd
			prepared = 1
			request = commit
		}
		if kind == "APPLIED" {
			committed = 1
			offset += replog.CommitFrameLen
		}
		first := call(request, protocol.CodeReplicationStorageIO)
		retry := call(request, protocol.CodePartitionNotReady)
		unlock, err := adapter.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()
		current := replica.Progress()
		token := reg.Get("fault")
		frame := token.LastJournalRecord
		if token.TriggerCount != 1 || frame == nil || frame.OperationID != id || frame.OperationDigest != digest.String() ||
			frame.RecordType != kind || frame.Forced || frame.Offset != offset || frame.Length <= 0 {
			t.Fatalf("wrong IO_ERROR evidence: %+v", frame)
		}
		written := 0
		if hook == replog.FPAfterAppendBeforeSync {
			written = frame.Length
		}
		// A complete frame can be readable before sync. It cannot advance
		// the published index. A failed APPLIED marker cannot undo the WAL.
		scan, err := replog.Scan(filepath.Join(root, replog.FileName), nil)
		if err != nil || scan.Status != replog.StatusValid || scan.FileSize != offset+int64(written) || current.LogEnd != scan.FileSize ||
			frame.BytesWritten != written || current.PreparedIndex != prepared || current.CommitIndex != committed || current.AppliedIndex != 0 ||
			local.Snapshot().WALForcesSucceeded != int64(committed) || adapter.Counters.Snapshot().ReplicationOperationsApplied != int64(committed) {
			t.Fatalf("unexpected IO_ERROR effects: %v, %+v, %+v, %+v", err, scan, current, frame)
		}
		// Exercise the independent test client's JSON decoder and oracle
		// against the real writer for all six hook/record combinations.
		proof := harness.JournalFailure{
			NodeID: current.NodeID, LogEnd: scan.FileSize, EngineApplies: local.Snapshot().WALForcesSucceeded,
			Progress:  harness.ProgressIndices{Prepared: current.PreparedIndex, Committed: current.CommitIndex, Applied: current.AppliedIndex},
			FirstCode: first.Code, NextCode: retry.Code,
		}
		raw, err := json.Marshal(token)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &proof.Hit); err != nil {
			t.Fatal(err)
		}
		length := map[string]int{"PREPARE": 76 + len(prepare.Key) + len(prepare.Value) + len(prepare.RequestID), "COMMIT": 68, "APPLIED": 76}[kind]
		check := func() error {
			return proof.Check(nodeID, hook, kind, harness.OperationID(id), digest.String(), offset, length)
		}
		if err := check(); err != nil {
			t.Fatal(err)
		}
		var output bytes.Buffer
		if inspectReplicationLog(InspectRequest{DataDir: dir, Partition: 13, Stdout: &output, Stderr: &output}) != 0 {
			t.Fatal(output.String())
		}
		attempt := harness.JournalAttempt{Node: nodeID, ConfigurationDigest: strings.Repeat("0", 64), RequestID: prepare.RequestID,
			Digest: digest.String(), Operation: harness.OperationID(id), Start: initial.LogEnd, LocalSequence: int64(committed), KeyLength: len(prepare.Key), ValueLength: len(prepare.Value)}
		if end, err := attempt.CheckInspection(output.Bytes(), kind, hook); err != nil || end != scan.FileSize {
			t.Fatal(end, err, output.String())
		}
		for _, bad := range [][]byte{bytes.Replace(output.Bytes(), []byte("VALID"), []byte("TORN_TAIL"), 1), bytes.Replace(output.Bytes(), []byte(nodeID), []byte("storage-1"), 1)} {
			if _, err := attempt.CheckInspection(bad, kind, hook); err == nil {
				t.Fatal("invalid journal accepted")
			}
		}
		if written > 0 || kind != "PREPARE" {
			attempt.Digest = strings.Repeat("0", 64)
			if _, err := attempt.CheckInspection(output.Bytes(), kind, hook); err == nil {
				t.Fatal("wrong operation accepted")
			}
		}
		proof.Progress.Applied++
		if check() == nil {
			t.Fatal("accepted premature APPLIED")
		}
		proof.Progress.Applied--
		proof.LogEnd++
		if check() == nil {
			t.Fatal("accepted extra journal byte after I/O failure")
		}
		proof.LogEnd--
		proof.Hit.LastJournalRecord.Forced = true
		if check() == nil {
			t.Fatal("accepted force of failed frame")
		}
		return
	}
	first := call(prepare, protocol.CodePrepared)
	duplicate := call(prepare, protocol.CodeAlreadyPrepared)
	if first.LogEnd <= initial.LogEnd || first.LogEnd != duplicate.LogEnd || local.Snapshot().WALAppendAttempts != 0 {
		t.Fatal("PREPARE duplicated or modified engine", first, duplicate)
	}
	if _, found, err := e.Get(ctx, []byte("alpha")); err != nil || found {
		t.Fatal("PREPARE visible", err)
	}
	if state := call(progress, protocol.CodeOK); state.OperationState != "PREPARED" || state.OperationDigest != digest.String() {
		t.Fatal("missing progress evidence", state)
	}

	switch variant {
	case "cancel-after-force":
		testCanceledCommit(t, client, adapter, commit)
		state := call(progress, protocol.CodeOK)
		if state.OperationState != "APPLIED" || state.AppliedIndex != 1 || state.CommitIndex != 1 ||
			adapter.Counters.Snapshot().ReplicationOperationsApplied != 1 || local.Snapshot().WALForcesSucceeded != 1 {
			t.Fatal("disconnected client prevented durable application", state)
		}
		call(commit, protocol.CodeAlreadyApplied)
		if adapter.Counters.Snapshot().ReplicationOperationsApplied != 1 || local.Snapshot().WALForcesSucceeded != 1 {
			t.Fatal("retry applied twice")
		}
		return

	}
	var appliedIndex uint64
	if variant != "before-commit" {
		appliedIndex = 1
		applied := call(commit, protocol.CodeCommitted)
		dupApplied := call(commit, protocol.CodeAlreadyApplied)
		if applied.LogEnd <= first.LogEnd || applied.LogEnd != dupApplied.LogEnd || local.Snapshot().WALAppendAttempts != 1 {
			t.Fatal("unexpected journal/WAL mutation", applied, dupApplied)
		}
		if v, ok, err := e.Get(ctx, []byte("alpha")); err != nil || !ok || string(v) != "A" {
			t.Fatal(v, ok, err)
		}
		if state := call(progress, protocol.CodeOK); state.OperationState != "APPLIED" || state.AppliedIndex != 1 || state.CommitIndex != 1 {
			t.Fatal("missing APPLIED", state)
		}
		snapshot := adapter.Counters.Snapshot()
		if snapshot.ReplicationDuplicateMessages != 2 || snapshot.ReplicationOperationsApplied != 1 ||
			snapshot.ReplicationPrepareReceived != 3 || snapshot.ReplicationCommitReceived != 3 {
			t.Fatal(snapshot)
		}

	}

	// CP2-REP-006: all conflicts identify the original, even a payload
	// tampered with while keeping the original digest.
	conflict := prepare
	conflict.Value = []byte("B")
	if variant == "changed-digest" {
		changed, err := protocol.MutationDigest(id, record.KindPut, []byte("alpha"), conflict.Value)
		if err != nil {
			t.Fatal(err)
		}
		conflict.OperationDigest = changed.String()
	}
	if variant == "changed-kind" {
		conflict.Kind, conflict.Value = "DELETE", nil
	}
	rejected := call(conflict, protocol.CodeOperationConflict)
	if rejected.OperationID == nil || *rejected.OperationID != id || rejected.OperationDigest != digest.String() || rejected.Value != nil {
		t.Fatal("missing original conflict evidence", rejected)
	}
	call(prepare, protocol.CodePartitionNotReady)
	scan, err := replog.Scan(filepath.Join(root, replog.FileName), nil)
	if err != nil || scan.Status != replog.StatusValid || scan.State.AppliedIndex != appliedIndex || len(scan.State.Ops) != 1 ||
		scan.State.Ops[0].Digest != digest || uint64(local.Snapshot().WALAppendAttempts) != appliedIndex {
		t.Fatal("conflict changed storage", scan, err)
	}
}

func testBackupLock() func(context.Context) (func(), error) {
	held := make(chan struct{}, 1)
	return func(ctx context.Context) (func(), error) {
		select {
		case held <- struct{}{}:
			return func() { <-held }, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func TestBackupAdmissionRespectsDeadline(t *testing.T) {
	peer := &backupPeer{Lock: testBackupLock(), Admission: func() string { t.Error("entered storage after deadline"); return "" }}
	unlock, err := peer.Lock(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	result := make(chan protocol.Response, 1)
	go func() { result <- peer.Handle(ctx, protocol.Request{}) }()
	select {
	case res := <-result:
		if res.Code != protocol.CodeDeadlineExceeded || ctx.Err() != context.DeadlineExceeded {
			t.Fatal(res, ctx.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiting for the partition lock exceeded the deadline")
	}
}

// Observe the actual COMMIT force before disconnecting the HTTP caller.
// Both pauses must be released before the independent service budget.
func testCanceledCommit(t *testing.T, client *transport.Client, adapter *backupPeer, commit protocol.Request) {
	t.Helper()
	reg := failpoint.New(failpoint.Options{NodeID: commit.TargetNodeID, TestMode: true})
	previous := failpoint.Default()
	failpoint.SetDefault(reg)
	defer failpoint.SetDefault(previous)
	defer reg.DeleteAll()
	hooks := []string{"replication.replica.after-commit-force.before-local-apply", "replication.replica.after-local-apply.before-applied-marker"}
	for _, hook := range hooks {
		spec := fmt.Sprintf(`{"name":%q,"action":"PAUSE","filters":{"partitionId":13,"requestId":"put","operationId":{"partitionId":13,"epoch":1,"partitionSequence":1}}}`, hook)
		rule, err := reg.ParseRule([]byte(spec))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reg.Put(hook, rule); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := client.Do(ctx, commit); done <- err }()
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for index, hook := range hooks {
		for reg.Get(hook).PausedOperations != 1 {
			select {
			case <-tick.C:
			case <-deadline:
				t.Fatalf("did not reach %s", hook)
			}
		}
		if n := adapter.Counters.Snapshot().ReplicationOperationsApplied; n != int64(index) {
			t.Fatalf("%s: applied=%d", hook, n)
		}
		if index == 0 {
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-deadline:
				t.Fatal("client did not observe cancellation")
			}
		}
		if _, err := reg.Release(hook); err != nil {
			t.Fatal(err)
		}
	}
}
