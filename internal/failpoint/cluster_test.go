package failpoint_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/replog"
	"dlsm/internal/wal"
)

func TestClusterCatalog(t *testing.T) {
	r := failpoint.New(failpoint.Options{TestMode: true, NodeID: "storage-1"})
	items := r.Catalog().Failpoints
	if len(items) != 38 {
		t.Fatalf("cluster catalog has %d names", len(items))
	}
	seen := make(map[string]bool)
	for _, item := range items[len(allNames):] {
		want := []failpoint.Action{failpoint.ActionPause, failpoint.ActionCrash}
		switch item.Name {
		case replog.FPBeforeRecordAppend, replog.FPAfterAppendBeforeSync:
			want = append(want, failpoint.ActionIOError)
		case "routing.after-map-snapshot.before-forward", "scan.distributed.after-subresponses.before-merge":
			want = append(want, failpoint.ActionReturnError)
		}
		if seen[item.Name] || !slices.Equal(item.Actions, want) {
			t.Fatalf("unexpected entry %+v", item)
		}
		seen[item.Name] = true
	}
	for _, name := range []string{failpoint.RoutingBeforeForward, "scan.distributed.after-subresponses.before-merge"} {
		rule := mustRule(t, fmt.Sprintf(`{"name":%q,"action":"RETURN_ERROR"}`, name))
		if _, err := newReg(t).Put("control", rule); !failpoint.IsValidation(err) {
			t.Fatalf("standalone accepted %q: %v", name, err)
		}
		if _, err := r.Put("control", rule); err != nil {
			t.Fatal(err)
		}
		var injected *failpoint.InjectedError
		if err := r.Hit(t.Context(), name); !errors.As(err, &injected) || injected.ErrorCode != "INTERNAL_ERROR" {
			t.Fatalf("%s returned %v", name, err)
		}
		if err := r.Hit(t.Context(), name); err != nil || r.Get("control").TriggerCount != 1 {
			t.Fatalf("triggered more than once: %v", err)
		}
	}
}

func TestClusterFilterValidation(t *testing.T) {
	for _, filters := range []string{
		`"nodeId":"storage-6"`, `"recordType":"PUT"`, `"operationId":"p0-e1-s1"`,
		`"operationId":{"epoch":1,"partitionSequence":1}`,
		`"operationId":{"partitionId":0,"epoch":0,"partitionSequence":1}`,
		`"operationId":{"partitionId":0,"epoch":1,"epoch":2,"partitionSequence":1}`,
		`"operationId":{"partitionId":0,"epoch":1,"partitionSequence":1},"partitionId":2`,
	} {
		body := fmt.Sprintf(`{"name":%q,"action":"PAUSE","filters":{%s}}`, replog.FPBeforeRecordAppend, filters)
		if _, err := failpoint.ParseRule([]byte(body)); !failpoint.IsValidation(err) {
			t.Errorf("accepted %s: %v", filters, err)
		}
	}
}

func TestRegistryOwnsRulePointers(t *testing.T) {
	r := failpoint.New(failpoint.Options{TestMode: true, NodeID: "storage-4"})
	const body = `{"name":"wal.after-record-prefix","action":"IO_ERROR","parameters":{"prefixBytes":3},
		"filters":{"nodeId":"storage-4","recordType":"APPLIED","requestId":"put-1","partitionId":13,
			"operationId":{"partitionId":13,"epoch":1,"partitionSequence":1}}}`
	want := mustRule(t, body)
	spec := mustRule(t, body)
	armed, err := r.Put("token", spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, rule := range []*failpoint.Rule{&spec, armed.Rule, r.Get("token").Rule} {
		*rule.Parameters.PrefixBytes = 999
		*rule.Filters.NodeID = "storage-5"
		*rule.Filters.RecordType = "COMMIT"
		*rule.Filters.RequestID = "other"
		*rule.Filters.PartitionID = 3
		rule.Filters.OperationID.PartitionSequence++
		if got := r.Get("token").Rule; !reflect.DeepEqual(*got, want) {
			t.Fatalf("caller changed the active rule: %+v", got)
		}
	}
}

func TestJournalFiltersBeforeHitCount(t *testing.T) {
	reg := failpoint.New(failpoint.Options{TestMode: true, NodeID: "storage-4"})
	for _, node := range []string{"storage-4", "storage-5"} {
		put(t, reg, node, fmt.Sprintf(`{"name":%q,"action":"IO_ERROR","afterHits":1,
			"filters":{"nodeId":%q,"recordType":"APPLIED","requestId":"put-1",
				"operationId":{"partitionId":0,"epoch":1,"partitionSequence":1}}}`, replog.FPAfterAppendBeforeSync, node))
	}
	id := protocol.OperationID{PartitionID: 0, Epoch: 1, PartitionSequence: 1}
	ctx := failpoint.WithRecordType(failpoint.WithRequestID(t.Context(), "put-1"), "APPLIED")
	hit := func(operation protocol.OperationID) error {
		return reg.Hit(failpoint.WithOperationID(ctx, operation), replog.FPAfterAppendBeforeSync)
	}
	other := id
	other.PartitionSequence++
	if err := hit(other); err != nil || reg.Get("storage-4").Hits != 0 {
		t.Fatalf("other operation counted: %v", err)
	}
	if err := hit(id); err != nil || reg.Get("storage-4").Hits != 1 {
		t.Fatalf("first matching hit: %v", err)
	}
	if err := hit(id); err == nil || reg.Get("storage-4").TriggerCount != 1 || reg.Get("storage-5").Hits != 0 {
		t.Fatalf("second matching hit: %v", err)
	}
}

func TestJournalRuleMatchesActualRecord(t *testing.T) {
	ctx := failpoint.WithRequestID(t.Context(), "put-1")
	reg := failpoint.New(failpoint.Options{TestMode: true, NodeID: "storage-4"})
	const spec = `[{"token":"commit","name":"replication.journal.before-record-append","action":"IO_ERROR",
		"filters":{"nodeId":"storage-4","recordType":"COMMIT","partitionId":13,"requestId":"put-1",
			"operationId":{"partitionId":13,"epoch":1,"partitionSequence":1}}}]`
	rules, err := failpoint.ParseBootstrap(b64(spec), true)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Install(rules); err != nil {
		t.Fatal(err)
	}
	fsio.SetHook(reg.Hit)
	t.Cleanup(func() { fsio.SetHook(nil) })
	writer, err := replog.Create(ctx, t.TempDir(), replog.Header{PartitionID: 13, CreationEpoch: 1, NodeID: "storage-4"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 1}
	digest, err := protocol.MutationDigest(id, record.KindPut, []byte("alpha"), []byte("A"))
	if err != nil {
		t.Fatal(err)
	}
	prepare := replog.Record{Type: replog.TypePrepare, OperationID: id, Digest: digest, Kind: record.KindPut, Key: []byte("alpha"), Value: []byte("A"), RequestID: "put-1"}
	if err := writer.Append(ctx, prepare); err != nil || reg.Get("commit").Hits != 0 {
		t.Fatalf("wrong record triggered: %v", err)
	}
	before := writer.SizeBytes()
	commit := replog.Record{Type: replog.TypeCommit, OperationID: id, Digest: digest}
	var injected *failpoint.InjectedError
	if err := writer.Append(ctx, commit); !errors.As(err, &injected) || writer.SizeBytes() != before || reg.Get("commit").TriggerCount != 1 {
		t.Fatalf("append returned %v, size %d, token %+v", err, writer.SizeBytes(), reg.Get("commit"))
	}
	if err := writer.Append(ctx, commit); !errors.Is(err, replog.ErrWriterBroken) {
		t.Fatalf("accepted append after injection: %v", err)
	}
}

func TestReplicatedWALPrefixBounds(t *testing.T) {
	cluster := failpoint.New(failpoint.Options{TestMode: true, NodeID: "storage-1"})
	standalone := newReg(t)
	body := func(n int) string {
		return fmt.Sprintf(`{"token":"cut","name":"wal.after-record-prefix","action":"IO_ERROR","parameters":{"prefixBytes":%d}}`, n)
	}
	if _, err := cluster.ParseRule([]byte(body(wal.MaxFrameLenReplicated))); !failpoint.IsValidation(err) {
		t.Fatalf("cluster accepted full v2 frame: %v", err)
	}
	last := body(wal.MaxFrameLenReplicated - 1)
	spec, err := cluster.ParseRule([]byte(last))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Put("cut", spec); !failpoint.IsValidation(err) {
		t.Fatalf("standalone accepted v2 prefix: %v", err)
	}
	boot := b64("[" + last + "]")
	if _, err := failpoint.ParseBootstrap(boot, true); !failpoint.IsValidation(err) {
		t.Fatalf("standalone bootstrap: %v", err)
	}
	rules, err := failpoint.ParseClusterBootstrap(boot, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.Install(rules); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := cluster.RecordPrefix(t.Context(), wal.MaxFrameLen); ok {
		t.Fatal("cut short frame")
	}
	ctx, n, ok := cluster.RecordPrefix(t.Context(), wal.MaxFrameLenReplicated)
	if !ok || n != wal.MaxFrameLenReplicated-1 || cluster.Hit(ctx, failpoint.PrefixFailpoint) == nil {
		t.Fatalf("v2 prefix %d, armed %v", n, ok)
	}
}

func TestJournalPauseEvidence(t *testing.T) {
	ctx := t.Context()
	reg := failpoint.New(failpoint.Options{NodeID: "storage-4", TestMode: true})
	previous := failpoint.Default()
	failpoint.SetDefault(reg)
	fsio.SetHook(reg.Hit)
	defer failpoint.SetDefault(previous)
	defer fsio.SetHook(nil)
	dir := t.TempDir()
	w, err := replog.Create(ctx, dir, replog.Header{NodeID: "storage-4", PartitionID: 13, CreationEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 1}
	d, err := protocol.MutationDigest(id, record.KindPut, []byte("alpha"), []byte("A"))
	if err != nil {
		t.Fatal(err)
	}
	rec := replog.Record{Type: replog.TypePrepare, OperationID: id, Digest: d, Kind: record.KindPut, Key: []byte("alpha"), Value: []byte("A"), RequestID: "abc"}
	frame, err := replog.EncodeRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	offset := w.SizeBytes()
	hooks := []string{replog.FPBeforeRecordAppend, replog.FPAfterAppendBeforeSync, replog.FPAfterSyncBeforePublish}
	for _, hook := range hooks {
		put(t, reg, hook, fmt.Sprintf(`{"name":%q,"action":"PAUSE","filters":{"recordType":"PREPARE","requestId":"abc"}}`, hook))
	}
	done := make(chan error, 1)
	go func() { done <- w.Append(ctx, rec); close(done) }()
	defer func() {
		reg.DeleteAll()
		if err := recvErr(t, done); err != nil {
			t.Error(err)
		}
	}()
	for i, hook := range hooks {
		st := waitState(t, reg, hook, failpoint.StateTriggered)
		want := failpoint.JournalRecord{Offset: offset, Length: len(frame), OperationID: id, OperationDigest: d.String(), RecordType: "PREPARE", Forced: i == 2}
		if i > 0 {
			want.BytesWritten = len(frame)
		}
		info, err := os.Stat(filepath.Join(dir, replog.FileName))
		if err != nil || info.Size() != offset+int64(want.BytesWritten) || st.LastJournalRecord == nil || *st.LastJournalRecord != want {
			t.Fatalf("%s: %+v, file %v, err %v", hook, st.LastJournalRecord, info, err)
		}
		st.LastJournalRecord.Offset++
		if *reg.Get(hook).LastJournalRecord != want {
			t.Fatal("status shares mutable journal evidence")
		}
		if _, err := reg.Release(hook); err != nil {
			t.Fatal(err)
		}
	}
}
