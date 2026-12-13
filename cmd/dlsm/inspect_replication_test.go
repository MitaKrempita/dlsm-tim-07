package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/replog"
)

// replLog pravi partitions/p-13/replication/replication.log sa
// p13-e1-s1 (P, C, A) i p13-e1-s2 (samo P) i vraća koren i putanju.
func replLog(t *testing.T) (root, path string) {
	t.Helper()
	root = t.TempDir()
	dir := filepath.Join(root, "partitions", "p-13", "replication")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	w, err := replog.Create(context.Background(), dir, replog.Header{PartitionID: 13, CreationEpoch: 1, NodeID: "storage-4"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for seq := uint64(1); seq <= 2; seq++ {
		id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: seq}
		val := []byte("secret-value")
		d, err := protocol.MutationDigest(id, record.KindPut, []byte("alpha"), val)
		if err != nil {
			t.Fatal(err)
		}
		recs := []replog.Record{{Type: replog.TypePrepare, OperationID: id, Digest: d,
			Kind: record.KindPut, Key: []byte("alpha"), Value: val, RequestID: "req-1"}}
		if seq == 1 {
			recs = append(recs,
				replog.Record{Type: replog.TypeCommit, OperationID: id, Digest: d},
				replog.Record{Type: replog.TypeApplied, OperationID: id, Digest: d, LocalEngineSequence: 7})
		}
		for _, r := range recs {
			if err := w.Append(context.Background(), r); err != nil {
				t.Fatal(err)
			}
		}
	}
	return root, filepath.Join(dir, replog.FileName)
}

func runReplInspect(t *testing.T, args ...string) (int, replInspection, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := runInspect(append([]string{"replication"}, args...), &out, &errb, inspectors)
	var got replInspection
	if out.Len() > 0 {
		if err := json.Unmarshal(out.Bytes(), &got); err != nil {
			t.Fatalf("output not JSON: %v\n%s", err, out.String())
		}
	}
	if strings.Contains(out.String(), "secret-value") {
		t.Fatal("inspector printed a value")
	}
	return code, got, errb.String()
}

func TestInspectReplicationUnresolved(t *testing.T) {
	root, _ := replLog(t)
	code, got, stderr := runReplInspect(t, "--data-dir="+root, "--partition=13")
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if got.Classification != "UNRESOLVED_PREPARE" || got.Status != "VALID" ||
		got.PreparedIndex != 2 || got.CommitIndex != 1 || got.AppliedIndex != 1 ||
		len(got.Unresolved) != 1 || got.Unresolved[0] != "p13-e1-s2" || len(got.Records) != 4 {
		t.Fatalf("%+v", got)
	}
	if got.Header == nil || got.Header.NodeID != "storage-4" || got.File != "partitions/p-13/replication/replication.log" {
		t.Fatalf("header/file %+v %s", got.Header, got.File)
	}
	r0, r2 := got.Records[0], got.Records[2]
	if r0.Type != "PREPARE" || r0.OperationID != "p13-e1-s1" || *r0.KeyLength != 5 || *r0.ValueLength != 12 || r0.Kind != "PUT" {
		t.Fatalf("record 0 %+v", r0)
	}
	if r2.Type != "APPLIED" || r2.LocalEngineSequence != 7 || r2.KeyLength != nil {
		t.Fatalf("record 2 %+v", r2)
	}
}

// Nepotpun kraj se prijavljuje, ali fajl ostaje netaknut; oštećenje daje 1.
func TestInspectReplicationTornAndCorrupt(t *testing.T) {
	root, path := replLog(t)
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	f.Write([]byte{0, 0, 0})
	f.Close()
	before, _ := os.ReadFile(path)
	code, got, _ := runReplInspect(t, "--data-dir="+root, "--partition=13")
	if code != exitOK || got.Status != "TORN_TAIL" || got.TornTail == nil || got.TornTail.EOF != int64(len(before)) {
		t.Fatalf("torn: exit %d %+v", code, got)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("inspector changed the file")
	}

	b := before[:len(before)-3]
	b[len(b)-1] ^= 1 // CRC poslednjeg kompletnog okvira
	os.WriteFile(path, b, 0o644)
	code, got, _ = runReplInspect(t, "--data-dir="+root, "--partition=13")
	if code != exitFail || got.Classification != "CORRUPT" || got.Corruption == nil || got.Corruption.Category != replog.CategoryChecksum {
		t.Fatalf("corrupt: exit %d %+v", code, got)
	}
}

func TestInspectReplicationMissingAndUsage(t *testing.T) {
	root := t.TempDir()
	code, _, stderr := runReplInspect(t, "--data-dir="+root, "--partition=3")
	if code != exitFail || strings.Contains(stderr, root) {
		t.Fatalf("missing: exit %d stderr %q", code, stderr)
	}
	for _, args := range [][]string{
		{"--data-dir=" + root},
		{"--data-dir=" + root, "--partition=16"},
		{"--data-dir=" + root, "--partition=1", "extra"},
	} {
		if code, _, _ := runReplInspect(t, args...); code != exitUsage {
			t.Fatalf("%v: exit %d, want %d", args, code, exitUsage)
		}
	}
	for _, args := range [][]string{{"manifest", "--partition=1"}, {"sstable", "--partition=16", "1"}, {"wal", "--partition=16"}} {
		var out, errb bytes.Buffer
		if code := runInspect(args, &out, &errb, inspectors); code != exitUsage {
			t.Fatalf("%v: exit %d, want %d", args, code, exitUsage)
		}
	}
}
