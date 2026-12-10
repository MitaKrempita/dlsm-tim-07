package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/record"
	"dlsm/internal/wal"
)

// TestInspectWALPartition reads the engine of partitions/p-13 on a cluster
// volume: record version 2, each record with its identity, offsets that
// follow the 82 + k + v frame length, and nothing changed on disk.
func TestInspectWALPartition(t *testing.T) {
	root := t.TempDir()
	engineDir := filepath.Join(root, "partitions", "p-13", "engine")
	for _, d := range []string{"wal", "tmp"} {
		if err := os.MkdirAll(filepath.Join(engineDir, "lsm", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	id := func(partitionSequence uint64) *record.Replication {
		r := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: partitionSequence}
		r.Digest[31] = 0xAB
		return r
	}
	seg := segmentBytes(t, 1,
		wal.Frame{Kind: wal.KindPut, MutationSequence: 117, Key: []byte("alpha"), Value: []byte("A"), Replication: id(42)},
		wal.Frame{Kind: wal.KindDelete, MutationSequence: 118, Key: []byte("beta"), Replication: id(43)},
	)
	writeSegment(t, engineDir, 1, seg)
	before := fileDigests(t, root)

	var out, errOut bytes.Buffer
	code := runInspect([]string{"wal", "--data-dir=" + root, "--partition=13"}, &out, &errOut, inspectors)
	if code != exitOK {
		t.Fatalf("exit %d, stderr %s", code, errOut.String())
	}
	if strings.Contains(out.String(), root) || strings.Contains(out.String(), `"value"`) {
		t.Fatalf("output has an absolute path or a value: %s", out.String())
	}
	got := decodeWALInspection(t, out.Bytes())
	if got.RecordVersion != 2 || len(got.Segments) != 1 {
		t.Fatalf("%+v", got)
	}
	s := got.Segments[0]
	if s.Status != "VALID" || s.RecordCount != 2 || len(s.Records) != 2 {
		t.Fatalf("segment %+v", s)
	}
	digest := strings.Repeat("00", 31) + "ab"
	want := []walRecordInspect{
		{Offset: 24, MutationSequence: 117, Kind: "PUT", Key: "alpha", ValueLength: 1,
			Replication: &walReplicationInspect{"p13-e1-s42", 13, 1, 42, digest}},
		{Offset: 24 + 88, MutationSequence: 118, Kind: "DELETE", Tombstone: true, Key: "beta",
			Replication: &walReplicationInspect{"p13-e1-s43", 13, 1, 43, digest}},
	}
	for i, w := range want {
		r := s.Records[i]
		if r.Offset != w.Offset || r.MutationSequence != w.MutationSequence || r.Kind != w.Kind || r.Tombstone != w.Tombstone ||
			r.Key != w.Key || r.ValueLength != w.ValueLength || r.Replication == nil || *r.Replication != *w.Replication {
			t.Errorf("record %d = %+v %+v, want %+v %+v", i, r, r.Replication, w, w.Replication)
		}
	}
	if s.ValidEnd != int64(len(seg)) {
		t.Errorf("validEnd %d, want %d", s.ValidEnd, len(seg))
	}
	if after := fileDigests(t, root); len(after) != len(before) {
		t.Fatal("files changed")
	} else {
		for k, v := range before {
			if after[k] != v {
				t.Fatalf("%s changed", k)
			}
		}
	}

	// A standalone record in a partition engine is CORRUPT (exit 1), and
	// standalone output never has a "replication" key.
	writeSegment(t, engineDir, 2, segmentBytes(t, 2, put(200, "gamma", "G")))
	out.Reset()
	if code := runInspect([]string{"wal", "--data-dir=" + root, "--partition=13"}, &out, &errOut, inspectors); code != exitFail {
		t.Fatalf("v1 record in a partition engine: exit %d", code)
	}
	dir := walTestDir(t)
	writeSegment(t, dir, 1, segmentBytes(t, 1, put(1, "alpha", "A")))
	out.Reset()
	if code := runInspect([]string{"wal", "--data-dir=" + dir}, &out, &errOut, inspectors); code != exitOK || strings.Contains(out.String(), "replication") {
		t.Fatalf("standalone: exit %d, output %s", code, out.String())
	}
}

func decodeWALInspection(t *testing.T, b []byte) walInspection {
	t.Helper()
	var got walInspection
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("stdout is not one inspection object: %v", err)
	}
	return got
}
