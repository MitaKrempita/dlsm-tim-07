// Owner: Dimi (CP2 area E).

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/record"
	"dlsm/internal/sstable"
)

// TestInspectSSTablePartition reads a table of the engine of
// partitions/p-13 on a cluster volume: format version 2, each record with
// its identity, and nothing changed on disk. A standalone table there is
// CORRUPT, and so is a partition table read without --partition.
func TestInspectSSTablePartition(t *testing.T) {
	root := t.TempDir()
	engineDir := filepath.Join(root, "partitions", "p-13", "engine")
	for _, d := range []string{"sst", "tmp"} {
		if err := os.MkdirAll(filepath.Join(engineDir, "lsm", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	id := func(partitionSequence uint64) *record.Replication {
		r := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: partitionSequence}
		r.Digest[31] = 0xAB
		return r
	}
	b, err := sstable.Replicated.NewBuilder(filepath.Join(engineDir, "lsm"), 5, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, r := range []record.Record{
		{Key: []byte("alpha"), MutationSequence: 117, Kind: record.KindPut, Value: []byte("A"), Replication: id(42)},
		{Key: []byte("beta"), MutationSequence: 118, Kind: record.KindDelete, Replication: id(43)},
	} {
		if err := b.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Finalize(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	before := fileDigests(t, root)

	var out, errOut bytes.Buffer
	code := runInspect([]string{"sstable", "--data-dir=" + root, "--partition=13", "5"}, &out, &errOut, inspectors)
	if code != exitOK {
		t.Fatalf("exit %d, stderr %s", code, errOut.String())
	}
	if strings.Contains(out.String(), root) {
		t.Fatalf("output has an absolute path: %s", out.String())
	}
	var insp sstable.Inspection
	if err := json.Unmarshal(out.Bytes(), &insp); err != nil {
		t.Fatal(err)
	}
	if insp.Status != "VALID" || insp.FormatVersion != 2 || insp.TableID != 5 || len(insp.Records) != 2 {
		t.Fatalf("%s", out.String())
	}
	digest := strings.Repeat("00", 31) + "ab"
	want := []*sstable.InspectReplication{
		{OperationID: "p13-e1-s42", PartitionID: 13, Epoch: 1, PartitionSequence: 42, OperationDigest: digest},
		{OperationID: "p13-e1-s43", PartitionID: 13, Epoch: 1, PartitionSequence: 43, OperationDigest: digest},
	}
	for i, r := range insp.Records {
		if r.Replication == nil || *r.Replication != *want[i] {
			t.Fatalf("record %d replication %+v, want %+v", i, r.Replication, want[i])
		}
	}
	if insp.Records[1].Kind != "DELETE" || !insp.Records[1].Tombstone || insp.Records[1].Value != nil {
		t.Fatalf("tombstone %+v", insp.Records[1])
	}
	if after := fileDigests(t, root); len(after) != len(before) {
		t.Fatal("inspect changed the set of files")
	} else {
		for k, v := range before {
			if after[k] != v {
				t.Fatalf("inspect changed %s", filepath.Base(k))
			}
		}
	}

	// The same table read without --partition is a standalone volume's
	// table of the wrong version: CORRUPT, exit 1.
	out.Reset()
	errOut.Reset()
	path := filepath.Join(engineDir, "lsm", "sst", sstable.TableFileName(5))
	if code := runInspect([]string{"sstable", "--data-dir=" + root, path}, &out, &errOut, inspectors); code != exitFail {
		t.Fatalf("version 2 table without --partition: exit %d", code)
	}
	if err := json.Unmarshal(out.Bytes(), &insp); err != nil {
		t.Fatal(err)
	}
	if insp.Status != "CORRUPT" || insp.Corruption == nil || insp.Corruption.Category != "FOOTER" || insp.FormatVersion != 1 {
		t.Fatalf("%s", out.String())
	}

	// A standalone (version 1) table in a partition engine is CORRUPT too.
	v1 := writeInspectTable(t, engineDir, 6, record.Record{Key: []byte("a"), MutationSequence: 1, Kind: record.KindPut, Value: []byte("x")})
	out.Reset()
	errOut.Reset()
	if code := runInspect([]string{"sstable", "--data-dir=" + root, "--partition=13", v1.File}, &out, &errOut, inspectors); code != exitFail {
		t.Fatalf("version 1 table in a partition engine: exit %d", code)
	}
	if err := json.Unmarshal(out.Bytes(), &insp); err != nil {
		t.Fatal(err)
	}
	if insp.Status != "CORRUPT" || insp.Corruption == nil || insp.Corruption.Category != "FOOTER" || insp.FormatVersion != 2 {
		t.Fatalf("%s", out.String())
	}
	if code := runInspect([]string{"sstable", "--data-dir=" + root, "--partition=16", "5"}, &out, &errOut, inspectors); code != exitUsage {
		t.Fatalf("--partition=16: exit %d", code)
	}
}
