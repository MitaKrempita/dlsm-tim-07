// Owner: Paja (CP2 area C).

package memtable

import (
	"testing"

	"dlsm/internal/record"
)

// TestReplicationTravelsWithRecord: Get and the iterator return the
// identity of the winning version, and a newer version replaces it with
// its own (CP2 §12.1). The identity never decides the winner.
func TestReplicationTravelsWithRecord(t *testing.T) {
	m := New(1)
	first := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: 1}
	second := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: 2}
	m.Apply(record.Record{Key: []byte("alpha"), MutationSequence: 10, Kind: record.KindPut, Value: []byte("A"), Replication: first})
	if r, _ := m.Get([]byte("alpha")); r.Replication == nil || *r.Replication != *first {
		t.Fatalf("Get identity %+v, want %+v", r.Replication, first)
	}
	m.Apply(record.Record{Key: []byte("alpha"), MutationSequence: 11, Kind: record.KindDelete, Replication: second})
	// An older version arriving late loses by MutationSequence and keeps
	// nothing of its identity.
	m.Apply(record.Record{Key: []byte("alpha"), MutationSequence: 9, Kind: record.KindPut, Value: []byte("old"), Replication: first})
	it := m.Iterator(nil, nil)
	defer it.Close()
	if !it.Next() {
		t.Fatal("iterator empty")
	}
	r := it.Record()
	if r.MutationSequence != 11 || r.Kind != record.KindDelete || r.Replication == nil || *r.Replication != *second {
		t.Fatalf("iterator %+v identity %+v, want seq 11 DELETE %+v", r, r.Replication, second)
	}
	if got := m.LogicalBytes(); got != 32+5 {
		t.Fatalf("logicalBytes %d, want 37: the identity is not counted (CLAUDE.md §6)", got)
	}
}
