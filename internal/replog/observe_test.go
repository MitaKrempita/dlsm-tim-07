package replog

import (
	"errors"
	"testing"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// TestObserveFollowsScannerRules: a record the caller has just appended
// moves the state exactly as the scanner would, and a record that breaks
// the protocol is refused with REPLOG_PROTOCOL and changes nothing.
func TestObserveFollowsScannerRules(t *testing.T) {
	s := State{PartitionID: 13, Epoch: 1}
	id := protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 1}
	d := protocol.Digest{1}
	for _, r := range []Record{
		{Type: TypePrepare, OperationID: id, Digest: d, Kind: record.KindPut, Key: []byte("k"), RequestID: "r"},
		{Type: TypeCommit, OperationID: id, Digest: d},
	} {
		if err := s.Observe(r); err != nil {
			t.Fatal(err)
		}
	}
	gap := id
	gap.PartitionSequence = 2
	var ce *CorruptionError
	if err := s.Observe(Record{Type: TypeApplied, OperationID: gap, Digest: d, LocalEngineSequence: 1}); !errors.As(err, &ce) || ce.Category() != CategoryProtocol {
		t.Fatalf("APPLIED with a gap = %v, want %s", err, CategoryProtocol)
	}
	if s.AppliedIndex != 0 {
		t.Fatal("refused record changed the state")
	}
	if err := s.Observe(Record{Type: TypeApplied, OperationID: id, Digest: d, LocalEngineSequence: 1}); err != nil || s.AppliedIndex != 1 {
		t.Fatalf("APPLIED = %v, applied %d", err, s.AppliedIndex)
	}
}
