package engine

import (
	"testing"

	"dlsm/internal/record"
)

func TestRecordBoundaryValidation(t *testing.T) {
	for _, r := range []record.Record{{Key: []byte(".."), MutationSequence: 1, Kind: record.KindPut}, {Key: []byte("~_-AZ09"), Value: make([]byte, 262144), MutationSequence: 2, Kind: record.KindPut}, {Key: []byte("deleted"), MutationSequence: 3, Kind: record.KindDelete}} {
		if err := validateRecord(r); err != nil {
			t.Fatalf("valid record rejected: %v", err)
		}
	}
	for _, r := range []record.Record{{Key: nil, MutationSequence: 1, Kind: record.KindPut}, {Key: []byte("a/b"), MutationSequence: 1, Kind: record.KindPut}, {Key: []byte("a"), MutationSequence: 0, Kind: record.KindPut}, {Key: []byte("a"), MutationSequence: 1, Kind: 3}, {Key: []byte("a"), Value: []byte("x"), MutationSequence: 1, Kind: record.KindDelete}, {Key: []byte("a"), Value: make([]byte, 262145), MutationSequence: 1, Kind: record.KindPut}} {
		if validateRecord(r) == nil {
			t.Fatalf("invalid record accepted: kind=%d sequence=%d", r.Kind, r.MutationSequence)
		}
	}
}
