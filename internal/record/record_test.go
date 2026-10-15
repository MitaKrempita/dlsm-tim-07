package record

import "testing"

func TestRecordBoundaryValidation(t *testing.T) {
	for _, r := range []Record{{Key: []byte(".."), MutationSequence: 1, Kind: Put}, {Key: []byte("~_-AZ09"), Value: make([]byte, 262144), MutationSequence: 2, Kind: Put}, {Key: []byte("deleted"), MutationSequence: 3, Kind: Delete}} {
		if err := r.Validate(); err != nil {
			t.Fatalf("valid record rejected: %v", err)
		}
	}
	for _, r := range []Record{{Key: nil, MutationSequence: 1, Kind: Put}, {Key: []byte("a/b"), MutationSequence: 1, Kind: Put}, {Key: []byte("a"), MutationSequence: 0, Kind: Put}, {Key: []byte("a"), MutationSequence: 1, Kind: 3}, {Key: []byte("a"), Value: []byte("x"), MutationSequence: 1, Kind: Delete}, {Key: []byte("a"), Value: make([]byte, 262145), MutationSequence: 1, Kind: Put}} {
		if r.Validate() == nil {
			t.Fatalf("invalid record accepted: kind=%d sequence=%d", r.Kind, r.MutationSequence)
		}
	}
}
