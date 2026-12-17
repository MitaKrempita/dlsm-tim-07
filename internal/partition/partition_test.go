package partition

import (
	"fmt"
	"testing"
)

func TestPartitionVectors(t *testing.T) {
	for key, want := range map[string]uint32{"alpha": 13, "A": 0, "a": 2, ".": 10, "..": 7} {
		if got := Of(key); got != want {
			t.Errorf("Of(%q) = %d, want %d", key, got, want)
		}
	}
	sum, prefix := Hash([]byte("alpha"))
	if prefix != 2396255917 || fmt.Sprintf("%x", sum) != "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8" {
		t.Fatal("unexpected alpha hash")
	}
}

func TestReplicaSetDigest(t *testing.T) {
	got := ReplicaSetDigest(13, 1, "storage-4", []string{"storage-4", "storage-5", "storage-1"})
	if fmt.Sprintf("%x", got) != "134e1f10f3b4054828419310311b73a93a5af295c2e9e9bebcc4d04a1155b8b3" {
		t.Fatalf("digest = %x", got)
	}
}
