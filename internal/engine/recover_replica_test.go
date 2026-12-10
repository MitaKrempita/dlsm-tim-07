// Owner: Paja (CP2 area C).
//
// recover_replica_test.go checks that WAL replay keeps the replication
// identity of version 2 records (CP2 §12.1, §13 step 6) and that each
// engine profile accepts only its own record version (FORMAT.md
// "Identitet operacije u CP1 WAL zapisu").

package engine

import (
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"dlsm/internal/record"
	"dlsm/internal/wal"
)

func replicaFrame(t *testing.T, kind wal.Kind, seq int64, key, value string, partitionSequence uint64) []byte {
	t.Helper()
	id := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: partitionSequence}
	id.Digest[0] = byte(partitionSequence) // distinct per operation; the engine stores it as given
	b, err := wal.EncodeFrame(wal.Frame{Kind: kind, MutationSequence: seq, Key: []byte(key), Value: []byte(value), Replication: id})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRecoverReplicaKeepsIdentity(t *testing.T) {
	v := walVolume(wantInitialManifest,
		segmentPath(1), segmentBytes(1,
			replicaFrame(t, wal.KindPut, 1, "alpha", "A1", 1),
			replicaFrame(t, wal.KindDelete, 2, "beta", "", 2),
			replicaFrame(t, wal.KindPut, 3, "alpha", "A2", 3)),
	)
	root := filepath.Join(t.TempDir(), "data")
	v.build(t, root)
	e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
	e.cfg.Replica = true
	rs, err := e.recoverThrough(testContext(t), 11)
	if err != nil {
		t.Fatalf("recoverThrough(11) = %v", err)
	}
	t.Cleanup(func() { rs.release() })

	want := []string{"alpha@3=PUT:A2", "beta@2=DELETE"}
	if got := replayed(rs.immutable); !slices.Equal(got, want) {
		t.Fatalf("replayed %v, want %v", got, want)
	}
	for key, partitionSequence := range map[string]uint64{"alpha": 3, "beta": 2} {
		r, found := rs.immutable.Get([]byte(key))
		if !found || r.Replication == nil {
			t.Fatalf("%s: found %v, identity %v", key, found, r.Replication)
		}
		id := *r.Replication
		if id.PartitionID != 13 || id.Epoch != 1 || id.PartitionSequence != partitionSequence || id.Digest[0] != byte(partitionSequence) {
			t.Errorf("%s: identity %+v, want p13-e1-s%d", key, id, partitionSequence)
		}
	}
	if rs.nextSequence != 4 {
		t.Errorf("nextSequence %d, want 4", rs.nextSequence)
	}
}

// TestRecoverRecordVersionMustMatchProfile: a standalone volume with a
// version 2 frame and a replica volume with a version 1 frame are both
// FAILED, never replayed or skipped (I7). The version 2 frame fails the
// version 1 inner lengths (WAL_FRAME); the 32-byte version 1 frame is
// below the version 2 minimum of 83 (WAL_LENGTH_GUARD).
func TestRecoverRecordVersionMustMatchProfile(t *testing.T) {
	t.Run("version 2 in standalone", func(t *testing.T) {
		assertWALFailed(t, walVolume(wantInitialManifest,
			segmentPath(1), segmentBytes(1, replicaFrame(t, wal.KindPut, 1, "alpha", "A", 1))),
			CategoryWALFrame, "wal segment 1 corrupt at offset 24")
	})
	t.Run("version 1 in a replica", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "data")
		walVolume(wantInitialManifest, segmentPath(1), segmentBytes(1, putFrame(t, 1, "alpha", "A"))).build(t, root)
		e := newRecoveryEngine(t, root, &recoveryOpener{}, nil)
		e.cfg.Replica = true
		err := e.Recover(testContext(t))
		var fatal *FatalError
		if !errors.As(err, &fatal) || fatal.Code != CategoryWALLengthGuard {
			t.Fatalf("Recover = %v, want *FatalError %s", err, CategoryWALLengthGuard)
		}
		if s := e.cfg.Stats.Snapshot(); s.WALRecordsReplayed != 0 {
			t.Errorf("walRecordsReplayed %d, want 0", s.WALRecordsReplayed)
		}
	})
}
