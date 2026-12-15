// Vlasnik: Paja (oblast C).
//
// backup_test.go proverava logiku pomoćne replike (backup.go) nad pravim
// dnevnikom i pravim mehanizmom replike: PREPARE ne dira mehanizam (D4),
// COMMIT odgovara tek posle trajnog APPLIED, svaki red tabele CP2 §17.2
// bez promene skladišta, redosled granica i ponovljen COMMIT posle greške
// na svakoj granici bez druge primene (D7, CP2-REP-005, REP-010).

package replication

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"dlsm/internal/record"
	"dlsm/internal/replog"
)

// testPartitionOf je PI §16.2, nezavisno od produkcionog koda: prva četiri
// bajta SHA-256 ključa kao big-endian uint32, modulo 16. alpha, k8 i k35
// su u particiji 13, beta u 7.
func testPartitionOf(key []byte) uint32 {
	sum := sha256.Sum256(key)
	return binary.BigEndian.Uint32(sum[:4]) % 16
}

func newBackup(t *testing.T) (*Backup, *replica) {
	t.Helper()
	r := newReplica(t)
	t.Cleanup(func() { r.writer.Close(); r.eng.Close() })
	return &Backup{
		NodeID:      "storage-4",
		State:       replog.State{PartitionID: testPartition, Epoch: 1},
		Log:         r.writer,
		Engine:      r.eng,
		PartitionOf: testPartitionOf,
	}, r
}

func prepareReq(m mutation) PrepareRequest {
	return PrepareRequest{ID: m.id, Digest: m.digest, Kind: record.KindPut, Key: []byte(m.key), Value: []byte(m.value), RequestID: "req-1"}
}

func commitReq(m mutation) CommitRequest { return CommitRequest{ID: m.id, Digest: m.digest} }

// unchanged pokreće f i proverava da nije dopisan ni dnevnik ni WAL mehanizma.
func unchanged(t *testing.T, b *Backup, r *replica, name string, f func() (Ack, error)) (Ack, error) {
	t.Helper()
	size, before := b.Log.SizeBytes(), r.stats.Snapshot()
	ack, err := f()
	if b.Log.SizeBytes() != size {
		t.Errorf("%s: replication log written", name)
	}
	if r.stats.Snapshot().WALAppendAttempts != before.WALAppendAttempts {
		t.Errorf("%s: engine written", name)
	}
	return ack, err
}

func TestBackupPrepareThenCommit(t *testing.T) {
	b, r := newBackup(t)
	ctx := testCtx(t)
	m := put(t, 1, "k8", "V")

	before := r.stats.Snapshot()
	ack, err := b.Prepare(ctx, prepareReq(m), 1)
	if r.stats.Snapshot().WALAppendAttempts != before.WALAppendAttempts {
		t.Error("PREPARE called the engine (D4)")
	}
	if err != nil || ack.Status != StatusPrepared || ack.PreparedIndex != 1 || ack.CommitIndex != 0 || ack.NodeID != "storage-4" || ack.LogEnd != b.Log.SizeBytes() {
		t.Fatalf("Prepare = %+v, %v", ack, err)
	}
	if _, found := r.get("k8"); found {
		t.Fatal("PREPARE visible to a read (D4)")
	}

	ack, err = b.Commit(ctx, commitReq(m), 1)
	if err != nil || ack.Status != StatusCommitted || ack.CommitIndex != 1 || ack.AppliedIndex != 1 {
		t.Fatalf("Commit = %+v, %v", ack, err)
	}
	if v, found := r.get("k8"); !found || v != "V" {
		t.Fatalf("k8 = %q %v", v, found)
	}
	_, seq, _, _ := r.eng.LastApplied()
	if op, _ := b.State.Lookup(m.id); op.State != replog.OpApplied || op.LocalEngineSequence != seq {
		t.Errorf("op %+v, want APPLIED at %d", op, seq)
	}

	// Ono što je u memoriji je i na disku: skener daje isto stanje.
	if scan := r.restart(); scan.State.AppliedIndex != 1 || scan.State.CommitIndex != 1 || scan.State.PreparedIndex != 1 {
		t.Errorf("after restart %+v", scan.State)
	}
}

// TestBackupDuplicates: tačan duplikat u svakom stanju daje ALREADY_*,
// bez novog okvira i bez novog lokalnog rednog broja (CP2 §17.2, D7).
func TestBackupDuplicates(t *testing.T) {
	b, r := newBackup(t)
	ctx := testCtx(t)
	m := put(t, 1, "k8", "V")
	if _, err := b.Prepare(ctx, prepareReq(m), 1); err != nil {
		t.Fatal(err)
	}
	check := func(name, want string, f func() (Ack, error)) {
		t.Helper()
		ack, err := unchanged(t, b, r, name, f)
		if err != nil || ack.Status != want {
			t.Errorf("%s = %+v, %v; want %s", name, ack, err, want)
		}
	}
	check("PREPARE again", StatusAlreadyPrepared, func() (Ack, error) { return b.Prepare(ctx, prepareReq(m), 1) })
	if _, err := b.Commit(ctx, commitReq(m), 1); err != nil {
		t.Fatal(err)
	}
	check("PREPARE after apply", StatusAlreadyApplied, func() (Ack, error) { return b.Prepare(ctx, prepareReq(m), 1) })
	check("COMMIT again", StatusAlreadyApplied, func() (Ack, error) { return b.Commit(ctx, commitReq(m), 1) })
}

// TestBackupRejects: svaki red odbijanja iz CP2 §17.2 i §18.1 korak 2, bez
// promene dnevnika i mehanizma.
func TestBackupRejects(t *testing.T) {
	b, r := newBackup(t)
	ctx := testCtx(t)
	s1 := put(t, 1, "k8", "V")
	if _, err := b.Prepare(ctx, prepareReq(s1), 1); err != nil {
		t.Fatal(err)
	}
	conflicting := put(t, 1, "k8", "OTHER") // isti ID, drugi sadržaj, ispravan digest
	badDigest := prepareReq(put(t, 2, "k35", "W"))
	badDigest.Digest[0] ^= 0xFF
	wrongKey := put(t, 2, "beta", "B") // beta je u particiji 7
	deleteWithValue := prepareReq(put(t, 2, "k35", "W"))
	deleteWithValue.Kind = record.KindDelete
	otherPartition := put(t, 2, "k35", "W")
	otherPartition.id.PartitionID = 12

	cases := []struct {
		name     string
		call     func() (Ack, error)
		code     string
		protocol bool
	}{
		{"prepare conflict", func() (Ack, error) { return b.Prepare(ctx, prepareReq(conflicting), 1) }, CodeOperationConflict, true},
		{"prepare gap", func() (Ack, error) { return b.Prepare(ctx, prepareReq(put(t, 3, "k35", "W")), 1) }, CodeSequenceGap, false},
		{"prepare stale epoch", func() (Ack, error) { return b.Prepare(ctx, prepareReq(put(t, 2, "k35", "W")), 2) }, CodeStaleEpoch, false},
		{"prepare future epoch", func() (Ack, error) {
			m := put(t, 2, "k35", "W")
			m.id.Epoch = 2
			return b.Prepare(ctx, prepareReq(m), 1)
		}, CodeFutureEpoch, false},
		{"prepare other partition", func() (Ack, error) { return b.Prepare(ctx, prepareReq(otherPartition), 1) }, CodeInvalidPartition, false},
		{"key of another partition", func() (Ack, error) { return b.Prepare(ctx, prepareReq(wrongKey), 1) }, CodeInvalidPartition, false},
		{"digest does not match", func() (Ack, error) { return b.Prepare(ctx, badDigest, 1) }, CodeInvalidDigest, false},
		{"DELETE with a value", func() (Ack, error) { return b.Prepare(ctx, deleteWithValue, 1) }, CodeInvalidProtocolMessage, false},
		{"sequence 0", func() (Ack, error) {
			req := prepareReq(s1)
			req.ID.PartitionSequence = 0
			return b.Prepare(ctx, req, 1)
		}, CodeInvalidOperationID, false},
		{"commit without prepare", func() (Ack, error) { return b.Commit(ctx, commitReq(put(t, 2, "k35", "W")), 1) }, CodeMissingPrepare, false},
		{"commit other digest", func() (Ack, error) { return b.Commit(ctx, commitReq(conflicting), 1) }, CodeOperationConflict, true},
		{"commit stale epoch", func() (Ack, error) { return b.Commit(ctx, commitReq(s1), 2) }, CodeStaleEpoch, false},
	}
	for _, tc := range cases {
		_, err := unchanged(t, b, r, tc.name, tc.call)
		var rej *Reject
		if !errors.As(err, &rej) || rej.Code != tc.code || rej.ProtocolFailure != tc.protocol {
			t.Errorf("%s: %v, want %s (protocol failure %v)", tc.name, err, tc.code, tc.protocol)
		}
	}
	if b.State.PreparedIndex != 1 || b.State.CommitIndex != 0 {
		t.Errorf("state changed: %+v", b.State)
	}
}

// TestBackupCommitInOrder: COMMIT odluke idu redom, i kad postoje dve
// pripreme.
func TestBackupCommitInOrder(t *testing.T) {
	b, r := newBackup(t)
	ctx := testCtx(t)
	s1, s2 := put(t, 1, "k8", "V"), put(t, 2, "k35", "W")
	for _, m := range []mutation{s1, s2} {
		if _, err := b.Prepare(ctx, prepareReq(m), 1); err != nil {
			t.Fatal(err)
		}
	}
	_, err := unchanged(t, b, r, "commit s2 first", func() (Ack, error) { return b.Commit(ctx, commitReq(s2), 1) })
	var rej *Reject
	if !errors.As(err, &rej) || rej.Code != CodeSequenceGap {
		t.Fatalf("commit s2 first = %v, want SEQUENCE_GAP", err)
	}
	for _, m := range []mutation{s1, s2} {
		if ack, err := b.Commit(ctx, commitReq(m), 1); err != nil || ack.Status != StatusCommitted {
			t.Fatalf("commit %s = %+v, %v", m.id, ack, err)
		}
	}
	if b.State.AppliedIndex != 2 {
		t.Errorf("applied %d, want 2", b.State.AppliedIndex)
	}
}

// TestBackupBoundaries: granice se dostižu redom PREPARE force → odgovor,
// COMMIT force → primena → oznaka → odgovor (CP2 §18.1, §29.1).
func TestBackupBoundaries(t *testing.T) {
	var got []string
	hit = func(_ context.Context, name string) error { got = append(got, name); return nil }
	t.Cleanup(func() { hit = defaultHit })
	b, _ := newBackup(t)
	ctx := testCtx(t)
	m := put(t, 1, "k8", "V")
	if _, err := b.Prepare(ctx, prepareReq(m), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Commit(ctx, commitReq(m), 1); err != nil {
		t.Fatal(err)
	}
	want := []string{fpAfterPrepareForce, fpAfterCommitForce, fpAfterLocalApply, fpAfterAppliedMark}
	if !slices.Equal(got, want) {
		t.Fatalf("boundaries %v, want %v", got, want)
	}
}

var defaultHit = hit

// TestBackupCommitRetryAfterFailure: greška na granici posle force-a
// COMMIT-a ili posle primene ne poništava ništa; ponovljen COMMIT (nova
// poruka, ista operacija) dovršava korake bez druge primene u mehanizam.
func TestBackupCommitRetryAfterFailure(t *testing.T) {
	for _, boundary := range []string{fpAfterCommitForce, fpAfterLocalApply} {
		t.Run(boundary, func(t *testing.T) {
			injected := errors.New("injected")
			hit = func(_ context.Context, name string) error {
				if name == boundary {
					return injected
				}
				return nil
			}
			t.Cleanup(func() { hit = defaultHit })
			b, r := newBackup(t)
			ctx := testCtx(t)
			m := put(t, 1, "k8", "V")
			if _, err := b.Prepare(ctx, prepareReq(m), 1); err != nil {
				t.Fatal(err)
			}
			applications := 0
			onApplied := func() { applications++ }
			if _, err := b.CommitObserved(ctx, commitReq(m), 1, onApplied); !errors.Is(err, injected) {
				t.Fatalf("first commit = %v", err)
			}
			if b.State.CommitIndex != 1 || b.State.AppliedIndex != 0 {
				t.Fatalf("after failure: commit %d applied %d", b.State.CommitIndex, b.State.AppliedIndex)
			}
			if (applications == 1) != (boundary == fpAfterLocalApply) {
				t.Fatalf("applications %d at %s", applications, boundary)
			}
			hit = defaultHit
			ack, err := b.CommitObserved(ctx, commitReq(m), 1, onApplied)
			if applications != 1 {
				t.Fatalf("applications after retry: %d", applications)
			}
			if err != nil || ack.Status != StatusCommitted || ack.AppliedIndex != 1 {
				t.Fatalf("retry = %+v, %v", ack, err)
			}
			if s := r.stats.Snapshot(); s.WALForcesSucceeded != 1 {
				t.Errorf("engine forces %d, want 1: applied exactly once", s.WALForcesSucceeded)
			}
			_, seq, _, _ := r.eng.LastApplied()
			if op, _ := b.State.Lookup(m.id); op.LocalEngineSequence != seq {
				t.Errorf("APPLIED at %d, engine applied at %d", op.LocalEngineSequence, seq)
			}
		})
	}
}

// TestBackupProgress: napredak je trajni napredak, ne poslednja poruka.
func TestBackupProgress(t *testing.T) {
	b, _ := newBackup(t)
	ctx := testCtx(t)
	m := put(t, 1, "k8", "V")
	if _, err := b.Prepare(ctx, prepareReq(m), 1); err != nil {
		t.Fatal(err)
	}
	p := b.Progress()
	if p.PreparedIndex != 1 || p.CommitIndex != 0 || p.AppliedIndex != 0 || p.NodeID != "storage-4" || p.LogEnd != b.Log.SizeBytes() {
		t.Fatalf("progress %+v", p)
	}
}
