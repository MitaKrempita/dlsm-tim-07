// Owner: Paja (CP2 area C).
//
// apply_test.go checks ApplyCommitted (apply.go, CP2 §12.2) on a real
// replica engine over a temporary directory: every outcome of the rules,
// refusals and duplicates without a WAL byte or a local sequence
// (CP2-REP-010), the identity after a restart, also when the last
// operation is only in an SSTable (which carries it, area E).

package engine

import (
	"errors"
	"testing"

	"dlsm/internal/record"
)

func replicaConfig(t *testing.T) Config {
	t.Helper()
	cfg := testConfig(t)
	cfg.NodeID = "storage-4"
	cfg.Replica = true
	return cfg
}

// op is p13-e<epoch>-s<partitionSequence>; tag makes digests differ.
func op(epoch, partitionSequence uint64, tag byte) record.Replication {
	id := record.Replication{PartitionID: 13, Epoch: epoch, PartitionSequence: partitionSequence}
	id.Digest[0], id.Digest[1] = byte(partitionSequence), tag
	return id
}

// noWrite runs f and fails if it touched the WAL or used a sequence.
func noWrite(t *testing.T, e *Engine, name string, f func() error, want error) {
	t.Helper()
	before := e.cfg.Stats.Snapshot()
	next := *e.Status().NextSequence
	if err := f(); !errors.Is(err, want) {
		t.Errorf("%s: %v, want %v", name, err, want)
	}
	after := e.cfg.Stats.Snapshot()
	if after.WALAppendAttempts != before.WALAppendAttempts || after.WALBytesWritten != before.WALBytesWritten {
		t.Errorf("%s: touched the WAL", name)
	}
	if got := *e.Status().NextSequence; got != next {
		t.Errorf("%s: nextSequence %d, want %d (no sequence used)", name, got, next)
	}
}

func TestApplyCommittedRules(t *testing.T) {
	cfg := replicaConfig(t)
	e := readyEngine(t, cfg)
	ctx := testContext(t)
	apply := func(id record.Replication, kind record.Kind, key, value string) (ApplyResult, error) {
		return e.ApplyCommitted(ctx, id, kind, []byte(key), []byte(value))
	}

	if _, _, ok, err := e.LastApplied(); ok || err != nil {
		t.Fatalf("new engine: LastApplied ok=%v err=%v", ok, err)
	}
	res, err := apply(op(1, 1, 0), record.KindPut, "alpha", "A")
	if err != nil || res != (ApplyResult{ApplyApplied, 1}) {
		t.Fatalf("s1 = %+v, %v", res, err)
	}

	// The exact duplicate: same result, no WAL byte, no sequence.
	var dup ApplyResult
	noWrite(t, e, "duplicate", func() error {
		var err error
		dup, err = apply(op(1, 1, 0), record.KindPut, "alpha", "A")
		return err
	}, nil)
	if dup != (ApplyResult{ApplyAlreadyApplied, 1}) {
		t.Errorf("duplicate = %+v, want ALREADY_APPLIED at sequence 1", dup)
	}

	refusals := []struct {
		name string
		id   record.Replication
		want error
	}{
		{"same ID, other digest", op(1, 1, 9), ErrOperationConflict},
		{"gap", op(1, 3, 0), ErrSequenceGap},
		{"future epoch", op(2, 2, 0), ErrFutureEpoch},
		{"other partition", record.Replication{PartitionID: 12, Epoch: 1, PartitionSequence: 2}, ErrPartitionMismatch},
		{"partition 16", record.Replication{PartitionID: 16, Epoch: 1, PartitionSequence: 2}, ErrInvalidArgument},
		{"epoch 0", op(0, 2, 0), ErrInvalidArgument},
		{"partitionSequence 0", op(1, 0, 0), ErrInvalidArgument},
	}
	for _, r := range refusals {
		noWrite(t, e, r.name, func() error { _, err := apply(r.id, record.KindPut, "beta", "B"); return err }, r.want)
	}
	noWrite(t, e, "Put on a replica", func() error { return e.Put(ctx, []byte("beta"), []byte("B")) }, ErrWrongProfile)
	noWrite(t, e, "Delete on a replica", func() error { return e.Delete(ctx, []byte("alpha")) }, ErrWrongProfile)

	// The next operations: a DELETE (its value ignored) and an empty PUT.
	if res, err := apply(op(1, 2, 0), record.KindDelete, "alpha", "ignored"); err != nil || res != (ApplyResult{ApplyApplied, 2}) {
		t.Fatalf("s2 = %+v, %v", res, err)
	}
	if res, err := apply(op(1, 3, 0), record.KindPut, "empty", ""); err != nil || res != (ApplyResult{ApplyApplied, 3}) {
		t.Fatalf("s3 = %+v, %v", res, err)
	}
	noWrite(t, e, "older operation", func() error { _, err := apply(op(1, 1, 0), record.KindPut, "alpha", "A"); return err }, ErrOldOperation)

	if _, found := mustGet(t, e, "alpha"); found {
		t.Error("alpha visible after the applied DELETE")
	}
	if v, found := mustGet(t, e, "empty"); !found || len(v) != 0 {
		t.Errorf("empty = %q %v, want the empty value", v, found)
	}
	id, seq, ok, err := e.LastApplied()
	if !ok || err != nil || id != op(1, 3, 0) || seq != 3 {
		t.Errorf("LastApplied = %+v %d %v %v, want s3 at 3", id, seq, ok, err)
	}
	if s := cfg.Stats.Snapshot(); s.WALForcesSucceeded != 3 {
		t.Errorf("walForcesSucceeded %d, want 3: one per applied operation", s.WALForcesSucceeded)
	}
}

// TestApplyCommittedAfterRestart is the narrow boundary of CP2 §12.2: the
// engine's force is done, the APPLIED marker may be missing, the process
// restarts. Recovery finds the identity in the WAL, and the same operation
// again is ALREADY_APPLIED without a second local sequence (CP2-REP-010).
func TestApplyCommittedAfterRestart(t *testing.T) {
	cfg := replicaConfig(t)
	e := readyEngine(t, cfg)
	ctx := testContext(t)
	for s := uint64(1); s <= 2; s++ {
		if _, err := e.ApplyCommitted(ctx, op(1, s, 0), record.KindPut, []byte("alpha"), []byte{byte(s)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = readyEngine(t, cfg)
	id, seq, ok, err := e.LastApplied()
	if !ok || err != nil || id != op(1, 2, 0) || seq != 2 {
		t.Fatalf("LastApplied after restart = %+v %d %v %v, want s2 at 2", id, seq, ok, err)
	}
	var res ApplyResult
	noWrite(t, e, "duplicate after restart", func() error {
		var err error
		res, err = e.ApplyCommitted(ctx, op(1, 2, 0), record.KindPut, []byte("alpha"), []byte{2})
		return err
	}, nil)
	if res != (ApplyResult{ApplyAlreadyApplied, 2}) {
		t.Errorf("duplicate after restart = %+v, want ALREADY_APPLIED at 2", res)
	}
	if res, err := e.ApplyCommitted(ctx, op(1, 3, 0), record.KindPut, []byte("beta"), []byte("B")); err != nil || res != (ApplyResult{ApplyApplied, 3}) {
		t.Errorf("s3 after restart = %+v, %v", res, err)
	}
}

// TestApplyCommittedStandaloneRefused: a standalone engine is written only
// through Put and Delete.
func TestApplyCommittedStandaloneRefused(t *testing.T) {
	e := readyEngine(t, testConfig(t))
	noWrite(t, e, "ApplyCommitted on standalone", func() error {
		_, err := e.ApplyCommitted(testContext(t), op(1, 1, 0), record.KindPut, []byte("alpha"), []byte("A"))
		return err
	}, ErrWrongProfile)
}

// TestApplyCommittedKnownAfterFlush: once the last operation is only in an
// SSTable, a restarted engine still knows it, because the table of a
// replica engine carries the identity of every record (sstable format
// version 2, area E): the duplicate is ALREADY_APPLIED at the same local
// sequence and the next operation applies. The same holds after a
// compaction, which keeps the newest version of every key with its
// identity.
func TestApplyCommittedKnownAfterFlush(t *testing.T) {
	cfg := replicaConfig(t)
	e := readyEngine(t, cfg)
	ctx := testContext(t)
	apply := func(s uint64) {
		t.Helper()
		if res, err := e.ApplyCommitted(ctx, op(1, s, 0), record.KindPut, []byte{'k', byte('0' + s)}, []byte{byte(s)}); err != nil || res != (ApplyResult{ApplyApplied, int64(s)}) {
			t.Fatalf("s%d = %+v, %v", s, res, err)
		}
	}
	for s := uint64(1); s <= 3; s++ {
		apply(s)
	}
	if _, err := e.Maintenance().Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Still known in memory: flush does not forget it.
	if _, _, ok, err := e.LastApplied(); !ok || err != nil {
		t.Fatalf("after flush: ok=%v err=%v", ok, err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e = readyEngine(t, cfg)
	if id, seq, ok, err := e.LastApplied(); !ok || err != nil || id != op(1, 3, 0) || seq != 3 {
		t.Fatalf("LastApplied after flush and restart = %+v %d %v %v, want s3 at 3", id, seq, ok, err)
	}
	var res ApplyResult
	noWrite(t, e, "duplicate of the flushed operation", func() error {
		var err error
		res, err = e.ApplyCommitted(ctx, op(1, 3, 0), record.KindPut, []byte("k3"), []byte{3})
		return err
	}, nil)
	if res != (ApplyResult{ApplyAlreadyApplied, 3}) {
		t.Errorf("duplicate = %+v, want ALREADY_APPLIED at 3", res)
	}
	apply(4)
	// A second table, then one compacted table (manual compaction needs two).
	if _, err := e.Maintenance().Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if res, err := e.Maintenance().Compact(ctx); err != nil || res.OutputTableID == nil {
		t.Fatalf("Compact = %+v, %v", res, err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = readyEngine(t, cfg)
	if id, seq, ok, err := e.LastApplied(); !ok || err != nil || id != op(1, 4, 0) || seq != 4 {
		t.Fatalf("LastApplied after compaction and restart = %+v %d %v %v, want s4 at 4", id, seq, ok, err)
	}
	apply(5)
}

func TestRecoverApplied(t *testing.T) {
	s5 := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: 5}
	s6 := &record.Replication{PartitionID: 13, Epoch: 1, PartitionSequence: 6}
	cases := []struct {
		name     string
		flushed  int64
		last     *record.Replication
		lastSeq  int64
		table    *record.Replication
		tableSeq int64
		want     appliedState
	}{
		{"new engine", 0, nil, 0, nil, 0, appliedState{known: true}},
		{"last frame above the flush", 7, s6, 9, s5, 7, appliedState{true, s6, 9}},
		{"last frame is the flushed one", 9, s5, 9, s5, 9, appliedState{true, s5, 9}},
		{"last frame below the flush, table holds the top", 10, s5, 9, s6, 10, appliedState{true, s6, 10}},
		{"no frame, tables published", 10, nil, 0, s6, 10, appliedState{true, s6, 10}},
		{"tables below the manifest's flush mark", 10, nil, 0, s6, 9, appliedState{}},
		{"flushed, but no frame and no table", 10, nil, 0, nil, 0, appliedState{}},
	}
	for _, tc := range cases {
		if got := recoverApplied(tc.flushed, tc.last, tc.lastSeq, tc.table, tc.tableSeq); got != tc.want {
			t.Errorf("%s: %+v, want %+v", tc.name, got, tc.want)
		}
	}
}
