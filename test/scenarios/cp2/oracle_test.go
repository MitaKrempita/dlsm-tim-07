package cp2

import (
	"reflect"
	"slices"
	"testing"

	"dlsm/test/harness"
)

func TestIndependentOracle(t *testing.T) {
	op := harness.OperationID{PartitionID: partition("alpha"), Epoch: 1, PartitionSequence: 42}
	if op.PartitionID != 13 || !slices.Equal(replicas(13), []string{"storage-4", "storage-5", "storage-1"}) {
		t.Fatal("wrong placement")
	}
	if mutationDigest(op, "alpha", []byte("A"), false) != "10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d" {
		t.Fatal("wrong digest")
	}
	if mutationDigest(op, "alpha", nil, true) == mutationDigest(op, "alpha", []byte{}, false) {
		t.Fatal("empty PUT treated as tombstone")
	}
	for p := range uint32(16) {
		if partition(keyFor(harness.NewGen(42), p)) != p {
			t.Fatal(p)
		}
	}
}

func TestQuorumOracle(t *testing.T) {
	op := harness.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 42}
	var s snapshot
	for i := range s {
		s[i] = &harness.ReplicationStatus{NodeID: storage(i), Partitions: []harness.ReplicaStatus{{
			PartitionID: 13, OperationDigest: "digest", NextPartitionSequence: new(uint64(43)),
			QuorumReplicaIDs: []string{"storage-4", "storage-1"}, ProgressIndices: harness.ProgressIndices{Applied: 42},
		}}}
	}
	if err := checkQuorum(s, op, "digest"); err != nil {
		t.Fatal(err)
	}
	s[0].Replica(13).Applied--
	if checkQuorum(s, op, "digest") == nil {
		t.Fatal("success on one applied copy")
	}
	s[0].Replica(13).Applied++
	s[0].Replica(13).OperationDigest = "wrong"
	if checkQuorum(s, op, "digest") == nil {
		t.Fatal("success on unrelated mutation")
	}
	s[3].Replica(13).QuorumReplicaIDs = []string{"storage-4", "storage-4"}
	if checkQuorum(s, op, "digest") == nil {
		t.Fatal("counted duplicate")
	}
}

func TestDisturbancePlan(t *testing.T) {
	for _, seed := range []uint64{12345, 42, 98765} {
		plan := schedule(harness.NewGen(seed), 1000, 100)
		if len(plan) != 100 || !reflect.DeepEqual(plan, schedule(harness.NewGen(seed), 1000, 100)) {
			t.Fatal("not repeatable")
		}
		partitions := map[uint32]bool{}
		actions := map[string]bool{}
		for i, step := range plan {
			if step.Index != i*10 || step.Partition >= 16 || step.Backup < 1 || step.Backup > 2 {
				t.Fatal(step)
			}
			partitions[step.Partition] = true
			actions[step.Action] = true
		}
		if len(partitions) != 16 || len(actions) != 4 {
			t.Fatalf("%d: missing partitions or actions", seed)
		}
	}
}

func TestPauseBoundaryRejectsEarlyProgress(t *testing.T) {
	op := harness.OperationID{PartitionID: 0, Epoch: 1, PartitionSequence: 1}
	var before, during snapshot
	for i := range before {
		before[i] = &harness.ReplicationStatus{NodeID: storage(i), Partitions: []harness.ReplicaStatus{{PartitionID: 0}}, Stats: map[string]int64{}}
		during[i] = &harness.ReplicationStatus{NodeID: storage(i), Partitions: []harness.ReplicaStatus{{PartitionID: 0}}, Stats: map[string]int64{}}
	}
	owner := during[0].Replica(0)
	owner.Prepared = 1
	owner.OperationDigest = "digest"
	if err := pausedMutation(primaryPrepare, op, "digest", 0, before, during); err != nil {
		t.Fatal(err)
	}
	backup := during[1].Replica(0)
	backup.Prepared = 1
	backup.OperationDigest = "digest"
	if pausedMutation(primaryPrepare, op, "digest", 0, before, during) == nil {
		t.Fatal("premature backup PREPARE")
	}
	if err := pausedMutation(primaryPrepareQuorum, op, "digest", 0, before, during); err != nil {
		t.Fatal(err)
	}
	owner.Committed = 1
	if pausedMutation(backupPrepare, op, "digest", 1, before, during) == nil {
		t.Fatal("premature COMMIT")
	}
	backup.Committed = 1
	backup.LocalEngine.LastDurable = 1
	during[1].Stats["replicationOperationsApplied"] = 1
	if err := pausedMutation(backupApply, op, "digest", 1, before, during); err != nil {
		t.Fatal(err)
	}
	backup.Applied = 1
	if pausedMutation(backupApply, op, "digest", 1, before, during) == nil {
		t.Fatal("premature APPLIED")
	}
	owner.PeerProgress = []harness.PeerProgress{{NodeID: storage(1), ProgressIndices: backup.ProgressIndices}}
	if pausedMutation(backupApplied, op, "digest", 1, before, during) == nil {
		t.Fatal("premature acknowledgement")
	}
}

func TestJournalBoundary(t *testing.T) {
	op := harness.OperationID{PartitionID: 0, Epoch: 1, PartitionSequence: 1}
	before := harness.ReplicaStatus{LogEnd: new(int64(73))}
	during := before
	r := &harness.JournalRecord{OperationID: op, Offset: 73, RecordType: "PREPARE", Length: 120, OperationDigest: "digest"}
	test := func(name string, valid bool) {
		t.Helper()
		err := journalBoundary(name, "PREPARE", r, harness.JournalAttempt{Operation: op, Digest: "digest", KeyLength: 44}, &before, &during)
		if (err == nil) != valid {
			t.Fatalf("%s: valid=%t err=%v", name, valid, err)
		}
	}
	test(journalAppend, true)
	r.BytesWritten = 120
	test(journalAppend, false)
	test(journalSync, true)
	test(journalPublish, false)
	r.Forced = true
	test(journalSync, false)
	test(journalPublish, true)
	during.Prepared = 1
	test(journalPublish, false)
}

func TestCampaignCoverage(t *testing.T) {
	proofs := map[string]int{}
	for _, name := range campaignRequirements() {
		if proofs[name] != 0 {
			t.Fatalf("duplicate %q", name)
		}
		proofs[name] = 1
	}
	if len(proofs) != 27 || campaignCoverage(proofs) != nil {
		t.Fatalf("requirements: %v", proofs)
	}
	for name := range proofs {
		proofs[name] = 0
		if campaignCoverage(proofs) == nil {
			t.Fatalf("accepted missing %q", name)
		}
		proofs[name] = 1
	}
}

func convergedExample() (snapshot, [16]uint64) {
	var s snapshot
	var seq [16]uint64
	for i := range s {
		s[i] = &harness.ReplicationStatus{NodeID: storage(i), Lifecycle: "READY"}
	}
	for p := range seq {
		seq[p] = uint64(p + 1)
		progress := harness.ProgressIndices{Prepared: seq[p], Committed: seq[p], Applied: seq[p]}
		for j := range 3 {
			r := harness.ReplicaStatus{PartitionID: uint32(p), Role: "BACKUP", ProgressIndices: progress,
				OperationDigest: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
			if j == 0 {
				r.Role = "PRIMARY"
				r.NextPartitionSequence = new(seq[p] + 1)
				for k := 1; k <= 2; k++ {
					r.PeerProgress = append(r.PeerProgress, harness.PeerProgress{NodeID: storage(p + k), ProgressIndices: progress})
				}
			}
			r.LogEnd = new(int64(123))
			r.LogDigest = r.OperationDigest
			r.State = r.Role + "_READY"
			r.LocalEngine.LastDurable, r.LocalEngine.LastAccepted = 42, 42
			node := s[(p+j)%5]
			node.Partitions = append(node.Partitions, r)
		}
	}
	return s, seq
}

func TestBeforeRestartRequiresEveryReplica(t *testing.T) {
	s, seq := convergedExample()
	if err := convergedPrefix(s, seq); err != nil {
		t.Fatal(err)
	}
	backup := s[2].Replica(15)
	backup.Applied--
	if convergedPrefix(s, seq) == nil {
		t.Fatal("accepted lagging third replica")
	}
	backup.Applied++
	backup.OperationDigest = "other"
	if convergedPrefix(s, seq) == nil {
		t.Fatal("accepted wrong digest")
	}
	backup.OperationDigest = s[0].Replica(15).OperationDigest
	s[0].Replica(15).PeerProgress[1].Applied--
	if convergedPrefix(s, seq) == nil {
		t.Fatal("accepted missing acknowledgement")
	}
}

func TestJournalPauseAfterPreviousEffects(t *testing.T) {
	a := harness.JournalAttempt{Start: 70, RequestID: "put", KeyLength: 5, ValueLength: 1, Operation: harness.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 2}, Digest: "digest"}
	before := harness.ReplicaStatus{LogEnd: &a.Start, ProgressIndices: harness.ProgressIndices{Prepared: 1, Committed: 1, Applied: 1}}
	before.LocalEngine.LastAccepted, before.LocalEngine.LastDurable = 19, 19
	for _, kind := range []string{"COMMIT", "APPLIED"} {
		for _, hook := range []string{journalAppend, journalSync, journalPublish} {
			r := &harness.JournalRecord{RecordType: kind, OperationID: a.Operation, OperationDigest: a.Digest, Forced: hook == journalPublish}
			r.Offset, r.Length = a.Frame(kind)
			if hook != journalAppend {
				r.BytesWritten = r.Length
			}
			during := before
			during.Prepared++
			if kind == "APPLIED" {
				during.Committed++
				during.LocalEngine.LastAccepted++
				during.LocalEngine.LastDurable++
			}
			if err := journalBoundary(hook, kind, r, a, &before, &during); err != nil {
				t.Fatal(kind, hook, err)
			}
			if kind == "APPLIED" {
				during.Applied++
			} else {
				during.Committed++
			}
			if journalBoundary(hook, kind, r, a, &before, &during) == nil {
				t.Fatal("accepted premature publication", hook, kind)
			}
		}
	}
}
