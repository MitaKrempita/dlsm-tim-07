// Owner: Fića. Healthy-cluster PAUSE boundaries (CP2 §32.6).
package cp2

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
)

const (
	journalAppend   = "replication.journal.before-record-append"
	journalSync     = "replication.journal.after-record-append.before-sync"
	journalPublish  = "replication.journal.after-sync.before-state-publish"
	convergenceHook = "replication.convergence.before-retry"

	routeHook            = "routing.after-map-snapshot.before-forward"
	localScanHook        = "scan.after-snapshot.before-merge"
	scanHook             = "scan.distributed.after-subresponses.before-merge"
	primaryPrepare       = "replication.primary.after-prepare-force.before-send"
	primaryPrepareQuorum = "replication.primary.after-prepare-quorum.before-commit"
	primaryCommit        = "replication.primary.after-commit-force.before-local-apply"
	primaryApply         = "replication.primary.after-local-apply.before-applied-marker"
	primaryApplied       = "replication.primary.after-applied-marker.before-commit-send"
	primaryQuorum        = "replication.primary.after-response-quorum.before-client-response"
	backupPrepare        = "replication.replica.after-prepare-force.before-response"
	backupCommit         = "replication.replica.after-commit-force.before-local-apply"
	backupApply          = "replication.replica.after-local-apply.before-applied-marker"
	backupApplied        = "replication.replica.after-applied-marker.before-response"
)

var healthyPauses = []string{
	routeHook, primaryPrepare, primaryPrepareQuorum, primaryCommit, primaryApply, primaryApplied, primaryQuorum,
	backupPrepare, backupCommit, backupApply, backupApplied, localScanHook, scanHook,
	journalAppend, journalSync, journalPublish,
}

func campaignRequirements() []string {
	required := []string{"DELAY_REQUEST", "DELAY_RESPONSE", "DUPLICATE_REQUEST", "DROP_RESPONSE",
		"RETURN_ERROR:" + routeHook, "RETURN_ERROR:" + scanHook,
		"PAUSE:metadata.after-bootstrap-commit.before-response",
		"PAUSE:" + convergenceHook,
		"IO_ERROR:replication.journal.before-record-append",
		"IO_ERROR:replication.journal.after-record-append.before-sync", "clean-restart"}
	for _, name := range healthyPauses {
		required = append(required, "PAUSE:"+name)
	}
	return required
}

func campaignCoverage(c map[string]int) error {
	required := campaignRequirements()
	var missing []string
	for _, name := range required {
		if c[name] <= 0 {
			missing = append(missing, name)
		}
	}
	if len(missing) != 0 {
		return scenarios.Fail("coverage", "missing observed boundaries: %s", strings.Join(missing, ", "))
	}
	return nil
}

// All hooks start after the last operation has converged. Comparing engine
// deltas with the previous local sequence avoids equating sequence spaces.
func pausedMutation(name string, op harness.OperationID, digest string, target int, before, during snapshot) error {
	p, seq := op.PartitionID, op.PartitionSequence
	owner := primary(p)
	at := during[target].Replica(p)
	prev := before[target].Replica(p)
	if at == nil || prev == nil || seq == 0 {
		return errors.New("missing paused replica")
	}
	expected := harness.ProgressIndices{Prepared: seq, Committed: seq - 1, Applied: seq - 1}
	var applied int64
	switch name {
	case primaryPrepare, primaryPrepareQuorum, backupPrepare:
	case primaryCommit, backupCommit:
		expected.Committed = seq
	case primaryApply, backupApply:
		expected.Committed = seq
		applied = 1
	case primaryApplied, primaryQuorum, backupApplied:
		expected.Committed, expected.Applied = seq, seq
		applied = 1
	default:
		return fmt.Errorf("unknown mutation hook %s", name)
	}
	if at.ProgressIndices != expected || at.OperationDigest != digest ||
		at.LocalEngine.LastDurable != prev.LocalEngine.LastDurable+applied ||
		during[target].Stats["replicationOperationsApplied"]-before[target].Stats["replicationOperationsApplied"] != applied {
		return fmt.Errorf("%s: wrong published indices, digest, local sequence or apply counter on %s", name, storage(target))
	}
	prim := during[owner].Replica(p)
	if prim == nil {
		return errors.New("missing primary")
	}
	if name == primaryQuorum {
		return checkQuorum(during, op, digest)
	}
	if during[owner].Stats["replicationQuorumCompletions"] != before[owner].Stats["replicationQuorumCompletions"] {
		return errors.New("premature quorum")
	}
	if target != owner {
		if name == backupPrepare && prim.Committed >= seq {
			return errors.New("commit before PREPARE reply")
		}
		for _, peer := range prim.PeerProgress {
			if peer.NodeID == storage(target) && ((name == backupPrepare && peer.Prepared >= seq) || peer.Applied >= seq) {
				return errors.New("primary counted an acknowledgement before delivery")
			}
		}
		return nil
	}
	prepared := 0
	for j := 1; j <= 2; j++ {
		b := during[(owner+j)%5].Replica(p)
		if b == nil || b.Committed >= seq || b.Prepared > seq {
			return errors.New("unexpected backup commit or progress")
		}
		if b.Prepared == seq {
			if b.OperationDigest != digest {
				return errors.New("prepared digest mismatch")
			}
			prepared++
		}
	}
	if (name == primaryPrepare && prepared != 0) || (name != primaryPrepare && prepared == 0) {
		return errors.New("wrong prepared set at primary boundary")
	}
	return nil
}

func (f *fixture) pause(name string, key, other string, value []byte) error {
	f.env.Phase(name)
	p := partition(key)
	op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: f.sequences[p] + 1}
	owner := primary(p)
	entry := (owner + 3) % 5
	node := owner
	scan := name == localScanHook || name == scanHook
	req := harness.PutRequest(key, value)
	if scan {
		req = harness.ScanRequest("a", "z", 1000)
	}
	id, index := f.env.Case.IDs.Reserve()
	f.env.RecordOperation(int64(index))
	f.env.RecordID("requestId", id)
	filters := &harness.FailpointFilters{PartitionID: harness.Int64(int64(p)), RequestID: &id}
	switch {
	case name == routeHook:
		node = entry
	case name == scanHook:
		node = entry
		filters.PartitionID = nil
	case name == localScanHook:
		// A subscan may use its own ID. The partition and the single
		// outstanding scan uniquely identify the local operation.
		filters.RequestID = nil
	default:
		filters.OperationID = &op
		if strings.HasPrefix(name, "replication.journal.") {
			filters.RecordType = harness.String(f.env.Params.String("pause-record"))
		}
		if strings.HasPrefix(name, "replication.replica.") {
			node = (owner + int(f.env.Params.Int("backup-offset"))) % 5
		}
	}
	targets := []int{node}
	if node != owner && node != entry {
		// Hold both acknowledgements. Otherwise a different backup could
		// legitimately have already completed the client quorum.
		targets = append(targets, (owner+3-int(f.env.Params.Int("backup-offset")))%5)
	}
	for _, n := range targets {
		if _, err := f.nodes[n].ArmFailpoint(f.ctx, id, harness.FailpointRule{Name: name, Action: harness.ActionPause,
			Filters: filters, PauseTimeoutMs: harness.Int64(10000)}); err != nil {
			return err
		}
	}
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	pending := f.nodes[entry].Send(f.ctx, req.WithRequestID(id).WithTimeoutMs(10000))
	status, err := harness.WaitToken(f.ctx, f.nodes[node], nil, id)
	if err != nil {
		return err
	}
	if status.Token != id || status.Name != name || status.State != harness.TokenTriggered || status.TriggerCount != 1 {
		return errors.New("pause is not active")
	}
	during, err := f.snapshot()
	if err != nil {
		return err
	}
	statusFile := f.statusFile()
	digest := mutationDigest(op, key, value, false)
	switch {
	case strings.HasPrefix(name, "replication.journal."):
		attempt := harness.JournalAttempt{RequestID: id, Operation: op, Digest: digest, KeyLength: len(key), ValueLength: len(value)}
		if err := journalBoundary(name, *filters.RecordType, status.LastJournalRecord, attempt, before[owner].Replica(p), during[owner].Replica(p)); err != nil {
			return err
		}
		if *filters.RecordType == "PREPARE" {
			for j := 1; j <= 2; j++ {
				if during[(owner+j)%5].Replica(p).Prepared >= op.PartitionSequence {
					return errors.New("backup prepared before primary published")
				}
			}
		} else {
			prior := primaryPrepareQuorum
			if *filters.RecordType == "APPLIED" {
				prior = primaryApply
			}
			if err := pausedMutation(prior, op, digest, owner, before, during); err != nil {
				return err
			}
		}
	case name == routeHook:
		route := status.LastRoute
		if route == nil || route.RequestID != id || route.PartitionID == nil || *route.PartitionID != p ||
			route.MetadataRevision != before[entry].MetadataRevision || route.Epoch != before[owner].Replica(p).Epoch ||
			route.PrimaryNodeID != storage(owner) {
			return errors.New("missing or incorrect routing decision before forwarding")
		}
		if during[entry].Stats["routesForwarded"] != before[entry].Stats["routesForwarded"] {
			return errors.New("premature forwarding")
		}
		for n := range before {
			if !reflect.DeepEqual(before[n].Partitions, during[n].Partitions) {
				return errors.New("state changed before forwarding")
			}
		}
	case scan:
		if during[entry].Stats["distributedScansSucceeded"] != before[entry].Stats["distributedScansSucceeded"] ||
			during[entry].Stats["distributedScansFailed"] != before[entry].Stats["distributedScansFailed"] {
			return errors.New("premature scan outcome")
		}
		if name == scanHook {
			var received int64
			for n := range before {
				received += during[n].Stats["partitionSubscansReceived"] - before[n].Stats["partitionSubscansReceived"]
			}
			if received != 16 {
				return fmt.Errorf("before merge: %d/16 replies", received)
			}
		}
	default:
		if err := pausedMutation(name, op, digest, node, before, during); err != nil {
			return err
		}
	}
	// A real GET must complete on the same ingress while the other
	// partition is paused. All success and absence checks use the model.
	if partition(other) == p {
		return errors.New("progress probe must target a different partition")
	}
	if _, err := f.point(node, harness.GetRequest(other)); err != nil {
		return err
	}
	select {
	case <-pending.Done():
		return errors.New("public response before pause was released")
	default:
	}
	if err := f.nodes[node].ReleasePause(f.ctx, status); err != nil {
		return err
	}
	for _, n := range targets {
		if _, err := f.nodes[n].DeleteFailpoint(f.ctx, id); err != nil {
			return err
		}
	}
	res := pending.Wait()
	if err := res.Expect(200, ""); err != nil {
		return err
	}
	if scan {
		if err := f.checkScan(entry, res); err != nil {
			return err
		}
	} else {
		f.want[entry]["routesForwarded"]++
		if err := f.acceptMutation(req, op, digest, nil); err != nil {
			return err
		}
	}
	if _, err := f.point(entry, harness.GetRequest(key)); err != nil {
		return err
	}
	if err := f.scan(entry); err != nil {
		return err
	}
	b := boundary{Requirement: "PAUSE:" + name, Node: storage(node), Token: id, Status: statusFile}
	if name != scanHook {
		b.Partition = &p
	}
	if !scan && name != routeHook {
		b.Operation = &op
	}
	f.credit(b)
	return nil
}

func (f *fixture) pauseCampaign(g *harness.Gen, keys [16]string) error {
	hooks := slices.Clone(healthyPauses)
	g.Rand().Shuffle(len(hooks), func(i, j int) { hooks[i], hooks[j] = hooks[j], hooks[i] })
	for i, name := range hooks {
		if err := f.pause(name, keys[i], keys[(i+5)%16], g.Value(64)); err != nil {
			return err
		}
	}
	return f.pauseConvergence(keys[0], keys[5], g.Value(64))
}

// Derive the target offset from the last converged prefix, not from
// the paused writer's own reported position.
func journalBoundary(name, kind string, r *harness.JournalRecord, attempt harness.JournalAttempt, before, during *harness.ReplicaStatus) error {
	if before == nil || during == nil || before.LogEnd == nil || r == nil {
		return errors.New("journal: missing frame evidence")
	}
	attempt.Start = *before.LogEnd
	offset, length := attempt.Frame(kind)
	if length == 0 || r.RecordType != kind || r.OperationID != attempt.Operation || r.OperationDigest != attempt.Digest || r.Offset != offset || r.Length != length {
		return errors.New("journal: wrong record, offset or identity")
	}
	want, engine := before.ProgressIndices, before.LocalEngine
	switch kind {
	case "APPLIED":
		want.Committed++
		engine.LastAccepted++
		engine.LastDurable++
		fallthrough
	case "COMMIT":
		want.Prepared++
	}
	if during.ProgressIndices != want || during.LocalEngine != engine {
		return errors.New("journal: prematurely published state or missing previous effect")
	}
	written := length
	if name == journalAppend {
		written = 0
	}
	if r.BytesWritten != written || r.Forced != (name == journalPublish) {
		return errors.New("journal: incorrect bytes written or force boundary")
	}
	return nil
}

func (f *fixture) pauseConvergence(key, other string, value []byte) error {
	f.env.Phase(convergenceHook)
	p := partition(key)
	owner := primary(p)
	sender := f.nodes[owner]
	late := (owner + 2) % 5
	op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: f.sequences[p] + 1}
	digest := mutationDigest(op, key, value, false)
	token := fmt.Sprintf("%s.%d.converge", f.env.Case.ID(), f.env.Seed)
	rule := harness.NetworkRule{Action: "DELAY_REQUEST", DelayMs: 10000, MessageType: "REPLICATION_COMMIT",
		SourceNodeID: storage(owner), TargetNodeID: storage(late), PartitionID: &p, OperationID: &op, MaxTriggers: 1}
	if _, err := sender.ArmNetworkRule(f.ctx, token, rule); err != nil {
		return err
	}
	rule.AfterHits, rule.DelayMs = 1, 1
	if _, err := sender.ArmNetworkRule(f.ctx, token+".retry", rule); err != nil {
		return err
	}
	_, err := sender.ArmFailpoint(f.ctx, token, harness.FailpointRule{Name: convergenceHook, Action: harness.ActionPause,
		Filters: &harness.FailpointFilters{PartitionID: harness.Int64(int64(p)), OperationID: &op}})
	if err != nil {
		return err
	}
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	var paused snapshot
	var statusFile string
	err = f.mutateObserved(owner, harness.PutRequest(key, value), func(atResponse snapshot) error {
		hit, err := harness.WaitToken(f.ctx, sender, nil, token)
		if err != nil {
			return err
		}
		if hit.Token != token || hit.Name != convergenceHook || hit.State != harness.TokenTriggered || atResponse[owner].Replica(p).State != "CONVERGING" ||
			atResponse[late].Replica(p).Applied >= op.PartitionSequence {
			return errors.New("convergence requires a lagging replica")
		}
		if _, err := f.point(owner, harness.GetRequest(other)); err != nil {
			return err
		}
		s, err := f.snapshot()
		if err != nil {
			return err
		}
		if s[late].Replica(p).Applied >= op.PartitionSequence || s[owner].Replica(p).State != "CONVERGING" {
			return errors.New("unexpected convergence before release")
		}
		// A DELAY_REQUEST hit precedes HTTP. An attempt whose delay
		// consumes the deadline has no send or receive counter.
		fast := (owner + 1) % 5
		sent := s[owner].Stats["replicationCommitSent"] - before[owner].Stats["replicationCommitSent"]
		received := s[fast].Stats["replicationCommitReceived"] - before[fast].Stats["replicationCommitReceived"]
		if sent != received || received < 1 || s[late].Stats["replicationCommitReceived"] != before[late].Stats["replicationCommitReceived"] {
			return errors.New("delayed COMMIT counted before reaching the transport")
		}
		paused = s
		statusFile = f.statusFile()
		return sender.ReleasePause(f.ctx, hit)
	})
	if err != nil {
		return err
	}
	first, err := harness.WaitNetworkRule(f.ctx, sender, token, 1)
	if err != nil {
		return err
	}
	retry, err := harness.WaitNetworkRule(f.ctx, sender, token+".retry", 1)
	if err != nil {
		return err
	}
	after, err := f.snapshot()
	if err != nil {
		return err
	}
	sent := after[owner].Stats["replicationCommitSent"] - paused[owner].Stats["replicationCommitSent"]
	received := after[late].Stats["replicationCommitReceived"] - paused[late].Stats["replicationCommitReceived"]
	if sent < 1 || sent != received || after[owner].Stats["replicationConvergenceRetries"] <= before[owner].Stats["replicationConvergenceRetries"] {
		return errors.New("convergence retry not reflected in send, receive and background retry counters")
	}
	if first.LastMessageID == retry.LastMessageID || first.LastOperationID == nil || *first.LastOperationID != op ||
		first.LastOperationDigest != digest || retry.LastOperationID == nil || *retry.LastOperationID != op || retry.LastOperationDigest != digest {
		return errors.New("convergence retry changed operation or reused a message")
	}
	if _, err := f.point(owner, harness.GetRequest(key)); err != nil {
		return err
	}
	if err := f.scan(owner); err != nil {
		return err
	}
	f.credit(boundary{Requirement: "PAUSE:" + convergenceHook, Node: storage(owner), Token: token, Partition: &p, Operation: &op, Status: statusFile})
	return nil
}
