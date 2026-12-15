// Owner: Fića. CP2 §32.5. Observe each PREPARE/COMMIT path independently
// of the counters. No rule on these paths reaches its trigger threshold.
package cp2

import (
	"errors"
	"fmt"
	"math"

	"dlsm/test/harness"
)

type observer struct {
	source, target int
	token, counter string
}

func (f *fixture) watchReplication(p uint32) ([]observer, error) {
	var watches []observer
	src := primary(p)
	for _, kind := range []struct{ message, counter string }{
		{"REPLICATION_PREPARE", "replicationPrepare"}, {"REPLICATION_COMMIT", "replicationCommit"},
	} {
		for j := 1; j <= 2; j++ {
			dst := (src + j) % 5
			token := fmt.Sprintf("%s.%d.%d.%s.%d", f.env.Case.ID(), f.env.Seed, p, kind.message, j)
			_, err := f.nodes[src].ArmNetworkRule(f.ctx, token, harness.NetworkRule{
				Action: "DELAY_REQUEST", DelayMs: 1, AfterHits: math.MaxInt64, MessageType: kind.message,
				SourceNodeID: storage(src), TargetNodeID: storage(dst), PartitionID: &p, Epoch: new(uint64(1)),
			})
			if err != nil {
				return nil, err
			}
			watches = append(watches, observer{src, dst, token, kind.counter})
		}
	}
	return watches, nil
}

// CP2-OBS-001 (§31.1)
//   - Purpose (D6, D7, D10, D11). Reconcile counters and trace. No crash recovery.
//   - Setup. Empty revision 1, reset epochs and passive observers on both backup paths.
//   - Procedure. Local and routed PUT, pause third replica, release, duplicate COMMIT,
//     read both keys and scan.
//   - Oracle. Match attempts, quorum, lag, final indices, unique applies and 16 subscans.
//   - Allowed. Retry counts depend on observed attempts.
//   - Forbidden. Hidden lag, duplicate application, or a second scan outcome.
//   - Variations. Partitions, ingress, delayed replica and observation point.
//   - Defense. Which event increases the duplicate count without increasing applies?
func runOBS001(f *fixture) error {
	data := f.samples()
	var watches []observer
	for _, d := range data[:2] {
		obs, err := f.watchReplication(partition(d.key))
		if err != nil {
			return err
		}
		watches = append(watches, obs...)
	}
	f.env.Phase("local-write")
	if err := f.mutate(0, harness.PutRequest(data[0].key, data[0].value)); err != nil {
		return err
	}
	d := data[1]
	p := partition(d.key)
	op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: 1}
	owner := primary(p)
	lag := (owner + 2) % 5
	node := f.nodes[lag]
	token := fmt.Sprintf("%s.%d.lag", f.env.Case.ID(), f.env.Seed)
	f.env.Phase("pause-third")
	_, err := node.ArmFailpoint(f.ctx, token, harness.FailpointRule{Name: "replication.replica.after-commit-force.before-local-apply", Action: harness.ActionPause,
		Filters: &harness.FailpointFilters{PartitionID: harness.Int64(int64(p)), OperationID: &op}})
	if err != nil {
		return err
	}
	err = f.mutateObserved((owner+3)%5, harness.PutRequest(d.key, d.value), func(atResponse snapshot) error {
		if _, err := harness.WaitToken(f.ctx, node, nil, token); err != nil {
			return err
		}
		if atResponse[owner].Replica(p).State != "CONVERGING" || atResponse[lag].Replica(p).Applied != 0 {
			return errors.New("primary did not expose lag at the response boundary")
		}
		paused, err := f.snapshot()
		if err != nil {
			return err
		}
		late := paused[lag].Replica(p)
		if late.Committed != 1 || late.Applied != 0 || late.LocalEngine.LastDurable != 0 ||
			paused[owner].Replica(p).State != "CONVERGING" || paused[owner].Stats["replicationQuorumCompletions"] != 1 {
			return errors.New("unexpected lagging replica state")
		}
		_, err = node.ReleaseFailpoint(f.ctx, token)
		if err == nil {
			f.evidence.Coverage["CONVERGING"]++
		}
		return err
	})
	if err != nil {
		return err
	}
	f.env.Phase("duplicate-commit")
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	request := peerMessage{PeerEvidence: harness.PeerEvidence{SourceNodeID: storage(owner), TargetNodeID: storage(lag),
		MessageType: "REPLICATION_COMMIT", PartitionID: &p, Epoch: &op.Epoch, MetadataRevision: 1, OperationID: &op,
		OperationDigest: mutationDigest(op, d.key, d.value, false)}}
	res, err := f.peer(request, lag, "POST", fmt.Sprintf("/internal/v1/partitions/%d/replication/commit", p))
	if err != nil {
		return err
	}
	if err := res.Expect(200, "ALREADY_APPLIED"); err != nil {
		return err
	}
	after, err := f.snapshot()
	if err != nil {
		return err
	}
	a, b := before[lag].Replica(p), after[lag].Replica(p)
	if a.LogEnd == nil || b.LogEnd == nil || *a.LogEnd != *b.LogEnd || !harness.ValidDigest(a.LogDigest) || a.LogDigest != b.LogDigest ||
		a.LocalEngine != b.LocalEngine || a.ProgressIndices != b.ProgressIndices ||
		before[lag].Stats["replicationDuplicateMessages"]+1 != after[lag].Stats["replicationDuplicateMessages"] {
		return errors.New("duplicate COMMIT changed journal or engine, or was not counted")
	}
	f.evidence.Coverage["ALREADY_APPLIED"]++
	for i, key := range data[:2] {
		if _, err = f.point((i+2)%5, harness.GetRequest(key.key)); err != nil {
			return err
		}
	}
	if err = f.scan(owner); err != nil {
		return err
	}
	for i := range f.nodes {
		for _, counter := range []string{"replicationPrepareSent", "replicationCommitSent", "replicationPrepareReceived", "replicationCommitReceived"} {
			f.want[i][counter] = 0
		}
	}
	// The direct duplicate was sent by student-tests, not by a storage process.
	f.want[lag]["replicationCommitReceived"]++
	for _, watch := range watches {
		observed, _, err := f.nodes[watch.source].NetworkRuleStatus(f.ctx, watch.token)
		if err != nil {
			return err
		}
		if observed.Hits < 1 || observed.TriggerCount != 0 {
			return fmt.Errorf("%s: invalid observed attempt count", watch.token)
		}
		f.want[watch.source][watch.counter+"Sent"] += observed.Hits
		f.want[watch.target][watch.counter+"Received"] += observed.Hits
		f.env.Case.Trace.Note("cluster", fmt.Sprintf("%s: %d attempts", watch.token, observed.Hits))
	}
	end, err := f.snapshot()
	if err != nil {
		return err
	}
	var sent, received int64
	for _, s := range end {
		sent += s.Stats["partitionSubscansSent"]
		received += s.Stats["partitionSubscansReceived"]
	}
	if sent != 16 || received != 16 {
		return fmt.Errorf("logical subscans %d sent, %d received", sent, received)
	}
	return f.checkCounters(end)
}
