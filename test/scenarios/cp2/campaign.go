// Owner: Fića. Executable network, PAUSE and RETURN_ERROR portion of CP2 §32.6.
// The remaining lifecycle/PAUSE oracles must be present for a passing run.
package cp2

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
)

type disturbance struct {
	Index     int    `json:"operationIndex"`
	Partition uint32 `json:"partitionId"`
	Backup    int    `json:"backupOffset"`
	Action    string `json:"action"`
}

// Schedule the disturbances before observing any outcome. Each complete
// block covers all partitions even when the seed or cycle count changes.
func schedule(g *harness.Gen, operations, cycles int) []disturbance {
	actions := []string{"DELAY_REQUEST", "DELAY_RESPONSE", "DUPLICATE_REQUEST", "DROP_RESPONSE"}
	out := make([]disturbance, cycles)
	var order []int
	for i := range out {
		if i%16 == 0 {
			order = g.Rand().Perm(16)
		}
		out[i] = disturbance{Index: i * operations / cycles, Partition: uint32(order[i%16]), Backup: 1 + g.Rand().IntN(2), Action: actions[i%len(actions)]}
	}
	return out
}

// CP2-MDL-002 (§31.1)
//   - Purpose (D3–D7, D9–D11). Exercise protocol boundaries. No CP3 crash resolution.
//   - Setup. Fresh revision 1, reset counters, independent maps and precomputed schedule.
//   - Procedure. Mutate all partitions, delay, duplicate and drop replies, pause
//     transitions and inject routing and scan errors.
//   - Oracle. Match identities, durability, publication, quorum, cross-partition
//     progress and exact reads. Require separate bootstrap, I/O and restart evidence.
//   - Allowed. Either backup may complete a quorum. Unsynced bytes can be visible.
//   - Forbidden. Early publication, duplicate effects, guessing a lost result or
//     awarding coverage solely because a hook triggered.
//   - Variations. Seed, cycles, operations, hook order, backup and record kind.
//   - Defense. What has the sender established when a COMMIT reply is dropped?
func runMDL002(f *fixture) (err error) {
	defer func() {
		proofErr := linkEvidence(f.boundaries, f.env.Case.Trace.Events(), f.evidence.Coverage)
		f.record()
		err = errors.Join(err, proofErr, f.saveObservation("boundaries", f.boundaries))
	}()
	operations, cycles := int(f.env.Params.Int("operations")), int(f.env.Params.Int("cycles"))
	if cycles > operations {
		return scenarios.Fail("configuration", "cycles must not exceed operations")
	}
	g := f.generation()
	plan := schedule(g, operations, cycles)
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	if _, err = f.env.Case.SaveArtifact("cluster/network-plan.json", raw); err != nil {
		return err
	}
	var keys [16]string
	for p := range keys {
		keys[p] = keyFor(g, uint32(p))
	}
	cursor := 0
	for index := range operations {
		f.env.Phase("mutation")
		p := uint32(g.Rand().IntN(16))
		controlled := cursor < len(plan) && plan[cursor].Index == index
		if controlled {
			p = plan[cursor].Partition
		}
		entry := g.Rand().IntN(5)
		req := harness.PutRequest(keys[p], g.Value(g.Rand().IntN(256)))
		if g.Rand().IntN(5) == 0 {
			req = harness.DeleteRequest(keys[p])
		}
		if !controlled {
			if err := f.mutate(entry, req); err != nil {
				return err
			}
			continue
		}
		step := plan[cursor]
		if err := f.disturb(step, entry, req); err != nil {
			return err
		}
		cursor++
	}
	if cursor != cycles || len(f.evidence.OperationIDs) != operations {
		return errors.New("incomplete network campaign")
	}
	if err := f.pauseCampaign(g, keys); err != nil {
		return err
	}
	if err := f.returnErrors(keys[0]); err != nil {
		return err
	}
	if err := f.cleanRestart(keys); err != nil {
		return err
	}
	if err := f.isolatedFailures(); err != nil {
		return err
	}
	return campaignCoverage(f.evidence.Coverage)
}

func (f *fixture) disturb(step disturbance, entry int, req harness.Request) error {
	f.env.Phase(step.Action)
	p := step.Partition
	owner := primary(p)
	sender := f.nodes[owner]
	op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: f.sequences[p] + 1}
	token := fmt.Sprintf("%s.%d.net.%d", f.env.Case.ID(), f.env.Seed, step.Index)
	rule := harness.NetworkRule{Action: step.Action, SourceNodeID: storage(owner), TargetNodeID: storage(owner + step.Backup),
		PartitionID: &p, Epoch: &op.Epoch, OperationID: &op, MessageType: "REPLICATION_COMMIT", MaxTriggers: 1}
	if step.Action == "DELAY_REQUEST" || step.Action == "DELAY_RESPONSE" {
		rule.DelayMs = 10
	}
	if _, err := sender.ArmNetworkRule(f.ctx, token, rule); err != nil {
		return err
	}
	if step.Action == "DROP_RESPONSE" {
		retry := rule
		retry.Action = "DELAY_RESPONSE"
		retry.DelayMs = 1
		retry.AfterHits = 1
		if _, err := sender.ArmNetworkRule(f.ctx, token+".retry", retry); err != nil {
			return err
		}
	}
	if err := f.mutate(entry, req); err != nil {
		return err
	}
	hit, err := harness.WaitNetworkRule(f.ctx, sender, token, 1)
	if err != nil {
		return err
	}
	digest := mutationDigest(op, req.Key, req.Value, req.Op == harness.OpDelete)
	if hit.LastOperationID == nil || *hit.LastOperationID != op || hit.LastOperationDigest != digest || hit.TriggerCount != 1 {
		return errors.New("wrong controlled COMMIT identity")
	}
	if step.Action == "DROP_RESPONSE" {
		retry, err := harness.WaitNetworkRule(f.ctx, sender, token+".retry", 1)
		if err != nil {
			return err
		}
		if hit.LastCode != "COMMITTED" || retry.LastOperationID == nil || *retry.LastOperationID != op || retry.LastOperationDigest != digest ||
			retry.LastMessageID == hit.LastMessageID || retry.LastCode != "ALREADY_APPLIED" {
			return errors.New("missing idempotent retry")
		}
		if _, err := sender.DeleteNetworkRule(f.ctx, token+".retry"); err != nil {
			return err
		}
	}
	if _, err := sender.DeleteNetworkRule(f.ctx, token); err != nil {
		return err
	}
	if _, err := f.point(entry, harness.GetRequest(req.Key)); err != nil {
		return err
	}
	if err := f.scan(entry); err != nil {
		return err
	}
	f.credit(boundary{Requirement: step.Action, Node: storage(owner), Token: token, Partition: &p, Operation: &op, Status: f.statusFile()})
	return nil
}

func (f *fixture) returnErrors(key string) error {
	p := partition(key)
	i := (primary(p) + 1) % 5
	entry := f.nodes[i]
	for _, test := range []struct {
		name string
		req  harness.Request
	}{
		{"routing.after-map-snapshot.before-forward", harness.PutRequest(key, []byte("must-not-commit"))},
		{"scan.distributed.after-subresponses.before-merge", harness.ScanRequest("a", "z", 1000)},
	} {
		f.env.Phase(test.name)
		id, index := f.env.Case.IDs.Reserve()
		f.env.RecordOperation(int64(index))
		_, err := entry.ArmFailpoint(f.ctx, id, harness.FailpointRule{Name: test.name, Action: harness.ActionReturnError, ErrorCode: "INTERNAL_ERROR",
			Filters: &harness.FailpointFilters{RequestID: &id}})
		if err != nil {
			return err
		}
		before, err := f.snapshot()
		if err != nil {
			return err
		}
		res := entry.Call(f.ctx, test.req.WithRequestID(id).WithTimeoutMs(5000))
		if err := res.Expect(500, "INTERNAL_ERROR"); err != nil {
			return err
		}
		if _, err := harness.WaitToken(f.ctx, entry, nil, id); err != nil {
			return err
		}
		if test.req.Op == harness.OpScan {
			f.want[i]["distributedScansStarted"]++
			f.want[i]["distributedScansFailed"]++
		}
		after, err := f.snapshot()
		if err != nil {
			return err
		}
		for n := range before {
			if !reflect.DeepEqual(before[n].Partitions, after[n].Partitions) {
				return errors.New("RETURN_ERROR changed replica state")
			}
		}
		if err := f.checkCounters(after); err != nil {
			return err
		}
		if _, err := entry.DeleteFailpoint(f.ctx, id); err != nil {
			return err
		}
		b := boundary{Requirement: "RETURN_ERROR:" + test.name, Node: storage(i), Token: id, Status: f.statusFile()}
		if test.name == routeHook {
			b.Partition = &p
		}
		f.credit(b)
	}
	return nil
}

// CP2 §31.2. Check the full published prefix before a clean stop. A
// healthy status alone is insufficient while the third replica lags.
func convergedPrefix(s snapshot, sequences [16]uint64) error {
	for p, seq := range sequences {
		want := harness.ProgressIndices{Prepared: seq, Committed: seq, Applied: seq}
		owner := primary(uint32(p))
		var digest string
		for j := range 3 {
			node := s[(owner+j)%5]
			if node == nil || node.NodeID != storage(owner+j) || node.Lifecycle != "READY" {
				return fmt.Errorf("p%d: missing ready replica %s", p, storage(owner+j))
			}
			r := node.Replica(uint32(p))
			if r == nil || r.InFlight != nil || r.ProgressIndices != want || r.State != r.Role+"_READY" ||
				r.LocalEngine.LastAccepted != r.LocalEngine.LastDurable {
				return fmt.Errorf("p%d: incomplete prefix at %s", p, node.NodeID)
			}
			if j == 0 {
				digest = r.OperationDigest
				if r.Role != "PRIMARY" || r.NextPartitionSequence == nil || *r.NextPartitionSequence != seq+1 ||
					len(r.PeerProgress) != 2 || (seq > 0 && !harness.ValidDigest(digest)) {
					return fmt.Errorf("p%d: invalid primary progress", p)
				}
				for _, peer := range r.PeerProgress {
					if peer.ProgressIndices != want {
						return fmt.Errorf("p%d: primary still waiting for %s", p, peer.NodeID)
					}
				}
			} else if r.Role != "BACKUP" || r.OperationDigest != digest {
				return fmt.Errorf("p%d: inconsistent backup %s", p, node.NodeID)
			}
		}
	}
	return nil
}

// The final GETs include deleted keys. Save the expected prefix and model
// digest for the post-restart phase, never the user values. This step alone
// does not contribute to clean-restart coverage.
func (f *fixture) beforeRestart(keys [16]string) (snapshot, error) {
	f.env.Phase("before-restart")
	for p, key := range keys {
		if _, err := f.point(primary(uint32(p)), harness.GetRequest(key)); err != nil {
			return snapshot{}, err
		}
	}
	if err := f.scan(0); err != nil {
		return snapshot{}, err
	}
	s, err := f.snapshot()
	if err != nil {
		return snapshot{}, err
	}
	if err := convergedPrefix(s, f.sequences); err != nil {
		return snapshot{}, err
	}
	checkpoint := struct {
		ConfigurationDigest string     `json:"configurationDigest"`
		ModelDigest         string     `json:"modelDigest"`
		Sequences           [16]uint64 `json:"partitionSequences"`
		Status              snapshot   `json:"status"`
	}{f.evidence.ConfigurationDigest, f.evidence.ModelDigest, f.sequences, s}
	return s, f.saveObservation("before-restart", checkpoint)
}
