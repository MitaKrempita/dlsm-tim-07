// Owner: Fića. Public routing and replication evidence (CP2 §32.2).
package cp2

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"dlsm/test/harness"
)

type sample struct {
	key   string
	value []byte
}

func keyFor(gen *harness.Gen, p uint32) string {
	for {
		key := "k" + gen.Key(8, 16)
		if partition(key) == p {
			return key
		}
	}
}

func (f *fixture) samples() [5]sample {
	gen := f.generation()
	var out [5]sample
	for i := range out {
		p := uint32(i + 5*gen.Rand().IntN((15-i)/5+1))
		out[i] = sample{keyFor(gen, p), append([]byte{0, 0xff, byte(i)}, gen.Value(gen.Rand().IntN(128))...)}
	}
	return out
}

func (f *fixture) notePartition(p uint32) {
	if !slices.Contains(f.evidence.Partitions, p) {
		f.evidence.Partitions = append(f.evidence.Partitions, p)
		slices.Sort(f.evidence.Partitions)
	}
}

// A one-shot response rule proves this particular request traversed the
// transport. Its delay is not the oracle. The rule records the actual ID,
// hop, revision, assigned mutation and remaining deadline.
func (f *fixture) point(i int, req harness.Request) (harness.NetworkStatus, error) {
	p := partition(req.Key)
	f.notePartition(p)
	id, index := f.env.Case.IDs.Reserve()
	f.env.RecordOperation(int64(index))
	f.env.RecordID("requestId", id)
	node := f.nodes[i]
	var hit harness.NetworkStatus
	msg, code := "ROUTED_MUTATION", "COMMITTED"
	wantHTTP, wantCode := 200, ""
	value, found := f.model[p][req.Key]
	if req.Op == harness.OpGet {
		msg, code = "ROUTED_GET", "OK"
		if !found {
			wantHTTP, wantCode, code = 404, "NOT_FOUND", "NOT_FOUND"
		}
	}
	rule := harness.NetworkRule{Action: "DELAY_RESPONSE", DelayMs: 1, MaxTriggers: 1, MessageType: msg,
		SourceNodeID: storage(i), TargetNodeID: storage(primary(p)), RequestID: id, PartitionID: &p, Epoch: new(uint64(1))}
	if i != primary(p) {
		if _, err := node.ArmNetworkRule(f.ctx, id, rule); err != nil {
			return hit, err
		}
	}
	res := node.Call(f.ctx, req.WithRequestID(id).WithTimeoutMs(5000))
	if err := res.Expect(wantHTTP, wantCode); err != nil {
		return hit, err
	}
	if req.Op == harness.OpGet && found && !bytes.Equal(res.Value, value) {
		return hit, fmt.Errorf("%s: GET differs from model", id)
	}
	if i == primary(p) {
		f.want[i]["routesLocal"]++
	} else {
		f.want[i]["routesForwarded"]++
		var err error
		hit, err = harness.WaitNetworkRule(f.ctx, node, id, 1)
		if err != nil {
			return hit, err
		}
		if hit.Hits != 1 || hit.TriggerCount != 1 || hit.LastRouteHop != 1 || hit.LastMetadataRevision != 1 ||
			hit.LastCode != code || hit.LastRequestID != id || hit.LastTargetNodeID != rule.TargetNodeID ||
			hit.LastRemainingTimeoutMs <= 0 || hit.LastRemainingTimeoutMs > 5000 {
			return hit, fmt.Errorf("%s: inconsistent forwarding evidence %+v", id, hit)
		}
		if _, err := node.DeleteNetworkRule(f.ctx, id); err != nil {
			return hit, err
		}
	}
	f.evidence.Coverage[req.Op]++
	return hit, nil
}

func (f *fixture) mutate(i int, req harness.Request) error {
	return f.mutateObserved(i, req, nil)
}

func (f *fixture) mutateObserved(i int, req harness.Request, observe func(snapshot) error) error {
	p := partition(req.Key)
	op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: f.sequences[p] + 1}
	digest := mutationDigest(op, req.Key, req.Value, req.Op == harness.OpDelete)
	hit, err := f.point(i, req)
	if err != nil {
		return err
	}
	if i != primary(p) && (hit.LastOperationID == nil || *hit.LastOperationID != op || hit.LastOperationDigest != digest) {
		return fmt.Errorf("wrong forwarded mutation identity for p%d", p)
	}
	return f.acceptMutation(req, op, digest, observe)
}

func (f *fixture) acceptMutation(req harness.Request, op harness.OperationID, digest string, observe func(snapshot) error) error {
	p := op.PartitionID
	s, err := f.snapshot()
	if err != nil {
		return err
	}
	if err := checkQuorum(s, op, digest); err != nil {
		return err
	}
	if observe != nil {
		if err := observe(s); err != nil {
			return err
		}
	}
	if req.Op == harness.OpDelete {
		delete(f.model[p], req.Key)
	} else {
		f.model[p][req.Key] = bytes.Clone(req.Value)
	}
	f.sequences[p]++
	f.want[primary(p)]["replicationQuorumCompletions"]++
	f.evidence.OperationIDs = append(f.evidence.OperationIDs, fmt.Sprintf("p%d-e1-s%d", p, op.PartitionSequence))
	f.record()
	for j := range 3 {
		n := (primary(p) + j) % 5
		f.want[n]["replicationOperationsApplied"]++
		if err := harness.WaitConverged(f.ctx, f.nodes[n], p, op.PartitionSequence); err != nil {
			return err
		}
		if err := f.proveApplied(n, op, digest); err != nil {
			return err
		}
	}
	s, err = f.snapshot()
	if err != nil {
		return err
	}
	if err := f.checkCounters(s); err != nil {
		return err
	}
	f.env.OraclePassed(fmt.Sprintf("p%d-e1-s%d: quorum, three APPLIED, exact counts", p, op.PartitionSequence))
	return nil
}

func checkQuorum(s snapshot, op harness.OperationID, digest string) error {
	p := op.PartitionID
	owner := s[primary(p)].Replica(p)
	if owner == nil || owner.NextPartitionSequence == nil || *owner.NextPartitionSequence != op.PartitionSequence+1 ||
		owner.OperationDigest != digest || len(owner.QuorumReplicaIDs) < 2 || !slices.Contains(owner.QuorumReplicaIDs, storage(primary(p))) {
		return fmt.Errorf("p%d: missing quorum or incorrect primary identity", p)
	}
	for i, node := range owner.QuorumReplicaIDs {
		n := slices.Index(replicas(p), node)
		if n < 0 || slices.Contains(owner.QuorumReplicaIDs[:i], node) {
			return fmt.Errorf("p%d: invalid quorum %v", p, owner.QuorumReplicaIDs)
		}
		rep := s[(primary(p)+n)%5].Replica(p)
		if rep == nil || rep.Applied != op.PartitionSequence || rep.OperationDigest != digest {
			return fmt.Errorf("p%d: %s does not confirm the operation", p, node)
		}
	}
	return nil
}

type peerMessage struct {
	ProtocolVersion int `json:"protocolVersion"`
	harness.PeerEvidence
	Kind  string `json:"kind,omitempty"`
	Key   string `json:"key,omitempty"`
	Value []byte `json:"value,omitzero"`
}

func (f *fixture) peer(msg peerMessage, node int, method, path string) (*harness.Result, error) {
	msg.ProtocolVersion = 1
	attempt := fmt.Sprintf("%s.%d.peer.%d", f.env.Case.ID(), f.env.Seed, f.peerCalls)
	if msg.RequestID == "" {
		msg.RequestID = attempt
	}
	msg.MessageID = "m." + attempt
	msg.RemainingTimeoutMs = 5000
	f.peerCalls++
	body, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return f.nodes[node].Call(f.ctx, harness.Request{Port: harness.PeerPort, Method: method, Path: path, Body: body,
		Op: msg.MessageType, RequestID: msg.RequestID, TimeoutMs: 5000}), nil
}

func (f *fixture) proveApplied(node int, op harness.OperationID, digest string) error {
	msg := peerMessage{PeerEvidence: harness.PeerEvidence{SourceNodeID: "student-tests", TargetNodeID: storage(node),
		PartitionID: &op.PartitionID, Epoch: &op.Epoch, MetadataRevision: 1, MessageType: "REPLICATION_PROGRESS", OperationID: &op}}
	res, err := f.peer(msg, node, "GET", fmt.Sprintf("/internal/v1/partitions/%d/replication/progress", op.PartitionID))
	if err != nil {
		return err
	}
	if err := res.Expect(200, "OK"); err != nil {
		return err
	}
	var got harness.PeerEvidence
	if json.Unmarshal(res.Body, &got) != nil || got.OperationState != "APPLIED" || got.OperationDigest != digest ||
		got.OperationID == nil || *got.OperationID != op || got.PreparedIndex == nil || *got.PreparedIndex != op.PartitionSequence ||
		got.CommitIndex == nil || *got.CommitIndex != op.PartitionSequence || got.AppliedIndex == nil || *got.AppliedIndex != op.PartitionSequence {
		return fmt.Errorf("%s p%d: APPLIED identity missing or wrong digest", storage(node), op.PartitionID)
	}
	return nil
}

func (f *fixture) finish() error {
	s, err := f.snapshot()
	if err != nil {
		return err
	}
	if err := f.checkCounters(s); err != nil {
		return err
	}
	var sent, received [2]int64
	for _, node := range s {
		for i, name := range []string{"replicationPrepare", "replicationCommit"} {
			sent[i] += node.Stats[name+"Sent"]
			received[i] += node.Stats[name+"Received"]
		}
	}
	if sent != received {
		return errors.New("replication send/receive counts do not match")
	}
	var committed int64
	for _, want := range f.want {
		committed += want["replicationQuorumCompletions"]
	}
	if sent[0] < 2*committed || sent[1] < 2*committed {
		return errors.New("missing replication attempts")
	}
	f.env.OraclePassed("all node counter deltas")
	return nil
}

// CP2-RTE-002 (§31.1)
//   - Purpose (D2, D9, D10). Check every ingress/primary pair. Failover is out of scope.
//   - Setup. Empty revision 1, reset counters, one seeded key per primary.
//   - Procedure. Rotate the five PUT destinations for five rounds, waiting for convergence.
//   - Oracle. One identity, exact hop and counters, applied quorum, three copies,
//     two absent assignments, GET from all nodes and the ordered scan.
//   - Allowed. Either backup may complete the quorum first.
//   - Forbidden. A second execution, unassigned replica or stale byte fails the case.
//   - Variations. Keys, binary values, ingress order and responding backup.
//   - Defense. Where is the chosen primary visible for local and forwarded PUTs?
func runRTE002(f *fixture) error {
	data := f.samples()
	f.env.Phase("all-ingress")
	// Five rounds cover the entire entrance/primary matrix.
	for offset := range 5 {
		for i := range f.nodes {
			d := data[(i+offset)%5]
			if err := f.mutate(i, harness.PutRequest(d.key, append(d.value, byte(offset)))); err != nil {
				return err
			}
		}
		for _, d := range data {
			for i := range f.nodes {
				if _, err := f.point(i, harness.GetRequest(d.key)); err != nil {
					return err
				}
			}
		}
	}
	if err := f.scan(0); err != nil {
		return err
	}
	return f.finish()
}

// CP2-RTE-003 (§31.1)
//   - Purpose (D2, D6, D9, D10). Check routed deletion. No read quorum is implied.
//   - Setup. Five converged binary PUTs on revision 1, then reset all counters.
//   - Procedure. GET via two other nodes, DELETE via a third, GET everywhere, scan.
//   - Oracle. Match bytes, hop, new deletion identity, quorum, application and absence.
//   - Allowed. An ingress can also be a backup.
//   - Forbidden. Local backup reads, early success, empty PUT as deletion or stale data.
//   - Variations. Ingress offsets, value length, repeated deletion and key order.
//   - Defense. Which evidence distinguishes a replicated DELETE from a local removal?
func runRTE003(f *fixture) error {
	data := f.samples()
	f.env.Phase("binary-put")
	for i, d := range data {
		if err := f.mutate(i, harness.PutRequest(d.key, d.value)); err != nil {
			return err
		}
	}
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	if err = f.reset(before); err != nil {
		return err
	}
	f.env.Phase("remote-get-delete")
	for i, d := range data {
		for _, offset := range []int{1, 3} {
			if _, err := f.point((i+offset)%5, harness.GetRequest(d.key)); err != nil {
				return err
			}
		}
		if err := f.mutate((i+4)%5, harness.DeleteRequest(d.key)); err != nil {
			return err
		}
		for n := range f.nodes {
			if _, err := f.point(n, harness.GetRequest(d.key)); err != nil {
				return err
			}
		}
	}
	if err := f.scan(0); err != nil {
		return err
	}
	return f.finish()
}
