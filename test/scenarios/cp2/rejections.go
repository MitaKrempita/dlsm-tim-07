// Owner: Fića. CP2 §32.2 negative cases never depend on a successful
// mutation to undo the effects of a request that should have been refused.
package cp2

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"dlsm/test/harness"
)

func (f *fixture) reject(name string, msg peerMessage, node int, method, path string, status int, code string) error {
	f.env.Phase(name)
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	res, err := f.peer(msg, node, method, path)
	if err != nil {
		return err
	}
	if err = res.Expect(status, code); err != nil {
		return err
	}
	after, err := f.snapshot()
	if err != nil {
		return err
	}
	for i := range before {
		if !reflect.DeepEqual(before[i].Partitions, after[i].Partitions) {
			return fmt.Errorf("%s: %s changed replica state", name, storage(i))
		}
	}
	if err := f.checkCounters(after); err != nil {
		return err
	}
	f.evidence.Coverage[name]++
	f.env.OraclePassed(name + " " + code + " with unchanged replicas")
	return nil
}

func routed(d sample) peerMessage {
	p := partition(d.key)
	owner := primary(p)
	return peerMessage{PeerEvidence: harness.PeerEvidence{SourceNodeID: storage(owner + 3), TargetNodeID: storage(owner),
		MessageType: "ROUTED_MUTATION", PartitionID: &p, Epoch: new(uint64(1)), MetadataRevision: 1, RouteHop: 1}, Kind: "PUT", Key: d.key, Value: d.value}
}

// CP2-RTE-004 (§31.1)
//   - Purpose (D1, D2, D6, D8). Check rejection before mutation. No epoch transition.
//   - Setup. Empty revision 1, baseline status and journal fingerprints on all replicas.
//   - Procedure. Change one authority or identity field per direct peer call.
//   - Oracle. Exact error, unchanged journal, indices, sequences, quorum, GET and scan.
//   - Allowed. Diagnostic receive counters may advance.
//   - Forbidden. Append then reject, forward again, accept a gap or return generic 500.
//   - Variations. Key placement, role, epoch, revision, sequence and digest.
//   - Defense. Why is a matching payload digest insufficient to prove authority?
func runRTE004(f *fixture) error {
	d := f.samples()[f.generation().Rand().IntN(5)]
	p := partition(d.key)
	f.notePartition(p)
	owner, backup := primary(p), (primary(p)+1)%5
	base := fmt.Sprintf("/internal/v1/partitions/%d", p)
	mutations := base + "/mutations"
	if _, err := f.point(owner, harness.GetRequest(d.key)); err != nil {
		return err
	}
	s, err := f.snapshot()
	if err != nil {
		return err
	}
	// An unchanged index alone would miss an append followed by rejection.
	for j := range 3 {
		r := s[(owner+j)%5].Replica(p)
		if r.LogEnd == nil || *r.LogEnd < 0 || !harness.ValidDigest(r.LogDigest) {
			return fmt.Errorf("p%d: missing published journal length or digest on %s", p, storage(owner+j))
		}
	}
	m := routed(d)
	m.Key = keyFor(f.generation(), (p+1)%16)
	if err = f.reject("wrong-key-partition", m, owner, "POST", mutations, 400, "INVALID_PARTITION"); err != nil {
		return err
	}
	m = routed(d)
	m.TargetNodeID = storage(backup)
	if err = f.reject("target", m, owner, "POST", mutations, 400, "INVALID_PROTOCOL_MESSAGE"); err != nil {
		return err
	}
	if err = f.reject("role", m, backup, "POST", mutations, 409, "NOT_PRIMARY"); err != nil {
		return err
	}
	for _, test := range []struct {
		epoch, revision uint64
		code            string
	}{
		{0, 1, "STALE_EPOCH"}, {2, 1, "FUTURE_EPOCH"}, {1, 2, "METADATA_REVISION_MISMATCH"},
	} {
		get := peerMessage{PeerEvidence: routed(d).PeerEvidence, Key: d.key}
		get.MessageType = "ROUTED_GET"
		get.Epoch = &test.epoch
		get.MetadataRevision = test.revision
		path := fmt.Sprintf("%s/kv/%s?epoch=%d&metadataRevision=%d", base, d.key, test.epoch, test.revision)
		if err = f.reject(test.code, get, owner, "GET", path, 409, test.code); err != nil {
			return err
		}
	}
	for seq := range uint64(3) {
		prep := routed(d)
		prep.MessageType, prep.RouteHop = "REPLICATION_PREPARE", 0
		prep.SourceNodeID, prep.TargetNodeID = storage(owner), storage(backup)
		op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: seq}
		prep.OperationID = &op
		prep.OperationDigest = mutationDigest(op, d.key, d.value, false)
		status, code := 400, "INVALID_OPERATION_ID"
		switch seq {
		case 1:
			code = "INVALID_DIGEST"
			prep.OperationDigest = strings.Repeat("0", 64)
		case 2:
			status, code = 409, "SEQUENCE_GAP"
		}
		if err = f.reject(code, prep, backup, "POST", base+"/replication/prepare", status, code); err != nil {
			return err
		}
	}
	if _, err = f.point(owner, harness.GetRequest(d.key)); err != nil {
		return err
	}
	if err = f.scan(owner); err != nil {
		return err
	}
	// The direct invalid PREPAREs come from this test, not a storage
	// transport, so they must not be paired with a storage send.
	s, err = f.snapshot()
	if err != nil {
		return err
	}
	return f.checkCounters(s)
}

// CP2-RTE-005 (§31.1)
//   - Purpose (D10). Bound hops and retries. No guarantee of primary availability.
//   - Setup. Empty revision 1, non-primary ingress and per-attempt observations.
//   - Procedure. Forward PUT/GET, reject invalid hops and targets, inject two conflicts.
//   - Oracle. Two distinct message IDs, one request ID, one refresh, declining budget.
//   - Allowed. Both attempts can name the same primary and return the same conflict.
//   - Forbidden. A third attempt, deadline reset, loop or mutation on rejection.
//   - Variations. Seed, authority-error and timeout-ms.
//   - Defense. Which field ties two transport attempts to one public call?
func runRTE005(f *fixture) error {
	d := f.samples()[f.generation().Rand().IntN(5)]
	p := partition(d.key)
	owner, backup, entry := primary(p), (primary(p)+1)%5, (primary(p)+3)%5
	f.env.Phase("one-hop")
	if err := f.mutate(entry, harness.PutRequest(d.key, d.value)); err != nil {
		return err
	}
	if _, err := f.point(entry, harness.GetRequest(d.key)); err != nil {
		return err
	}
	path := fmt.Sprintf("/internal/v1/partitions/%d/mutations", p)
	m := routed(d)
	m.RouteHop = 2
	if err := f.reject("hop-2", m, owner, "POST", path, 409, "ROUTING_LOOP"); err != nil {
		return err
	}
	m.RouteHop = 1
	m.TargetNodeID = storage(backup)
	if err := f.reject("wrong-target", m, owner, "POST", path, 400, "INVALID_PROTOCOL_MESSAGE"); err != nil {
		return err
	}
	if err := f.reject("forward-to-backup", m, backup, "POST", path, 409, "NOT_PRIMARY"); err != nil {
		return err
	}

	f.env.Phase("single-refresh")
	node := f.nodes[entry]
	id, index := f.env.Case.IDs.Reserve()
	f.env.RecordOperation(int64(index))
	code := f.env.Params.String("authority-error")
	timeout := f.env.Params.Int("timeout-ms")
	tokens := [2]string{id + ".1", id + ".2"}
	for _, token := range tokens {
		_, err := node.ArmNetworkRule(f.ctx, token, harness.NetworkRule{Action: "RETURN_ERROR", ErrorCode: code,
			MaxTriggers: 1, MessageType: "ROUTED_GET", SourceNodeID: storage(entry), TargetNodeID: storage(owner),
			RequestID: id, PartitionID: &p, Epoch: new(uint64(1))})
		if err != nil {
			return err
		}
	}
	res := node.Call(f.ctx, harness.GetRequest(d.key).WithRequestID(id).WithTimeoutMs(int(timeout)))
	if err := res.Expect(409, code); err != nil {
		return err
	}
	var previous string
	for _, token := range tokens {
		hit, err := harness.WaitNetworkRule(f.ctx, node, token, 1)
		if err != nil {
			return err
		}
		if hit.Hits != 2 || hit.TriggerCount != 1 || hit.LastCode != code || hit.LastRequestID != id ||
			hit.LastRouteHop != 1 || hit.LastMessageID == previous || hit.LastTargetNodeID != storage(owner) ||
			hit.LastRemainingTimeoutMs <= 0 || hit.LastRemainingTimeoutMs > timeout {
			return errors.New("invalid authority retry identity, attempts or remaining deadline")
		}
		previous, timeout = hit.LastMessageID, hit.LastRemainingTimeoutMs
	}
	f.want[entry]["routesForwarded"]++
	f.want[entry]["routingRefreshRetries"]++
	f.evidence.Coverage["bounded-refresh"]++
	if _, err := f.point(entry, harness.GetRequest(d.key)); err != nil {
		return err
	}
	if err := f.scan(entry); err != nil {
		return err
	}
	return f.finish()
}
