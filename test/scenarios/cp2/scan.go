// Owner: Dimi (CP2 area E). Shared checks for CP2-SCN-001…006 (CP2 §24,
// §25, §32.4): an independent scan model over the 16 maps (CP2 §31.3), the
// public scan with counter evidence, light writes with later convergence and
// delayed subresults as proof that arrival order does not shape the output.
package cp2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"dlsm/test/harness"
)

// Every generated in-range key starts with "k"; out-of-range keys start with
// "j" or "m".
const (
	scanStart = "k"
	scanEnd   = "l"
)

// primaryCount is the number of partitions whose primary is node i (PI
// §16.3): four on storage-1, three elsewhere.
func primaryCount(i int) int64 {
	var n int64
	for p := range uint32(16) {
		if primary(p) == i {
			n++
		}
	}
	return n
}

// trackScans adds the subscan counters to the expectations after a reset;
// `reset` does not track them because the RTE scenarios never check them.
func (f *fixture) trackScans() {
	for i := range f.want {
		f.want[i]["partitionSubscansSent"] = 0
		f.want[i]["partitionSubscansReceived"] = 0
	}
}

// resetAll snapshots, resets the counters of every node and tracks the scan counters.
func (f *fixture) resetAll() error {
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	if err := f.reset(before); err != nil {
		return err
	}
	f.trackScans()
	return nil
}

// scanModel is the CP2 §31.3 oracle: a plain global merge of the 16 model
// maps, a half-open byte range and the global limit. It never calls the
// production merge.
func (f *fixture) scanModel(start, end string, limit int) []harness.Item {
	out := make([]harness.Item, 0)
	for _, m := range f.model {
		for key, value := range m {
			if key >= start && key < end {
				out = append(out, harness.Item{Key: key, Value: value})
			}
		}
	}
	slices.SortFunc(out, func(a, b harness.Item) int { return bytes.Compare([]byte(a.Key), []byte(b.Key)) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

func sameItems(got, want []harness.Item) error {
	if len(got) != len(want) {
		return fmt.Errorf("%d items, model has %d", len(got), len(want))
	}
	for i := range got {
		if got[i].Key != want[i].Key {
			return fmt.Errorf("item %d key %q, model %q", i, got[i].Key, want[i].Key)
		}
		if !bytes.Equal(got[i].Value, want[i].Value) {
			return fmt.Errorf("item %d (%s): %d value bytes differ from model", i, got[i].Key, len(got[i].Value))
		}
	}
	return nil
}

// reserveID yields a deterministic public request ID (CP2 §31.2) and records it.
func (f *fixture) reserveID() string {
	id, index := f.env.Case.IDs.Reserve()
	f.env.RecordOperation(int64(index))
	f.env.RecordID("requestId", id)
	return id
}

// sendScan sends a public scan through the ingress node asynchronously so the
// caller can observe a pause or a held subrequest before the response
// (CLAUDE.md §10-K16). Rules and hooks for id are armed before sending.
func (f *fixture) sendScan(entry int, id, start, end string, limit, timeoutMs int) *harness.Pending {
	req := harness.ScanRequest(start, end, limit).WithRequestID(id).WithTimeoutMs(timeoutMs)
	return f.nodes[entry].Send(f.ctx, req)
}

// scanNow is a synchronous public scan with a fresh ID.
func (f *fixture) scanNow(entry int, start, end string, limit int) *harness.Result {
	return f.sendScan(entry, f.reserveID(), start, end, limit, 5000).Wait()
}

// expectScanOK compares a successful scan with the model for the same range
// and limit and books the counters: the ingress one started and succeeded
// scan and 16 sent logical subrequests, every primary one received (CP2
// §27.2). The envelope, observedPartitions (16 pairs, epoch 1), count ≤ limit
// and the bounds are already checked by the harness.
func (f *fixture) expectScanOK(entry int, res *harness.Result, start, end string, limit int) error {
	if err := res.Expect(200, ""); err != nil {
		return err
	}
	if err := sameItems(res.Items, f.scanModel(start, end, limit)); err != nil {
		return fmt.Errorf("scan %s via %s: %w", res.RequestID, storage(entry), err)
	}
	f.bookScanOK(entry)
	return nil
}

// bookScanOK books one successful distributed scan from the ingress node.
func (f *fixture) bookScanOK(entry int) {
	f.want[entry]["distributedScansStarted"]++
	f.want[entry]["distributedScansSucceeded"]++
	f.want[entry]["partitionSubscansSent"] += 16
	for n := range f.nodes {
		f.want[n]["partitionSubscansReceived"] += primaryCount(n)
	}
	f.evidence.Coverage["scan"]++
	f.evidence.Partitions = make([]uint32, 16)
	for p := range f.evidence.Partitions {
		f.evidence.Partitions[p] = uint32(p)
	}
	f.record()
}

// scanFailure describes the expected failure of a whole scan (D11): public
// category, failed partitions, number of sent logical subrequests and how many
// every primary received (two deliveries of one partition are not two
// partitions, CP2 §32.4 SCN-005).
type scanFailure struct {
	status   int
	code     string
	failed   []uint32
	sent     int64
	received [5]int64
	// atLeast accepts further failed partitions besides `failed` (a short
	// public deadline may also expire other subscans); the received counts
	// then only bound from above.
	atLeast bool
}

// expectScanFailed checks the public error without items and books the
// failure exactly once; success does not grow.
func (f *fixture) expectScanFailed(entry int, res *harness.Result, want scanFailure) error {
	if err := res.Expect(want.status, want.code); err != nil {
		return err
	}
	if res.Items != nil || res.Envelope.Items != nil || res.Envelope.Count != nil || res.Envelope.ObservedPartitions != nil {
		return fmt.Errorf("%s: failed scan carries items, count or observed partitions", res.RequestID)
	}
	got := res.Envelope.FailedPartitionIDs
	if want.atLeast {
		for _, p := range want.failed {
			if !slices.Contains(got, p) {
				return fmt.Errorf("%s: failedPartitionIds %v does not contain %d", res.RequestID, got, p)
			}
		}
	} else if !slices.Equal(got, want.failed) {
		return fmt.Errorf("%s: failedPartitionIds %v, want %v", res.RequestID, got, want.failed)
	}
	if res.Envelope.Retryable == nil || *res.Envelope.Retryable != (want.status == 503 || want.status == 504) {
		return fmt.Errorf("%s: retryable %v for %d", res.RequestID, res.Envelope.Retryable, want.status)
	}
	f.want[entry]["distributedScansStarted"]++
	f.want[entry]["distributedScansFailed"]++
	f.want[entry]["partitionSubscansSent"] += want.sent
	for n := range f.nodes {
		if want.atLeast {
			// Other expired subscans may not have been received; stop tracking
			// the exact count until the next reset.
			delete(f.want[n], "partitionSubscansReceived")
			continue
		}
		f.want[n]["partitionSubscansReceived"] += want.received[n]
	}
	f.evidence.Coverage[want.code]++
	f.record()
	return nil
}

// fullReceipt is the distribution of received subrequests when every primary
// receives exactly one.
func fullReceipt() [5]int64 {
	var r [5]int64
	for n := range r {
		r[n] = primaryCount(n)
	}
	return r
}

// verifyCounters snapshots and compares every tracked counter since the last
// reset.
func (f *fixture) verifyCounters() error {
	s, err := f.snapshot()
	if err != nil {
		return err
	}
	return f.checkCounters(s)
}

// delayed is one delayed subresult: the rule on the ingress node records that
// exactly this request passed the transport and which code the primary returned.
type delayed struct {
	PartitionID uint32                `json:"partitionId"`
	Token       string                `json:"token"`
	DelayMs     int64                 `json:"delayMs"`
	Status      harness.NetworkStatus `json:"status"`
}

// delayResponses delays the subscan responses of the chosen remote partitions
// for public request id (DELAY_RESPONSE, one trigger) so they arrive after
// the others. A local primary has no transport and must not be chosen.
func (f *fixture) delayResponses(entry int, id string, partitions []uint32, delayMs int64) ([]delayed, error) {
	out := make([]delayed, 0, len(partitions))
	for i, p := range partitions {
		if primary(p) == entry {
			return nil, fmt.Errorf("partition %d is local to %s and cannot be delayed", p, storage(entry))
		}
		token := fmt.Sprintf("%s.d%d", id, p)
		rule := harness.NetworkRule{Action: "DELAY_RESPONSE", DelayMs: delayMs * int64(i+1), MaxTriggers: 1, MessageType: "PARTITION_SCAN",
			SourceNodeID: storage(entry), TargetNodeID: storage(primary(p)), RequestID: id, PartitionID: new(p), Epoch: new(uint64(1))}
		if _, err := f.nodes[entry].ArmNetworkRule(f.ctx, token, rule); err != nil {
			return nil, err
		}
		out = append(out, delayed{PartitionID: p, Token: token, DelayMs: rule.DelayMs})
	}
	return out, nil
}

// proveDelays waits for exactly one trigger of every rule and checks that the
// delayed response was a successful subresult of this request with one hop and
// revision 1; it then deletes the rules and saves them as an artifact.
func (f *fixture) proveDelays(entry int, id string, ds []delayed, name string) error {
	for i := range ds {
		st, err := harness.WaitNetworkRule(f.ctx, f.nodes[entry], ds[i].Token, 1)
		if err != nil {
			return err
		}
		if st.TriggerCount != 1 || st.Hits != 1 || st.LastRequestID != id || st.LastRouteHop != 1 || st.LastMetadataRevision != 1 ||
			st.LastCode != "OK" || st.LastTargetNodeID != storage(primary(ds[i].PartitionID)) {
			return fmt.Errorf("%s: delayed subscan evidence %+v", ds[i].Token, st)
		}
		if _, err := f.nodes[entry].DeleteNetworkRule(f.ctx, ds[i].Token); err != nil {
			return err
		}
		ds[i].Status = st
	}
	return f.saveObservation(name, ds)
}

// remotePartitions returns partitions whose primary is not the ingress node,
// in the order their keys appear in items (globally smallest first).
func remotePartitions(entry int, items []harness.Item, max int) []uint32 {
	var out []uint32
	for _, it := range items {
		p := partition(it.Key)
		if primary(p) != entry && !slices.Contains(out, p) {
			out = append(out, p)
			if len(out) == max {
				break
			}
		}
	}
	return out
}

// keyIn returns a key with the given prefix that hashes into partition p.
func keyIn(gen *harness.Gen, prefix string, p uint32) string {
	for {
		key := prefix + gen.Key(6, 12)
		if partition(key) == p {
			return key
		}
	}
}

// write is a public mutation without waiting for the third replica: 200 is the
// acceptance proof (the D6 quorum is checked by `mutate`; here mutations only
// prepare data), model and counters are booked at once, and `converge` after
// a batch waits for all three applications and compares the counters.
func (f *fixture) write(entry int, req harness.Request) error {
	id, index := f.env.Case.IDs.Reserve()
	f.env.RecordOperation(int64(index))
	f.env.RecordID("requestId", id)
	res := f.nodes[entry].Call(f.ctx, req.WithRequestID(id).WithTimeoutMs(5000))
	if err := res.Expect(200, ""); err != nil {
		return err
	}
	f.accept(entry, req)
	return nil
}

// accept books an accepted mutation: routing, model, partition sequence and
// the expected applications on all three replicas.
func (f *fixture) accept(entry int, req harness.Request) {
	p := partition(req.Key)
	if entry == primary(p) {
		f.want[entry]["routesLocal"]++
	} else {
		f.want[entry]["routesForwarded"]++
	}
	if req.Op == harness.OpDelete {
		delete(f.model[p], req.Key)
	} else {
		f.model[p][req.Key] = bytes.Clone(req.Value)
	}
	f.sequences[p]++
	f.want[primary(p)]["replicationQuorumCompletions"]++
	for j := range 3 {
		f.want[(primary(p)+j)%5]["replicationOperationsApplied"]++
	}
	f.evidence.OperationIDs = append(f.evidence.OperationIDs, fmt.Sprintf("p%d-e1-s%d", p, f.sequences[p]))
	f.evidence.Coverage[req.Op]++
	f.notePartition(p)
	f.record()
}

// converge waits until all three replicas of every touched partition applied
// exactly `sequences[p]` operations, then checks the counters (CP2 §31.2:
// scans run over stable, converged data).
func (f *fixture) converge() error {
	return f.convergePartitions(slices.Collect(func(yield func(uint32) bool) {
		for p := range uint32(16) {
			if f.sequences[p] > 0 && !yield(p) {
				return
			}
		}
	}))
}

func (f *fixture) convergePartitions(partitions []uint32) error {
	for _, p := range partitions {
		if err := f.awaitApplied(p); err != nil {
			return err
		}
	}
	return f.verifyCounters()
}

// awaitApplied waits for the exact partition prefix on all three replicas
// without checking counters (while an observed scan runs they are not final).
func (f *fixture) awaitApplied(p uint32) error {
	for j := range 3 {
		if err := harness.WaitConverged(f.ctx, f.nodes[(primary(p)+j)%5], p, f.sequences[p]); err != nil {
			return err
		}
	}
	return nil
}

// flushPartition runs the inherited CP1 flush on one partition's engine at the
// primary (CP2 §26.1, area A). The response must name node and partition; the
// CP1 result body is not an oracle of these scenarios.
func (f *fixture) flushPartition(p uint32) error {
	owner := primary(p)
	res := f.nodes[owner].Call(f.ctx, harness.Request{Port: harness.AdminPort, Method: "POST",
		Path: fmt.Sprintf("/admin/v1/storage/flush?partitionId=%d", p), Op: "FLUSH", TimeoutMs: 10000})
	if err := res.Expect(200, ""); err != nil {
		return fmt.Errorf("flush p%d on %s: %w", p, storage(owner), err)
	}
	var body struct {
		NodeID      *string `json:"nodeId"`
		PartitionID *uint32 `json:"partitionId"`
		Epoch       *uint64 `json:"epoch"`
	}
	if json.Unmarshal(res.Body, &body) != nil || body.NodeID == nil || *body.NodeID != storage(owner) ||
		body.PartitionID == nil || *body.PartitionID != p || body.Epoch == nil || *body.Epoch != 1 {
		return fmt.Errorf("flush p%d: response does not name %s, partition and epoch 1", p, storage(owner))
	}
	f.env.Case.Trace.Note("cluster", fmt.Sprintf("flush p%d on %s", p, storage(owner)))
	return nil
}

// waitDone waits for an asynchronous call at most d: a bounded wait for a
// condition, not a proof (CLAUDE.md §10-K1). It returns false while the call
// is still running.
func waitDone(ctx context.Context, p *harness.Pending, d time.Duration) (bool, error) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-p.Done():
		return true, nil
	case <-timer.C:
		return false, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// localView checks that one partition's items match a single local snapshot:
// exactly the state before or after each of the consecutive mutations (a
// prefix of the history), never a mix of sides (CP2 §25.4). states are the
// partition states in order: before the first mutation, after it, after the
// second…
func localView(items []harness.Item, p uint32, states []map[string][]byte) (int, error) {
	got := map[string][]byte{}
	for _, it := range items {
		if partition(it.Key) == p {
			got[it.Key] = it.Value
		}
	}
	for i, state := range states {
		if len(got) != len(state) {
			continue
		}
		same := true
		for k, v := range state {
			if g, ok := got[k]; !ok || !bytes.Equal(g, v) {
				same = false
				break
			}
		}
		if same {
			return i, nil
		}
	}
	return -1, errors.New("partition items mix sides of a local snapshot")
}
