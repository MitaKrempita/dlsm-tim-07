// Owner: Dimi (CP2 area E). CP2-SCN-001…006 (CP2 §32.4). Every scenario runs
// on a fresh revision-1 cluster (fixture `isolated`), writes its data through
// the public API and waits for convergence, then measures the scan counters
// from the reset. The oracle is `scanModel` (CP2 §31.3), never the production
// merge.
package cp2

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
)

// seedKeys writes `per` keys with prefix "k" into every partition except
// `skip` (16 = none), with binary values and an occasional empty one, plus
// `outside` keys outside ["k","l"), then waits for convergence.
func (f *fixture) seedKeys(g *harness.Gen, per int, skip uint32, outside int) error {
	f.env.Phase("seed-data")
	for p := range uint32(16) {
		if p == skip {
			continue
		}
		for i := range per {
			value := g.Value(1 + g.Rand().IntN(200))
			if i == 0 && p%4 == 0 {
				value = g.Value(0) // an empty value is a live key (CP1 §4)
			}
			if err := f.write(int(p+uint32(i))%5, harness.PutRequest(keyIn(g, scanStart, p), value)); err != nil {
				return err
			}
		}
	}
	for i := range outside {
		prefix := "j"
		if i%2 == 1 {
			prefix = "m"
		}
		p := uint32(g.Rand().IntN(16))
		if skip < 16 && i < 2 {
			p = skip // the empty partition exists but has no key in range
		}
		if err := f.write(i%5, harness.PutRequest(keyIn(g, prefix, p), g.Value(16))); err != nil {
			return err
		}
	}
	return f.converge()
}

// CP2-SCN-001 (§31.1)
//   - Purpose (D1, D11). A successful scan proves one complete subresult from each
//     of the 16 partitions and merges them by key, not by arrival order.
//   - Setup. Empty revision 1; ≥3 keys per partition in ["k","l") with binary and
//     empty values, keys outside the range, optionally one empty partition;
//     convergence; counter reset.
//   - Procedure. One scan through the ingress node with a limit above the number of
//     live keys; the responses of the partitions holding the globally smallest keys
//     are delayed by DELAY_RESPONSE rules, so they arrive last.
//   - Oracle. Exact globally sorted slice of the model with exact bytes;
//     observedPartitions 16 pairs in order with epoch 1; ingress 1 started, 1
//     succeeded, 16 sent; primaries 16 received in total; each rule triggered once
//     for this request (hop 1, revision 1, code OK).
//   - Allowed. Arrival order and transport grouping.
//   - Forbidden. Concatenation by arrival, fewer than 16 received, an item outside
//     the range or with a wrong value, success without the empty partition's answer.
//   - Variations. entry, keys-per-partition, empty-partition, delays.
//   - Defense. Why can the globally smallest key live in any partition? Which checks
//     precede the first public item?
func runSCN001(f *fixture) error {
	g := f.generation()
	entry := int(f.env.Params.Int("entry"))
	if err := f.seedKeys(g, int(f.env.Params.Int("keys-per-partition")), uint32(f.env.Params.Int("empty-partition")), 6); err != nil {
		return err
	}
	if err := f.resetAll(); err != nil {
		return err
	}
	f.env.Phase("scatter-gather")
	want := f.scanModel(scanStart, scanEnd, 1000)
	if len(want) == 0 {
		return scenarios.Fail("setup", "no live keys in range")
	}
	id := f.reserveID()
	late := remotePartitions(entry, want, int(f.env.Params.Int("delays")))
	delays, err := f.delayResponses(entry, id, late, 200)
	if err != nil {
		return err
	}
	res := f.sendScan(entry, id, scanStart, scanEnd, 1000, 5000).Wait()
	if err := f.expectScanOK(entry, res, scanStart, scanEnd, 1000); err != nil {
		return err
	}
	if len(res.Items) >= 1000 {
		return scenarios.Fail("oracle", "limit must exceed the number of live keys")
	}
	if err := f.proveDelays(entry, id, delays, "scn001-delays"); err != nil {
		return err
	}
	// A pair whose order differs from arrival: the first item belongs to a
	// delayed partition and the first item of an undelayed one follows it.
	for i, it := range res.Items {
		if p := partition(it.Key); !slices.Contains(late, p) {
			f.env.Case.Trace.Note("cluster", fmt.Sprintf("item 0 from delayed p%d precedes item %d from undelayed p%d", partition(res.Items[0].Key), i, p))
			break
		}
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	f.env.OraclePassed("16 partitions proven, merged by key, exact bytes and counters")
	return nil
}

// scn002Keys picks a remote partition P with `group` globally smallest keys
// (prefix "k0") and at least 40 others (prefixes "k1".."k9"), two in every
// partition, so the first 12 keys span several partitions.
func scn002Keys(g *harness.Gen, entry, group int) (uint32, []string) {
	var p uint32
	for {
		p = uint32(g.Rand().IntN(16))
		if primary(p) != entry {
			break
		}
	}
	keys := make([]string, 0, group+40)
	for range group {
		keys = append(keys, keyIn(g, "k0", p))
	}
	for q := range uint32(16) {
		for range 2 {
			keys = append(keys, keyIn(g, fmt.Sprintf("k%d", 1+g.Rand().IntN(9)), q))
		}
	}
	for len(keys) < group+40 {
		keys = append(keys, keyIn(g, fmt.Sprintf("k%d", 1+g.Rand().IntN(9)), uint32(g.Rand().IntN(16))))
	}
	return p, keys
}

// CP2-SCN-002 (§31.1)
//   - Purpose (D11, §24.1, §25.1). Every subrequest carries the whole public limit L;
//     the global limit applies only after merging the 16 verified results.
//   - Setup. ≥44 keys: partition P (remote from the ingress) holds `small-group`
//     globally smallest keys, the first 12 span several partitions; convergence; reset.
//   - Procedure. Delay P's response so it arrives last; PAUSE on
//     scan.distributed.after-subresponses.before-merge for this ID; while paused inspect
//     the counters and the absence of a public response; release.
//   - Oracle. At the hook 16 sent and 16 received (per primary), success/failure
//     unchanged, no response yet; afterwards exactly the first L model items, no L+1;
//     the first min(group, L) belong to P although P answered last.
//   - Allowed. A partition with fewer than L items returns all of them.
//   - Forbidden. A ceil(L/16) quota (P would yield one item), items by arrival, a
//     public response before all 16 are verified.
//   - Variations. limit (also 1), entry, small-group.
//   - Defense. Counterexample for splitting L by 16? Why wait for all 16 when L
//     candidates are already present?
func runSCN002(f *fixture) error {
	g := f.generation()
	entry := int(f.env.Params.Int("entry"))
	limit := int(f.env.Params.Int("limit"))
	group := int(f.env.Params.Int("small-group"))
	p, keys := scn002Keys(g, entry, group)
	f.env.Phase("seed-data")
	for i, key := range keys {
		if err := f.write(i%5, harness.PutRequest(key, g.Value(8+g.Rand().IntN(64)))); err != nil {
			return err
		}
	}
	if err := f.converge(); err != nil {
		return err
	}
	model := f.scanModel(scanStart, scanEnd, 1000)
	spans := map[uint32]bool{}
	for i, it := range model[:12] {
		spans[partition(it.Key)] = true
		if i < group && partition(it.Key) != p {
			return scenarios.Fail("setup", "smallest keys are not all in partition %d", p)
		}
	}
	if len(spans) < 2 {
		return scenarios.Fail("setup", "first 12 keys do not span several partitions")
	}
	if err := f.resetAll(); err != nil {
		return err
	}
	f.env.Phase(scanHook)
	id := f.reserveID()
	delays, err := f.delayResponses(entry, id, []uint32{p}, 300)
	if err != nil {
		return err
	}
	node := f.nodes[entry]
	if _, err := node.ArmFailpoint(f.ctx, id, harness.FailpointRule{Name: scanHook, Action: harness.ActionPause,
		Filters: &harness.FailpointFilters{RequestID: &id}, PauseTimeoutMs: harness.Int64(10000)}); err != nil {
		return err
	}
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	pending := f.sendScan(entry, id, scanStart, scanEnd, limit, 10000)
	hit, err := harness.WaitToken(f.ctx, node, nil, id)
	if err != nil {
		return err
	}
	if hit.Token != id || hit.Name != scanHook || hit.State != harness.TokenTriggered || hit.TriggerCount != 1 {
		return errors.New("merge pause is not active")
	}
	during, err := f.snapshot()
	if err != nil {
		return err
	}
	statusFile := f.statusFile()
	var received int64
	for n := range during {
		delta := during[n].Stats["partitionSubscansReceived"] - before[n].Stats["partitionSubscansReceived"]
		if delta != primaryCount(n) {
			return fmt.Errorf("before merge: %s received %d subscans, want %d", storage(n), delta, primaryCount(n))
		}
		received += delta
	}
	if received != 16 || during[entry].Stats["partitionSubscansSent"]-before[entry].Stats["partitionSubscansSent"] != 16 ||
		during[entry].Stats["distributedScansSucceeded"] != before[entry].Stats["distributedScansSucceeded"] ||
		during[entry].Stats["distributedScansFailed"] != before[entry].Stats["distributedScansFailed"] {
		return errors.New("before merge: not exactly 16 sent and received without an outcome")
	}
	if late, _, err := node.NetworkRuleStatus(f.ctx, delays[0].Token); err != nil || late.TriggerCount != 1 {
		return errors.Join(errors.New("delayed partition did not answer before the merge pause"), err)
	}
	select {
	case <-pending.Done():
		return errors.New("public response before merge")
	default:
	}
	if err := node.ReleasePause(f.ctx, hit); err != nil {
		return err
	}
	if _, err := node.DeleteFailpoint(f.ctx, id); err != nil {
		return err
	}
	res := pending.Wait()
	if err := f.expectScanOK(entry, res, scanStart, scanEnd, limit); err != nil {
		return err
	}
	if len(res.Items) != min(limit, len(model)) {
		return fmt.Errorf("%d items for limit %d over %d live keys", len(res.Items), limit, len(model))
	}
	for i := range min(group, limit) {
		if partition(res.Items[i].Key) != p {
			return fmt.Errorf("item %d is not from the late partition %d: a quota per partition would drop it", i, p)
		}
	}
	if err := f.proveDelays(entry, id, delays, "scn002-delays"); err != nil {
		return err
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	f.credit(boundary{Requirement: "PAUSE:" + scanHook, Node: storage(entry), Token: id, Status: statusFile})
	f.env.OraclePassed(fmt.Sprintf("whole limit %d to 16 partitions, first %d from the late partition", limit, min(group, limit)))
	return nil
}

// history holds the keys with a history inside one partition for SCN-003.
type history struct {
	Partition                      uint32 `json:"partitionId"`
	Over, Del, Ghost, Empty, Below string
	Above                          string
}

// CP2-SCN-003 (§31.1)
//   - Purpose (I3, I8, D11, §25.4). The distributed scan yields the CP1 logical view:
//     only the newest committed version, a tombstone removes the key, an empty value
//     stays, [start,end) exactly, a prepared value is invisible (D4).
//   - Setup. In ≥8 partitions: overwrite, delete, two deletes of an absent key, empty
//     value, keys below/at/above the bounds ["k3","k7"); flush after the first two
//     batches, the third stays in the MemTable; convergence; reset.
//   - Procedure. Whole range, sub-ranges bounded by live keys, valid ranges without
//     live keys (tombstone only), limits around the result count, through different
//     ingress nodes; start ≥ end rejected; one overwrite held in the PREPARE state
//     (PAUSE after the prepare quorum) while a scan and a GET run.
//   - Oracle. Every result equals the model of newest live values; the empty value is
//     present with 0 bytes; deleted and absent keys are missing; bounds exact; the
//     prepared value never; 400 INVALID_REQUEST without counter changes.
//   - Allowed. The scan may wait for the prepared mutation; after COMMIT it sees the new value.
//   - Forbidden. Two versions of a key, a tombstone as an empty value, an old value
//     from an SSTable, an included end, the prepared value.
//   - Variations. partitions, entry.
//   - Defense. At which layer do physical versions disappear? How does the coordinator
//     check that a key was returned by its own partition?
func runSCN003(f *fixture) error {
	g := f.generation()
	entry := int(f.env.Params.Int("entry"))
	count := int(f.env.Params.Int("partitions"))
	const start, end = "k3", "k7"
	inside := func() string { return fmt.Sprintf("k%d", 3+g.Rand().IntN(4)) }
	chosen := g.Rand().Perm(16)[:count]
	hists := make([]history, 0, count)
	for _, i := range chosen {
		p := uint32(i)
		hists = append(hists, history{Partition: p, Over: keyIn(g, inside(), p), Del: keyIn(g, inside(), p), Ghost: keyIn(g, inside(), p),
			Empty: keyIn(g, inside(), p), Below: keyIn(g, "k1", p), Above: keyIn(g, "k9", p)})
	}
	if err := f.saveObservation("scn003-histories", hists); err != nil {
		return err
	}
	f.env.Phase("batch-1-flush")
	n := 0
	put := func(key string, value []byte) error {
		n++
		return f.write(n%5, harness.PutRequest(key, value))
	}
	del := func(key string) error {
		n++
		return f.write(n%5, harness.DeleteRequest(key))
	}
	for _, h := range hists {
		if err := errors.Join(put(h.Over, g.Value(30)), put(h.Del, g.Value(20)), put(h.Empty, g.Value(0)), put(h.Below, g.Value(5)), put(h.Above, g.Value(5))); err != nil {
			return err
		}
	}
	if err := f.converge(); err != nil {
		return err
	}
	for _, h := range hists {
		if err := f.flushPartition(h.Partition); err != nil {
			return err
		}
	}
	f.env.Phase("batch-2-flush")
	for _, h := range hists {
		if err := errors.Join(put(h.Over, g.Value(40)), del(h.Del), del(h.Ghost), del(h.Ghost)); err != nil {
			return err
		}
	}
	if err := f.converge(); err != nil {
		return err
	}
	for _, h := range hists {
		if err := f.flushPartition(h.Partition); err != nil {
			return err
		}
	}
	f.env.Phase("batch-3-memtable")
	for _, key := range []string{"k3", "k7", "k2~", "k70"} { // at start, at end, just below, just above
		if err := put(key, g.Value(12)); err != nil {
			return err
		}
	}
	for _, h := range hists[:3] {
		if err := put(keyIn(g, inside(), h.Partition), g.Value(12)); err != nil {
			return err
		}
	}
	if err := f.converge(); err != nil {
		return err
	}
	if err := f.resetAll(); err != nil {
		return err
	}
	f.env.Phase("scans")
	live := f.scanModel(start, end, 1000)
	if len(live) < 4 {
		return scenarios.Fail("setup", "too few live keys")
	}
	type window struct {
		start, end string
		limit      int
	}
	windows := []window{
		{start, end, 1000},
		{live[1].Key, live[len(live)/2].Key, 1000},
		{live[0].Key, live[1].Key, 1000}, // exactly one item
		{start, end, len(live) - 1}, {start, end, len(live)}, {start, end, len(live) + 1},
		{"k8", "k9", 10},                           // valid range without keys
		{hists[0].Del, hists[0].Del + "0", 10},     // tombstone only
		{hists[1].Ghost, hists[1].Ghost + "0", 10}, // never existed
		{"k7", "k70", 10},                          // the previous end is live and now included
	}
	for i, w := range windows {
		e := (entry + i) % 5
		if err := f.expectScanOK(e, f.scanNow(e, w.start, w.end, w.limit), w.start, w.end, w.limit); err != nil {
			return fmt.Errorf("window %d [%s,%s) limit %d: %w", i, w.start, w.end, w.limit, err)
		}
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	f.env.Phase("invalid-range")
	for _, w := range []window{{start, start, 10}, {end, start, 10}} {
		if err := f.scanNow(entry, w.start, w.end, w.limit).Expect(400, "INVALID_REQUEST"); err != nil {
			return err
		}
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	return f.preparedInvisible(g, hists[0], entry, start, end)
}

// preparedInvisible holds an overwrite in the PREPARE state (CP2 §31.4) and
// proves that scan and GET do not see it; after the release they see the new
// value.
func (f *fixture) preparedInvisible(g *harness.Gen, h history, entry int, start, end string) error {
	f.env.Phase(primaryPrepareQuorum)
	p := h.Partition
	owner := primary(p)
	writer := (owner + 1) % 5
	if writer == entry {
		writer = (owner + 2) % 5
	}
	value := g.Value(48)
	op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: f.sequences[p] + 1}
	digest := mutationDigest(op, h.Over, value, false)
	id := f.reserveID()
	if _, err := f.nodes[owner].ArmFailpoint(f.ctx, id, harness.FailpointRule{Name: primaryPrepareQuorum, Action: harness.ActionPause,
		Filters: &harness.FailpointFilters{PartitionID: harness.Int64(int64(p)), RequestID: &id}, PauseTimeoutMs: harness.Int64(10000)}); err != nil {
		return err
	}
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	req := harness.PutRequest(h.Over, value)
	pendingPut := f.nodes[writer].Send(f.ctx, req.WithRequestID(id).WithTimeoutMs(10000))
	hit, err := harness.WaitToken(f.ctx, f.nodes[owner], nil, id)
	if err != nil {
		return err
	}
	during, err := f.snapshot()
	if err != nil {
		return err
	}
	statusFile := f.statusFile()
	if err := pausedMutation(primaryPrepareQuorum, op, digest, owner, before, during); err != nil {
		return err
	}
	old := f.scanModel(start, end, 1000)
	oldValue, _ := f.model[p][h.Over]
	scanEntry, getEntry := (owner+3)%5, (owner+4)%5
	scanID := f.reserveID()
	pendingScan := f.sendScan(scanEntry, scanID, start, end, 1000, 10000)
	getID := f.reserveID()
	pendingGet := f.nodes[getEntry].Send(f.ctx, harness.GetRequest(h.Over).WithRequestID(getID).WithTimeoutMs(10000))
	scanDone, err := waitDone(f.ctx, pendingScan, 3*time.Second)
	if err != nil {
		return err
	}
	getDone, err := waitDone(f.ctx, pendingGet, 2*time.Second)
	if err != nil {
		return err
	}
	if scanDone {
		if err := f.expectScanOK(scanEntry, pendingScan.Wait(), start, end, 1000); err != nil {
			return fmt.Errorf("scan during PREPARE: %w", err)
		}
	}
	if getDone {
		res := pendingGet.Wait()
		if err := res.Expect(200, ""); err != nil || !slices.Equal(res.Value, oldValue) {
			return errors.Join(errors.New("GET during PREPARE must return the committed value"), err)
		}
	}
	select {
	case <-pendingPut.Done():
		return errors.New("PUT completed while paused before COMMIT")
	default:
	}
	if err := f.nodes[owner].ReleasePause(f.ctx, hit); err != nil {
		return err
	}
	if _, err := f.nodes[owner].DeleteFailpoint(f.ctx, id); err != nil {
		return err
	}
	if err := pendingPut.Wait().Expect(200, ""); err != nil {
		return err
	}
	f.accept(writer, req)
	if !scanDone {
		// The barrier was allowed to hold the scan; then it sees either the
		// old or the new whole state, never the prepared value before COMMIT.
		res := pendingScan.Wait()
		if err := res.Expect(200, ""); err != nil {
			return err
		}
		if errOld, errNew := sameItems(res.Items, old), sameItems(res.Items, f.scanModel(start, end, 1000)); errOld != nil && errNew != nil {
			return fmt.Errorf("held scan matches neither committed state: %w", errors.Join(errOld, errNew))
		}
		f.bookScanOK(scanEntry)
	}
	if !getDone {
		res := pendingGet.Wait()
		if err := res.Expect(200, ""); err != nil || (!slices.Equal(res.Value, oldValue) && !slices.Equal(res.Value, value)) {
			return errors.Join(errors.New("held GET matches neither committed value"), err)
		}
	}
	if getEntry != owner {
		f.want[getEntry]["routesForwarded"]++
	} else {
		f.want[getEntry]["routesLocal"]++
	}
	if err := f.convergePartitions([]uint32{p}); err != nil {
		return err
	}
	if _, err := f.point(entry, harness.GetRequest(h.Over)); err != nil {
		return err
	}
	if err := f.expectScanOK(entry, f.scanNow(entry, start, end, 1000), start, end, 1000); err != nil {
		return err
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	f.credit(boundary{Requirement: "PAUSE:" + primaryPrepareQuorum, Node: storage(owner), Token: id, Partition: &p, Operation: &op, Status: statusFile})
	f.env.OraclePassed("logical view across partitions; prepared value never visible")
	return nil
}

// CP2-SCN-004 (§31.1)
//   - Purpose (D11, §25). The coordinator is the request's ingress node; local and
//     remote primaries produce subresults by the same rules, so the output is the
//     same from every ingress.
//   - Setup. Converged data in all 16 partitions; reset before every call.
//   - Procedure. The same scan bytes through storage-1…5 with different IDs; per call a
//     different set of delayed remote responses.
//   - Oracle. Five identical item lists and observedPartitions, equal to the model; per
//     call only the ingress counts 1 started/1 succeeded/16 sent, the others 0;
//     primaries 16 in total; delayed rules triggered once.
//   - Allowed. A different set of local subscans, message IDs and order.
//   - Forbidden. Forwarding the whole scan to another node, 15 partitions, output
//     depending on the ingress.
//   - Variations. keys-per-partition, delays.
//   - Defense. Who holds the original deadline and merges? How are a local and a remote
//     subscan equivalent in evidence?
func runSCN004(f *fixture) error {
	g := f.generation()
	if err := f.seedKeys(g, int(f.env.Params.Int("keys-per-partition")), 16, 4); err != nil {
		return err
	}
	var first *harness.Result
	for entry := range f.nodes {
		f.env.Phase("scan-via-" + storage(entry))
		if err := f.resetAll(); err != nil {
			return err
		}
		id := f.reserveID()
		var remote []uint32
		for p := range uint32(16) {
			if primary(p) != entry {
				remote = append(remote, p)
			}
		}
		g.Rand().Shuffle(len(remote), func(i, j int) { remote[i], remote[j] = remote[j], remote[i] })
		delays, err := f.delayResponses(entry, id, remote[:f.env.Params.Int("delays")], 150)
		if err != nil {
			return err
		}
		res := f.sendScan(entry, id, scanStart, scanEnd, 1000, 5000).Wait()
		if err := f.expectScanOK(entry, res, scanStart, scanEnd, 1000); err != nil {
			return err
		}
		if err := f.proveDelays(entry, id, delays, "scn004-delays-"+storage(entry)); err != nil {
			return err
		}
		if err := f.verifyCounters(); err != nil {
			return err
		}
		if _, err := f.env.Case.SaveArtifact("cluster/scan-via-"+storage(entry)+".json", res.Body); err != nil {
			return err
		}
		if first == nil {
			first = res
			continue
		}
		if err := sameItems(res.Items, first.Items); err != nil || !slices.Equal(*res.Envelope.ObservedPartitions, *first.Envelope.ObservedPartitions) {
			return fmt.Errorf("scan via %s differs from scan via storage-1: %v", storage(entry), err)
		}
	}
	f.env.OraclePassed("five ingress nodes, identical items and observed partitions")
	return nil
}

// CP2-SCN-005 (§31.1)
//   - Purpose (D11). Completeness is part of correctness: without a proven subresult
//     from every partition there are no public items, even when the limit is already
//     filled.
//   - Setup. Live keys in every partition; exact model; reset before every subcase
//     (non-destructive network rules, same cluster).
//   - Procedure. Separately: dropped request (limit 1), dropped response, request
//     delayed past the deadline, rejected connection, duplicated response of one
//     partition while another is missing, RETURN_ERROR at the hook before the merge.
//   - Oracle. Public error of the required category with failedPartitionIds and
//     requestId, no items/count/observedPartitions; failed +1, succeeded 0, 16 sent;
//     received per primary exactly what was delivered (duplicate +1, missing 0); rule or
//     hook triggered once; a healthy scan afterwards.
//   - Allowed. An exact transport duplicate is deduplicated, but never counted as a
//     second partition.
//   - Forbidden. Partial success, filling the limit from 15 partitions, taking one of
//     two deliveries as the other partition, items in an error.
//   - Variations. entry, timeout-ms (deadline subcase). Forged content
//     (complete=false, bad Base64 or digest, wrong partition/epoch/revision, unsorted
//     key, key outside the range, duplicate, foreign hash ownership, the same key from
//     two partitions) is not reachable through the PI §22 network rules against correct
//     nodes; it is proven by the unit tests of the verification gate in `internal/dscan`
//     (CLAUDE.md §11, question 7).
//   - Defense. Why is a filled limit no proof of completeness? Which cases are transport
//     failures and which local corruption?
func runSCN005(f *fixture) error {
	g := f.generation()
	entry := int(f.env.Params.Int("entry"))
	if err := f.seedKeys(g, 2, 16, 2); err != nil {
		return err
	}
	model := f.scanModel(scanStart, scanEnd, 1000)
	var remote []uint32
	for p := range uint32(16) {
		if primary(p) != entry && p != partition(model[0].Key) {
			remote = append(remote, p)
		}
	}
	g.Rand().Shuffle(len(remote), func(i, j int) { remote[i], remote[j] = remote[j], remote[i] })
	x, y := remote[0], remote[1]
	full := fullReceipt()
	without := func(p uint32) [5]int64 { r := full; r[primary(p)]--; return r }
	rule := func(action string, p uint32, id string, delay int64) harness.NetworkRule {
		return harness.NetworkRule{Action: action, DelayMs: delay, MaxTriggers: 1, MessageType: "PARTITION_SCAN",
			SourceNodeID: storage(entry), TargetNodeID: storage(primary(p)), RequestID: id, PartitionID: new(p), Epoch: new(uint64(1))}
	}
	type subcase struct {
		name    string
		limit   int
		timeout int
		rules   map[uint32]harness.NetworkRule // token suffix = partition
		hook    bool
		want    scanFailure
	}
	timeout := int(f.env.Params.Int("timeout-ms"))
	cases := []subcase{
		{name: "drop-request-filled-limit", limit: 1, timeout: 5000, rules: map[uint32]harness.NetworkRule{x: rule("DROP_REQUEST", x, "", 0)},
			want: scanFailure{503, "PARTITION_UNAVAILABLE", []uint32{x}, 16, without(x), false}},
		{name: "drop-response", limit: 1000, timeout: 5000, rules: map[uint32]harness.NetworkRule{x: rule("DROP_RESPONSE", x, "", 0)},
			want: scanFailure{503, "PARTITION_UNAVAILABLE", []uint32{x}, 16, full, false}},
		{name: "delayed-past-deadline", limit: 1000, timeout: timeout, rules: map[uint32]harness.NetworkRule{x: rule("DELAY_REQUEST", x, "", int64(timeout)+3000)},
			want: scanFailure{504, "DEADLINE_EXCEEDED", []uint32{x}, 16, without(x), true}},
		{name: "rejected-connection", limit: 1000, timeout: 5000, rules: map[uint32]harness.NetworkRule{x: rule("REJECT", x, "", 0)},
			want: scanFailure{503, "PARTITION_UNAVAILABLE", []uint32{x}, 16, without(x), false}},
		{name: "duplicate-and-missing", limit: 1000, timeout: 5000, rules: map[uint32]harness.NetworkRule{x: rule("DUPLICATE_REQUEST", x, "", 0), y: rule("DROP_REQUEST", y, "", 0)},
			want: scanFailure{503, "PARTITION_UNAVAILABLE", []uint32{y}, 16, func() [5]int64 { r := without(y); r[primary(x)]++; return r }(), false}},
		{name: "return-error-before-merge", limit: 1000, timeout: 5000, hook: true,
			want: scanFailure{500, "INTERNAL_ERROR", nil, 16, full, false}},
	}
	node := f.nodes[entry]
	for _, c := range cases {
		f.env.Phase(c.name)
		if err := f.resetAll(); err != nil {
			return err
		}
		id := f.reserveID()
		tokens := map[uint32]string{}
		for p, r := range c.rules {
			r.RequestID = id
			tokens[p] = fmt.Sprintf("%s.p%d", id, p)
			if _, err := node.ArmNetworkRule(f.ctx, tokens[p], r); err != nil {
				return err
			}
		}
		if c.hook {
			if _, err := node.ArmFailpoint(f.ctx, id, harness.FailpointRule{Name: scanHook, Action: harness.ActionReturnError,
				Filters: &harness.FailpointFilters{RequestID: &id}}); err != nil {
				return err
			}
		}
		res := f.sendScan(entry, id, scanStart, scanEnd, c.limit, c.timeout).Wait()
		if err := f.expectScanFailed(entry, res, c.want); err != nil {
			return fmt.Errorf("%s: %w", c.name, err)
		}
		proof := map[string]any{"code": res.Envelope.Code, "failedPartitionIds": res.Envelope.FailedPartitionIDs}
		for p, token := range tokens {
			st, err := harness.WaitNetworkRule(f.ctx, node, token, 1)
			if err != nil {
				return err
			}
			if st.TriggerCount != 1 || st.LastRequestID != id || st.LastTargetNodeID != storage(primary(p)) {
				return fmt.Errorf("%s: rule %s evidence %+v", c.name, token, st)
			}
			if _, err := node.DeleteNetworkRule(f.ctx, token); err != nil {
				return err
			}
			proof[token] = st
		}
		if c.hook {
			st, _, err := node.FailpointStatus(f.ctx, id)
			if err != nil {
				return err
			}
			if !st.Reached() || st.TriggerCount != 1 || st.Action != harness.ActionReturnError {
				return fmt.Errorf("%s: hook evidence %+v", c.name, st)
			}
			if _, err := node.DeleteFailpoint(f.ctx, id); err != nil {
				return err
			}
			proof["hook"] = st
			f.credit(boundary{Requirement: "RETURN_ERROR:" + scanHook, Node: storage(entry), Token: id, Status: f.statusFile()})
		}
		if err := f.verifyCounters(); err != nil {
			return fmt.Errorf("%s: %w", c.name, err)
		}
		if err := f.saveObservation("scn005-"+c.name, proof); err != nil {
			return err
		}
	}
	f.env.Phase("healthy-after")
	if err := f.resetAll(); err != nil {
		return err
	}
	if err := f.expectScanOK(entry, f.scanNow(entry, scanStart, scanEnd, 1000), scanStart, scanEnd, 1000); err != nil {
		return err
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	f.env.OraclePassed("six missing-subresult causes fail whole, no items, failure counted once")
	return nil
}

// CP2-SCN-006 (§31.1)
//   - Purpose (§5, §25.4). Every partition contributes one valid local snapshot; a
//     global snapshot is not promised, but within a partition the sides do not mix.
//   - Setup. Converged keys; partitions A and B remote from the ingress with
//     distinguishable old/new values; reset.
//   - Procedure. (1) Hold B's subscan request (DELAY_REQUEST), prove that A answered
//     with A0 (DELAY_RESPONSE 1 ms triggered), commit A→A1 then B→B1, release B by
//     deleting the rule. (2) PAUSE scan.after-snapshot.before-merge on the primary of
//     partition C, send an overwrite and a delete into C, try a GET of another partition
//     on the same node, release.
//   - Oracle. (1) The merged result has A0 and B1 although that state never existed
//     globally; sorted, unique, within bounds; afterwards A1+B1. (2) C's items match
//     exactly one prefix of the history (before, after the first or after both
//     mutations), the other partitions unchanged; a later scan sees the fully committed
//     model.
//   - Allowed. The CP1 lock holds the mutation until the scan ends; or the mutation
//     proceeds while the old view is held.
//   - Forbidden. Replacing A0 with A1 "for freshness", a mix of sides in C, a public
//     response before the release, order inferred from waiting.
//   - Variations. entry, hold-ms.
//   - Defense. The four causal events behind A0+B1? Which protocol would promise a
//     global snapshot?
func runSCN006(f *fixture) error {
	g := f.generation()
	entry := int(f.env.Params.Int("entry"))
	if err := f.seedKeys(g, 2, 16, 2); err != nil {
		return err
	}
	var remote []uint32
	for p := range uint32(16) {
		if primary(p) != entry {
			remote = append(remote, p)
		}
	}
	g.Rand().Shuffle(len(remote), func(i, j int) { remote[i], remote[j] = remote[j], remote[i] })
	a := remote[0]
	b := remote[1]
	for _, p := range remote[1:] {
		if primary(p) != primary(a) {
			b = p
			break
		}
	}
	firstKey := func(p uint32) string { return slices.Sorted(maps.Keys(f.model[p]))[0] }
	keyA, keyB := firstKey(a), firstKey(b)
	a0 := slices.Clone(f.model[a][keyA])
	if err := f.resetAll(); err != nil {
		return err
	}
	f.env.Phase("held-subscan")
	id := f.reserveID()
	node := f.nodes[entry]
	hold, mark := id+".hold", id+".a"
	if _, err := node.ArmNetworkRule(f.ctx, hold, harness.NetworkRule{Action: "DELAY_REQUEST", DelayMs: f.env.Params.Int("hold-ms"), MaxTriggers: 1,
		MessageType: "PARTITION_SCAN", SourceNodeID: storage(entry), TargetNodeID: storage(primary(b)), RequestID: id, PartitionID: new(b), Epoch: new(uint64(1))}); err != nil {
		return err
	}
	if _, err := node.ArmNetworkRule(f.ctx, mark, harness.NetworkRule{Action: "DELAY_RESPONSE", DelayMs: 1, MaxTriggers: 1,
		MessageType: "PARTITION_SCAN", SourceNodeID: storage(entry), TargetNodeID: storage(primary(a)), RequestID: id, PartitionID: new(a), Epoch: new(uint64(1))}); err != nil {
		return err
	}
	before, err := f.snapshot()
	if err != nil {
		return err
	}
	pending := f.sendScan(entry, id, scanStart, scanEnd, 1000, 10000)
	held, err := harness.WaitNetworkRule(f.ctx, node, hold, 1)
	if err != nil {
		return err
	}
	marked, err := harness.WaitNetworkRule(f.ctx, node, mark, 1)
	if err != nil {
		return err
	}
	if held.LastRequestID != id || marked.LastRequestID != id || marked.LastCode != "OK" {
		return errors.New("held request or A0 result evidence missing")
	}
	during, err := f.snapshot()
	if err != nil {
		return err
	}
	// Only the held request and A's response are proven at this moment; the
	// other subscans to B's node may still be in flight, so the bound is an
	// upper one. The exact 16 is checked by verifyCounters after the response.
	if during[primary(b)].Stats["partitionSubscansReceived"]-before[primary(b)].Stats["partitionSubscansReceived"] > primaryCount(primary(b))-1 {
		return errors.New("partition B received its subscan while held")
	}
	writer := (primary(a) + 1) % 5
	if err := f.write(writer, harness.PutRequest(keyA, g.Value(24))); err != nil {
		return err
	}
	if err := f.awaitApplied(a); err != nil {
		return err
	}
	if err := f.write(writer, harness.PutRequest(keyB, g.Value(24))); err != nil {
		return err
	}
	if err := f.awaitApplied(b); err != nil {
		return err
	}
	select {
	case <-pending.Done():
		return errors.New("public response while B was held")
	default:
	}
	if _, err := node.DeleteNetworkRule(f.ctx, hold); err != nil {
		return err
	}
	res := pending.Wait()
	if err := res.Expect(200, ""); err != nil {
		return err
	}
	expected := f.scanModel(scanStart, scanEnd, 1000)
	for i := range expected {
		if expected[i].Key == keyA {
			expected[i].Value = a0 // A was scanned before A1, B after B1
		}
	}
	if err := sameItems(res.Items, expected); err != nil {
		return fmt.Errorf("A0+B1 expected: %w", err)
	}
	f.bookScanOK(entry)
	f.evidence.Coverage["A0+B1"]++
	if _, err := node.DeleteNetworkRule(f.ctx, mark); err != nil {
		return err
	}
	if err := f.saveObservation("scn006-held", map[string]any{"partitionA": a, "partitionB": b, "hold": held, "mark": marked}); err != nil {
		return err
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	if err := f.expectScanOK(entry, f.scanNow(entry, scanStart, scanEnd, 1000), scanStart, scanEnd, 1000); err != nil {
		return err
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	f.env.OraclePassed("A0+B1 merged from two valid local snapshots; A1+B1 afterwards")
	return f.localSnapshotPause(g, (entry+1)%5)
}

// localSnapshotPause is the second SCN-006 subcase: the CP1 pause after the
// snapshot of one partition while an overwrite and a delete arrive in it.
func (f *fixture) localSnapshotPause(g *harness.Gen, entry int) error {
	f.env.Phase(localScanHook)
	var c uint32
	for p := range uint32(16) {
		if primary(p) != entry && len(f.model[p]) >= 2 {
			c = p
			break
		}
	}
	keys := slices.Sorted(maps.Keys(f.model[c]))
	c1, c2 := keys[0], keys[1]
	s0 := maps.Clone(f.model[c])
	s1 := maps.Clone(s0)
	newValue := g.Value(24)
	s1[c1] = newValue
	s2 := maps.Clone(s1)
	delete(s2, c2)
	owner := primary(c)
	id := f.reserveID()
	if _, err := f.nodes[owner].ArmFailpoint(f.ctx, id, harness.FailpointRule{Name: localScanHook, Action: harness.ActionPause,
		Filters: &harness.FailpointFilters{PartitionID: harness.Int64(int64(c))}, PauseTimeoutMs: harness.Int64(10000)}); err != nil {
		return err
	}
	pending := f.sendScan(entry, id, scanStart, scanEnd, 1000, 10000)
	hit, err := harness.WaitToken(f.ctx, f.nodes[owner], nil, id)
	if err != nil {
		return err
	}
	if _, err := f.snapshot(); err != nil {
		return err
	}
	statusFile := f.statusFile()
	writer := (owner + 2) % 5
	put, del := harness.PutRequest(c1, newValue), harness.DeleteRequest(c2)
	pendingPut := f.nodes[writer].Send(f.ctx, put.WithRequestID(f.reserveID()).WithTimeoutMs(10000))
	pendingDel := f.nodes[writer].Send(f.ctx, del.WithRequestID(f.reserveID()).WithTimeoutMs(10000))
	// A paused partition does not stall another one on the same node.

	var other string
	for p := range uint32(16) {
		if p != c && primary(p) == owner {
			other = slices.Sorted(maps.Keys(f.model[p]))[0]
			break
		}
	}
	if _, err := f.point(owner, harness.GetRequest(other)); err != nil {
		return err
	}
	select {
	case <-pending.Done():
		return errors.New("public response before the local snapshot pause was released")
	default:
	}
	if err := f.nodes[owner].ReleasePause(f.ctx, hit); err != nil {
		return err
	}
	if _, err := f.nodes[owner].DeleteFailpoint(f.ctx, id); err != nil {
		return err
	}
	res := pending.Wait()
	if err := res.Expect(200, ""); err != nil {
		return err
	}
	state, err := localView(res.Items, c, []map[string][]byte{s0, s1, s2})
	if err != nil {
		return err
	}
	var rest, restModel []harness.Item
	for _, it := range res.Items {
		if partition(it.Key) != c {
			rest = append(rest, it)
		}
	}
	for _, it := range f.scanModel(scanStart, scanEnd, 1000) {
		if partition(it.Key) != c {
			restModel = append(restModel, it)
		}
	}
	if err := sameItems(rest, restModel); err != nil {
		return fmt.Errorf("other partitions changed during the local pause: %w", err)
	}
	f.bookScanOK(entry)
	if err := pendingPut.Wait().Expect(200, ""); err != nil {
		return err
	}
	f.accept(writer, put)
	if err := pendingDel.Wait().Expect(200, ""); err != nil {
		return err
	}
	f.accept(writer, del)
	if err := f.convergePartitions([]uint32{c}); err != nil {
		return err
	}
	if err := f.expectScanOK(entry, f.scanNow(entry, scanStart, scanEnd, 1000), scanStart, scanEnd, 1000); err != nil {
		return err
	}
	if err := f.verifyCounters(); err != nil {
		return err
	}
	f.credit(boundary{Requirement: "PAUSE:" + localScanHook, Node: storage(owner), Token: id, Partition: &c, Status: statusFile})
	if err := f.saveObservation("scn006-local-snapshot", map[string]any{"partition": c, "stateIndex": state}); err != nil {
		return err
	}
	f.env.OraclePassed(fmt.Sprintf("one consistent local view of p%d (history prefix %d), full model afterwards", c, state))
	return nil
}
