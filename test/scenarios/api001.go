// Owner: Boki.
//
// api001.go is CP1-API-001 (spec §29.1): one key overwritten several
// times, once with the empty value, read back after every write, without
// any failpoint.

package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
)

var api001Params = []ParamSpec{
	{Name: "key", Kind: StringParam, Default: "alpha", Help: "ključ (§30)"},
	{Name: "scan-end", Kind: StringParam, Default: "alphb", Help: "isključiva gornja granica skeniranja, veća od ključa (§30)"},
	{Name: "scan-limit", Kind: IntParam, Default: "10", Min: 2, Max: 1000, Help: "limit skeniranja, veći od jedan (§29.1, §30)"},
	{Name: "overwrites", Kind: IntParam, Default: "2", Min: 1, Max: 1000, Help: "broj prepisivanja; PUT-ova je overwrites+1 (§30)"},
	{Name: "empty-position", Kind: IntParam, Default: "0", Min: 0, Max: 1001, Help: "redni broj (od 1) PUT-a sa praznom vrednošću; 0 = poslednji (§30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 1, Max: 262144, Help: "veličina neprazne binarne vrednosti, do javnog maksimuma (§30)"},
}

// api001ValidKey is the public key rule: 1..128 bytes of [A-Za-z0-9._~-].
func api001ValidKey(k string) bool {
	return len(k) >= 1 && len(k) <= 128 && strings.IndexFunc(k, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._~-", r))
	}) < 0
}

// api001NodeStatus is the part of GET /admin/v1/status this scenario reads
// (spec §24).
type api001NodeStatus struct {
	Lifecycle  string `json:"lifecycle"`
	Partitions []struct {
		PartitionID          *int64 `json:"partitionId"`
		Epoch                *int64 `json:"epoch"`
		Ready                bool   `json:"ready"`
		LastAcceptedSequence *int64 `json:"lastAcceptedSequence"`
		LastDurableSequence  *int64 `json:"lastDurableSequence"`
	} `json:"partitions"`
}

// 1 Clean volume, default MemTable threshold, counters reset; 2 PUT then
// GET of key, overwrites+1 times (one value empty, the rest binary and
// each different from the one before), then SCAN [key,scan-end) with a
// limit > 1; 3 no failpoint; 4 every PUT 200; 5 model: key = the last
// value (by default the empty one); 6 everything in the active MemTable
// and the active WAL segment, no SSTable; 7 I1–I3, the empty value is a
// stored PUT, not a tombstone or absence. Not proven: survival of a crash
// (WAL-*), deletes (API-002), concurrency (API-004, API-005).
func runAPI001(ctx context.Context, env *Env) error {
	env.Phase("setup")
	key, scanEnd := env.Params.String("key"), env.Params.String("scan-end")
	puts := env.Params.Int("overwrites") + 1
	emptyAt := env.Params.Int("empty-position")
	if emptyAt == 0 {
		emptyAt = puts
	}
	limit := int(env.Params.Int("scan-limit"))
	switch {
	case !api001ValidKey(key) || !api001ValidKey(scanEnd):
		return Fail("setup", "key %q i scan-end %q moraju biti važeći ključevi", key, scanEnd)
	case key >= scanEnd:
		return Fail("setup", "scan-end %q mora biti veći od ključa %q po bajtovima", scanEnd, key)
	case emptyAt > puts:
		return Fail("setup", "empty-position %d je veći od broja PUT-ova %d", emptyAt, puts)
	}
	s, err := env.Case.Subcase("api001")
	if err != nil {
		return err
	}
	node, err := env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return err
	}
	client := env.Case.NewClient(s, node)
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second) // standalone ready budget, PI §26.1
	defer cancel()
	if err := harness.Restart(readyCtx, node, harness.StartOptions{TestMode: true}); err != nil {
		return err
	}
	if err := harness.WaitReady(readyCtx, client, node); err != nil {
		return err
	}
	save := func(name string, v any) error {
		b, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		_, err = env.Case.SaveArtifact(s.Name+"/"+name+".json", b)
		return err
	}

	env.Phase("reset")
	reset, _, err := client.ResetStats(ctx)
	if err != nil {
		return err
	}
	epoch := reset.ResetEpoch
	env.RecordID("resetEpoch", strconv.FormatInt(epoch, 10))

	env.Phase("mutations")
	gen := harness.NewGen(env.Seed)
	model := kvState{}
	var prev []byte
	for i := int64(1); i <= puts; i++ {
		value := []byte{}
		if i != emptyAt {
			value = gen.Value(int(env.Params.Int("value-bytes")))
			for bytes.Equal(value, prev) {
				value = gen.Value(len(value))
			}
		}
		prev = value
		put := client.Put(ctx, key, value)
		if err := put.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("PUT %d: %w", i, err)
		}
		env.RecordOperation(int64(put.Index))
		model.apply(mutation{Kind: "PUT", Key: key, Value: value})
		if err := env.RecordModel(map[string]any{"digest": model.digest(), "puts": i}); err != nil {
			return err
		}
		get := client.Get(ctx, key)
		if err := get.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("GET posle PUT %d: %w", i, err)
		}
		want := model[key]
		if !get.Found || !bytes.Equal(get.Value, want) {
			return fmt.Errorf("GET posle PUT %d: %d bajtova, očekivano tačno %d iz modela", i, len(get.Value), len(want))
		}
		if len(want) == 0 && *get.Envelope.Value != "" {
			return fmt.Errorf("GET posle PUT %d: prazna vrednost nije \"\"", i)
		}
		env.OraclePassed(fmt.Sprintf("API-001 GET posle PUT %d", i))
	}
	final := model[key]

	env.Phase("scan")
	var expected []string
	for _, k := range slices.Sorted(maps.Keys(model)) {
		if k >= key && k < scanEnd && len(expected) < limit {
			expected = append(expected, k)
		}
	}
	res := client.Scan(ctx, key, scanEnd, limit)
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	if err := checkScanItems(res, expected, model); err != nil {
		return fmt.Errorf("SCAN [%s,%s) limit %d: %w", key, scanEnd, limit, err)
	}
	env.OraclePassed("API-001 SCAN")

	env.Phase("storage-status")
	st, _, err := client.StorageStatus(ctx)
	if err != nil {
		return err
	}
	if err := save("storage-status", st); err != nil {
		return err
	}
	if st.Stats == nil || st.Manifest == nil || st.ActiveMemtable == nil {
		return errors.New("nepotpun storage status")
	}
	am := st.ActiveMemtable
	env.RecordID("walSegmentId", strconv.FormatInt(am.WalSegmentID, 10))
	env.RecordID("manifestGeneration", strconv.FormatInt(st.Manifest.ManifestGeneration, 10))
	c := st.Stats
	switch {
	case st.Lifecycle != "READY":
		return fmt.Errorf("lifecycle %s, očekivano READY", st.Lifecycle)
	case c.ResetEpoch != epoch:
		return fmt.Errorf("resetEpoch %d, očekivano %d", c.ResetEpoch, epoch)
	case c.WalAppendAttempts != puts || c.WalAppendsCompleted != puts || c.WalForceAttempts != puts || c.WalForcesSucceeded != puts:
		return fmt.Errorf("WAL brojači append %d/%d, force %d/%d (pokušaj/uspeh), očekivano po %d", c.WalAppendAttempts, c.WalAppendsCompleted, c.WalForceAttempts, c.WalForcesSucceeded, puts)
	case st.NextSequence == nil || *st.NextSequence != puts+1:
		return fmt.Errorf("nextSequence %s, očekivano %d", showSeq(st.NextSequence), puts+1)
	case st.ImmutableMemtable != nil || len(st.SSTables) != 0 || st.Manifest.FlushedThroughSequence != 0:
		return errors.New("postoji nepromenljiva MemTable, SSTable ili flush; prag nije smeo biti dostignut")
	case am.EntryCount != 1:
		return fmt.Errorf("aktivna MemTable ima %d zapisa, očekivan jedan za %s", am.EntryCount, key)
	case am.LogicalBytes != int64(32+len(key)+len(final)):
		return fmt.Errorf("logicalBytes %d, očekivano %d (32+ključ+vrednost)", am.LogicalBytes, 32+len(key)+len(final))
	case am.MaxSequence == nil || *am.MaxSequence != puts:
		return fmt.Errorf("activeMemtable.maxSequence %s, očekivano %d", showSeq(am.MaxSequence), puts)
	}
	var active *harness.WALSegmentStatus
	for i := range st.WALSegments {
		if st.WALSegments[i].SegmentID == am.WalSegmentID {
			active = &st.WALSegments[i]
		}
	}
	if active == nil || active.Role != "ACTIVE" {
		return fmt.Errorf("WAL segment %d nije ACTIVE u statusu", am.WalSegmentID)
	}
	if active.MinSequence == nil || *active.MinSequence != 1 || active.MaxSequence == nil || *active.MaxSequence != puts {
		return fmt.Errorf("aktivni WAL segment pokriva %s..%s, očekivano 1..%d", showSeq(active.MinSequence), showSeq(active.MaxSequence), puts)
	}
	env.OraclePassed("API-001 storage status")

	env.Phase("node-status")
	ns := client.Call(ctx, harness.Request{Port: harness.AdminPort, Method: http.MethodGet, Path: "/admin/v1/status", Op: "NODE_STATUS"})
	if ns.Outcome != harness.OutcomeResponse || ns.HTTPStatus != http.StatusOK || ns.CheckErr != nil {
		return fmt.Errorf("GET /admin/v1/status: %s HTTP %d %v", ns.Outcome, ns.HTTPStatus, ns.CheckErr)
	}
	var node001 api001NodeStatus
	if err := json.Unmarshal(ns.Body, &node001); err != nil {
		return fmt.Errorf("GET /admin/v1/status: %w", err)
	}
	if err := save("node-status", node001); err != nil {
		return err
	}
	if len(node001.Partitions) != 1 {
		return fmt.Errorf("status ima %d particija, očekivana jedna", len(node001.Partitions))
	}
	p := node001.Partitions[0]
	switch {
	case p.PartitionID == nil || *p.PartitionID != 0 || p.Epoch == nil || *p.Epoch != 0 || !p.Ready:
		return errors.New("particija nije {partitionId 0, epoch 0, ready true}")
	case p.LastAcceptedSequence == nil || *p.LastAcceptedSequence != puts:
		return fmt.Errorf("lastAcceptedSequence %s, očekivano %d", showSeq(p.LastAcceptedSequence), puts)
	case p.LastDurableSequence == nil || *p.LastDurableSequence != puts:
		return fmt.Errorf("lastDurableSequence %s, očekivano %d", showSeq(p.LastDurableSequence), puts)
	}
	env.OraclePassed("API-001 node status")
	return nil
}
