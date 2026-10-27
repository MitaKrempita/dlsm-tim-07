// Owner: Paja.
//
// wal001.go is CP1-WAL-001 (spec §29.2): acknowledged mutations survive a
// SIGKILL through the WAL alone, recovery replays them into a new active
// WAL, and sequence assignment continues above the recovered history.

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
	"time"

	"dlsm/test/harness"
)

var wal001Params = []ParamSpec{
	{Name: "mutations", Kind: IntParam, Default: "30", Min: 25, Max: 10000, Help: "potvrđene mutacije pre SIGKILL-a, najmanje 25 (§29.2)"},
	{Name: "key-space", Kind: IntParam, Default: "8", Min: 2, Max: 1000, Help: "broj ključeva iz kojih se biraju mutacije (§30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "32", Min: 1, Max: 262144, Help: "najveća veličina binarne vrednosti (§30)"},
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "1048576", Min: 1, Max: 1 << 30, Help: "MEMTABLE_MAX_BYTES; manji prag izaziva flush ranijih generacija (§29.2, §30)"},
	{Name: "scans", Kind: IntParam, Default: "3", Min: 1, Max: 100, Help: "ograničena skeniranja posle svakog restarta (§29.2)"},
	{Name: "scan-limit", Kind: IntParam, Default: "4", Min: 1, Max: 1000, Help: "limit svakog skeniranja (§30)"},
}

// wal001Key is the i-th key of the key space; wal001Ghost is never
// written, so its DELETE is a DELETE of an absent key.
func wal001Key(i int) string { return fmt.Sprintf("wal001-k%04d", i) }

const (
	wal001Ghost = "wal001-ghost"
	wal001After = "wal001-after"
)

// wal001Plan draws the mutations: five fixed ones cover every kind the
// scenario requires (binary PUT, overwrite, empty value, DELETE of a live
// key, DELETE of an absent key), the rest are drawn from the seed.
func wal001Plan(gen *harness.Gen, n, keys, valueBytes int) []mutation {
	value := func() []byte { return gen.Value(1 + gen.Rand().IntN(valueBytes)) }
	plan := []mutation{
		{Kind: "PUT", Key: wal001Key(0), Value: value()},
		{Kind: "PUT", Key: wal001Key(0), Value: value()},
		{Kind: "PUT", Key: wal001Key(1), Value: []byte{}},
		{Kind: "DELETE", Key: wal001Key(0)},
		{Kind: "DELETE", Key: wal001Ghost},
	}
	r := gen.Rand()
	for len(plan) < n {
		key := wal001Key(r.IntN(keys))
		switch p := r.IntN(100); {
		case p < 20:
			plan = append(plan, mutation{Kind: "DELETE", Key: key})
		case p < 30:
			plan = append(plan, mutation{Kind: "PUT", Key: key, Value: []byte{}})
		default:
			plan = append(plan, mutation{Kind: "PUT", Key: key, Value: value()})
		}
	}
	return plan
}

// 1 Clean volume, MemTable threshold from the parameter (default large
// enough that no rotation happens), counters reset; 2 `mutations`
// sequential PUT/DELETE (fixed prefix: binary PUT, overwrite, empty value,
// DELETE, DELETE of a never written key; the rest from the seed), a GET
// after every fifth; SIGKILL; restart; GET of every key and `scans`
// bounded SCANs; one more PUT; SIGKILL; restart; the same reads; 3 no
// failpoint, both crashes are SIGKILL (CLAUDE.md §10-K2); 4 every mutation
// 200; 5 model after each restart equals the model of all acknowledged
// mutations, plus the extra PUT after the second; 6 before the first kill
// walForcesSucceeded = walAppendsCompleted = mutations since resetEpoch;
// after the restart walRecordsReplayed = acknowledged mutations above
// flushedThroughSequence, walAppendAttempts = 0, a new ACTIVE segment
// with an ID above every earlier one and only its header, nextSequence =
// highest acknowledged sequence + 1, and the extra PUT gets exactly that
// sequence; lifecycle READY; 7 I1 and I6. Not proven: that Sync reached
// the device (SIGKILL keeps the page cache, CLAUDE.md §10-K13; the force
// counters prove the call), torn or corrupt tails (WAL-002, WAL-003).
func runWAL001(ctx context.Context, env *Env) error {
	env.Phase("setup")
	n := int(env.Params.Int("mutations"))
	keys := int(env.Params.Int("key-space"))
	valueBytes := int(env.Params.Int("value-bytes"))
	threshold := env.Params.Int("memtable-max-bytes")
	scans := int(env.Params.Int("scans"))
	limit := int(env.Params.Int("scan-limit"))

	s, err := env.Case.Subcase("wal001")
	if err != nil {
		return err
	}
	node, err := env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return err
	}
	client := env.Case.NewClient(s, node)
	start := func() error {
		readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second) // standalone ready budget, PI §26.1
		defer cancel()
		if err := harness.Restart(readyCtx, node, harness.StartOptions{TestMode: true, MemtableMaxBytes: threshold}); err != nil {
			return err
		}
		return harness.WaitReady(readyCtx, client, node)
	}
	kill := func() error {
		if err := node.Kill(); err != nil {
			return err
		}
		exitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_, err := harness.WaitExit(exitCtx, node)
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
	status := func() (*harness.StorageStatus, error) {
		st, _, err := client.StorageStatus(ctx)
		if err != nil {
			return nil, err
		}
		if st.Stats == nil || st.Manifest == nil || st.ActiveMemtable == nil {
			return nil, errors.New("nepotpun storage status")
		}
		return st, nil
	}
	model := kvState{}
	allKeys := []string{wal001Ghost, wal001After}
	for i := range keys {
		allKeys = append(allKeys, wal001Key(i))
	}
	gen := harness.NewGen(env.Seed)
	// readAll checks GET of every key and `scans` bounded SCANs over
	// seed-chosen ranges against the model.
	readAll := func(when string) error {
		for _, k := range allKeys {
			res := client.Get(ctx, k)
			want, ok := model[k]
			if !ok {
				if err := res.Expect(http.StatusNotFound, "NOT_FOUND"); err != nil {
					return fmt.Errorf("GET %s %s: %w", k, when, err)
				}
				continue
			}
			if err := res.Expect(http.StatusOK, ""); err != nil {
				return fmt.Errorf("GET %s %s: %w", k, when, err)
			}
			if !res.Found || !bytes.Equal(res.Value, want) {
				return fmt.Errorf("GET %s %s: bajtovi se razlikuju od modela", k, when)
			}
		}
		sorted := slices.Sorted(maps.Keys(model))
		for range scans {
			a, b := gen.Rand().IntN(keys), gen.Rand().IntN(keys)
			startKey, endKey := wal001Key(min(a, b)), wal001Key(max(a, b))+"~" // ~ sorts after every key byte
			var expected []string
			for _, k := range sorted {
				if k >= startKey && k < endKey && len(expected) < limit {
					expected = append(expected, k)
				}
			}
			res := client.Scan(ctx, startKey, endKey, limit)
			if err := res.Expect(http.StatusOK, ""); err != nil {
				return fmt.Errorf("SCAN [%s,%s) %s: %w", startKey, endKey, when, err)
			}
			if err := checkScanItems(res, expected, model); err != nil {
				return fmt.Errorf("SCAN [%s,%s) %s: %w", startKey, endKey, when, err)
			}
		}
		env.OraclePassed("WAL-001 GET i SCAN " + when)
		return nil
	}
	if err := start(); err != nil {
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
	// seqs are the sequences of the acknowledged mutations, read from the
	// status after each one (activeMemtable.maxSequence), never assumed.
	var seqs []int64
	var lastSeq int64
	for i, m := range wal001Plan(gen, n, keys, valueBytes) {
		var res *harness.Result
		if m.Kind == "PUT" {
			res = client.Put(ctx, m.Key, m.Value)
		} else {
			res = client.Delete(ctx, m.Key)
		}
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("mutacija %d (%s %s): %w", i, m.Kind, m.Key, err)
		}
		env.RecordOperation(int64(res.Index))
		model.apply(m)
		st, err := status()
		if err != nil {
			return err
		}
		seq := st.ActiveMemtable.MaxSequence
		if seq == nil || *seq <= lastSeq {
			return fmt.Errorf("mutacija %d: activeMemtable.maxSequence %s posle %d", i, showSeq(seq), lastSeq)
		}
		lastSeq = *seq
		seqs = append(seqs, lastSeq)
		if i%5 == 4 {
			get := client.Get(ctx, m.Key)
			want, ok := model[m.Key]
			if ok && (get.Expect(http.StatusOK, "") != nil || !bytes.Equal(get.Value, want)) ||
				!ok && get.Expect(http.StatusNotFound, "NOT_FOUND") != nil {
				return fmt.Errorf("GET %s posle mutacije %d se ne slaže sa modelom", m.Key, i)
			}
		}
	}
	if err := env.RecordModel(map[string]any{"digest": model.digest(), "keys": len(model)}); err != nil {
		return err
	}

	env.Phase("before-kill")
	// Maintenance idle and no immutable MemTable, so flushedThroughSequence
	// on disk is the one read here (a smaller threshold flushes earlier
	// generations, §29.2 variations).
	idleCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	before, err := harness.WaitStatus(idleCtx, client, node, "maintenance-idle", func(st *harness.StorageStatus) (bool, string) {
		ok := st.Maintenance != nil && st.Maintenance.Operation == "NONE" && st.ImmutableMemtable == nil
		return ok, "maintenance and immutableMemtable"
	})
	if err != nil {
		return err
	}
	if err := save("status-before-kill", before); err != nil {
		return err
	}
	c := before.Stats
	if c == nil || c.ResetEpoch != epoch || c.WalForcesSucceeded != int64(n) || c.WalAppendsCompleted != int64(n) {
		return fmt.Errorf("od resetEpoch %d: walForcesSucceeded %d, walAppendsCompleted %d; očekivano po %d (jedan force po potvrđenoj mutaciji)",
			epoch, c.WalForcesSucceeded, c.WalAppendsCompleted, n)
	}
	env.OraclePassed("WAL-001 jedan uspešan force po mutaciji")
	flushed := before.Manifest.FlushedThroughSequence
	var maxSegment int64
	for _, w := range before.WALSegments {
		maxSegment = max(maxSegment, w.SegmentID)
	}
	var above int64
	for _, q := range seqs {
		if q > flushed {
			above++
		}
	}
	env.RecordID("lastAcknowledgedSequence", strconv.FormatInt(lastSeq, 10))
	env.RecordID("flushedThroughSequence", strconv.FormatInt(flushed, 10))

	env.Phase("crash-1")
	if err := kill(); err != nil {
		return err
	}
	if err := start(); err != nil {
		return fmt.Errorf("restart posle SIGKILL-a: %w", err)
	}

	env.Phase("recovery-1")
	after, err := status()
	if err != nil {
		return err
	}
	if err := save("status-after-restart", after); err != nil {
		return err
	}
	if after.Lifecycle != "READY" {
		return fmt.Errorf("lifecycle %s posle oporavka", after.Lifecycle)
	}
	if got := after.Stats.WalRecordsReplayed; got != above {
		return fmt.Errorf("walRecordsReplayed %d, očekivano %d (potvrđene mutacije iznad flushedThroughSequence %d)", got, above, flushed)
	}
	if a := after.Stats; a.WalAppendAttempts != 0 || a.WalBytesWritten != 0 {
		return fmt.Errorf("oporavak je dopisivao u WAL: walAppendAttempts %d, walBytesWritten %d", a.WalAppendAttempts, a.WalBytesWritten)
	}
	var active *harness.WALSegmentStatus
	for i, w := range after.WALSegments {
		if w.Role == "ACTIVE" {
			active = &after.WALSegments[i]
		}
	}
	if active == nil || active.SegmentID <= maxSegment || active.SegmentID != after.ActiveMemtable.WalSegmentID ||
		active.SizeBytes != walSegmentHeaderBytes || active.MinSequence != nil {
		return fmt.Errorf("nema novog praznog ACTIVE segmenta sa ID-jem većim od %d: %+v", maxSegment, after.WALSegments)
	}
	if after.NextSequence == nil || *after.NextSequence != lastSeq+1 {
		return fmt.Errorf("nextSequence %s, očekivano %d (najveći važeći zapis + 1)", showSeq(after.NextSequence), lastSeq+1)
	}
	env.RecordID("activeWalSegmentId", strconv.FormatInt(active.SegmentID, 10))
	env.OraclePassed("WAL-001 replay, nov aktivni WAL i nextSequence")
	if err := readAll("posle prvog restarta"); err != nil {
		return err
	}

	env.Phase("extra-mutation")
	extra := mutation{Kind: "PUT", Key: wal001After, Value: gen.Value(valueBytes)}
	if err := client.Put(ctx, extra.Key, extra.Value).Expect(http.StatusOK, ""); err != nil {
		return fmt.Errorf("dodatna mutacija: %w", err)
	}
	model.apply(extra)
	st, err := status()
	if err != nil {
		return err
	}
	if seq := st.ActiveMemtable.MaxSequence; seq == nil || *seq != lastSeq+1 {
		return fmt.Errorf("dodatna mutacija ima sequence %s, očekivano %d", showSeq(seq), lastSeq+1)
	}
	env.OraclePassed("WAL-001 dodatna mutacija dobija nextSequence")

	env.Phase("crash-2")
	if err := kill(); err != nil {
		return err
	}
	if err := start(); err != nil {
		return fmt.Errorf("drugi restart: %w", err)
	}
	if err := readAll("posle drugog restarta"); err != nil {
		return err
	}
	final, err := status()
	if err != nil {
		return err
	}
	if final.NextSequence == nil || *final.NextSequence != lastSeq+2 {
		return fmt.Errorf("posle drugog restarta nextSequence %s, očekivano %d", showSeq(final.NextSequence), lastSeq+2)
	}
	return save("status-final", final)
}
