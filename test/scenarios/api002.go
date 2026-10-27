// Owner: Boki.
//
// api002.go is CP1-API-002 (spec §29.1): deleting an existing and a never
// written key, through a manual flush and a SIGKILL restart, with the
// tombstones checked in the published SSTable.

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

var api002Params = []ParamSpec{
	{Name: "key", Kind: StringParam, Default: "alpha", Help: "postojeći ključ (§30)"},
	{Name: "ghost-key", Kind: StringParam, Default: "ghost", Help: "nikad stvoren ključ, različit od key (§30)"},
	{Name: "overwrites", Kind: IntParam, Default: "0", Min: 0, Max: 100, Help: "prepisivanja ključa pre brisanja; PUT-ova je overwrites+1 (§29.1)"},
	{Name: "delete-repeats", Kind: IntParam, Default: "1", Min: 1, Max: 100, Help: "koliko puta se šalje DELETE svakog ključa (§29.1)"},
	{Name: "inspect-when", Kind: StringParam, Default: "before-restart", Choices: []string{"before-restart", "after-restart"}, Help: "pregled SSTable pre ili posle restarta (§29.1)"},
	{Name: "scan-limit", Kind: IntParam, Default: "100", Min: 1, Max: 1000, Help: "limit skeniranja koje pokriva oba ključa (§30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 1, Max: 262144, Help: "veličina binarnih vrednosti, do javnog maksimuma (§30)"},
}

// 1 Clean volume; key written overwrites+1 times with binary values,
// counters reset before; 2 delete-repeats × (DELETE key, GET key), the
// same for ghost-key, manual flush, SIGKILL, restart, GET both, SCAN over
// both; 3 no failpoint, the crash is SIGKILL; 4 every PUT and DELETE 200,
// every GET after a DELETE 404 NOT_FOUND; 5 model empty (both absent);
// 6 one published SSTable holding a tombstone for each key at the
// sequence of its last DELETE, flushedThroughSequence covering both;
// 7 I3, I8, a DELETE is a full mutation even for an absent key. Not
// proven: older versions spread over several tables (SST-005, CMP-002).
func runAPI002(ctx context.Context, env *Env) error {
	env.Phase("setup")
	key, ghost := env.Params.String("key"), env.Params.String("ghost-key")
	puts := env.Params.Int("overwrites") + 1
	repeats := env.Params.Int("delete-repeats")
	limit := int(env.Params.Int("scan-limit"))
	if !api001ValidKey(key) || !api001ValidKey(ghost) || key == ghost || max(len(key), len(ghost)) > 127 {
		return Fail("setup", "key %q i ghost-key %q moraju biti različiti važeći ključevi do 127 znakova", key, ghost)
	}
	scanStart, scanEnd := min(key, ghost), max(key, ghost)+"~" // ~ is the largest key byte
	s, err := env.Case.Subcase("api002")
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
		if err := harness.Restart(readyCtx, node, harness.StartOptions{TestMode: true}); err != nil {
			return err
		}
		return harness.WaitReady(readyCtx, client, node)
	}
	kill := func() error { // SIGKILL, never a graceful stop (CLAUDE.md §10-K2)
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
	// bothAbsent checks GET 404 NOT_FOUND for both keys and a SCAN over
	// both that returns exactly the model's keys in range (none).
	bothAbsent := func(when string) error {
		for _, k := range []string{key, ghost} {
			if err := client.Get(ctx, k).Expect(http.StatusNotFound, "NOT_FOUND"); err != nil {
				return fmt.Errorf("GET %s %s: %w", k, when, err)
			}
		}
		var expected []string
		for _, k := range slices.Sorted(maps.Keys(model)) {
			if k >= scanStart && k < scanEnd && len(expected) < limit {
				expected = append(expected, k)
			}
		}
		res := client.Scan(ctx, scanStart, scanEnd, limit)
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("SCAN %s: %w", when, err)
		}
		if err := checkScanItems(res, expected, model); err != nil {
			return fmt.Errorf("SCAN [%s,%s) %s: %w", scanStart, scanEnd, when, err)
		}
		env.OraclePassed("API-002 GET i SCAN " + when)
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
	// lastSeq is the sequence of the newest mutation, read from the status
	// (activeMemtable.maxSequence) after each one, never assumed.
	var lastSeq int64
	mutate := func(m mutation) (int64, error) {
		var res *harness.Result
		if m.Kind == "PUT" {
			res = client.Put(ctx, m.Key, m.Value)
		} else {
			res = client.Delete(ctx, m.Key)
		}
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return 0, err
		}
		env.RecordOperation(int64(res.Index))
		model.apply(m)
		if err := env.RecordModel(map[string]any{"digest": model.digest(), "keys": len(model)}); err != nil {
			return 0, err
		}
		st, err := status()
		if err != nil {
			return 0, err
		}
		seq := st.ActiveMemtable.MaxSequence
		if seq == nil || *seq <= lastSeq || st.NextSequence == nil || *st.NextSequence <= *seq {
			return 0, fmt.Errorf("%s %s: activeMemtable.maxSequence %s posle %d, nextSequence %s", m.Kind, m.Key, showSeq(seq), lastSeq, showSeq(st.NextSequence))
		}
		lastSeq = *seq
		return lastSeq, nil
	}
	gen := harness.NewGen(env.Seed)
	var prev []byte
	for i := int64(1); i <= puts; i++ {
		value := gen.Value(int(env.Params.Int("value-bytes")))
		for bytes.Equal(value, prev) {
			value = gen.Value(len(value))
		}
		prev = value
		if _, err := mutate(mutation{Kind: "PUT", Key: key, Value: value}); err != nil {
			return fmt.Errorf("PUT %d: %w", i, err)
		}
		get := client.Get(ctx, key)
		if err := get.Expect(http.StatusOK, ""); err != nil {
			return err
		}
		if !get.Found || !bytes.Equal(get.Value, model[key]) {
			return fmt.Errorf("GET %s posle PUT %d: bajtovi se razlikuju od modela", key, i)
		}
	}
	putSeq := lastSeq
	env.RecordID("putSequence", strconv.FormatInt(putSeq, 10))
	env.OraclePassed("API-002 potvrđen PUT")
	delSeq := map[string]int64{}
	for _, k := range []string{key, ghost} {
		for i := int64(1); i <= repeats; i++ {
			seq, err := mutate(mutation{Kind: "DELETE", Key: k})
			if err != nil {
				return fmt.Errorf("DELETE %s %d: %w", k, i, err)
			}
			if seq <= putSeq {
				return fmt.Errorf("DELETE %s ima sequence %d, nije veći od PUT-a %d", k, seq, putSeq)
			}
			delSeq[k] = seq
			if err := client.Get(ctx, k).Expect(http.StatusNotFound, "NOT_FOUND"); err != nil {
				return fmt.Errorf("GET %s posle DELETE %d: %w", k, i, err)
			}
		}
		env.RecordID("deleteSequence."+k, strconv.FormatInt(delSeq[k], 10))
	}
	maxDel := max(delSeq[key], delSeq[ghost])
	st, err := status()
	if err != nil {
		return err
	}
	if err := save("status-after-mutations", st); err != nil {
		return err
	}
	mutations := puts + 2*repeats
	if c := st.Stats; c.ResetEpoch != epoch || c.WalAppendsCompleted != mutations || c.WalForcesSucceeded != mutations {
		return fmt.Errorf("od resetEpoch %d: walAppendsCompleted %d, walForcesSucceeded %d, očekivano po %d (DELETE je puna mutacija)", epoch, c.WalAppendsCompleted, c.WalForcesSucceeded, mutations)
	}
	env.OraclePassed("API-002 brisanja su mutacije")

	env.Phase("flush")
	_, raw, _ := client.Flush(ctx, 10000)
	out, err := decodeFlush(raw)
	if err != nil {
		return err
	}
	if err := save("flush", out); err != nil {
		return err
	}
	if out.Result != "PUBLISHED" || out.TargetSequence == nil || *out.TargetSequence != lastSeq || len(out.PublishedTableIDs) != 1 || out.FlushedThroughSequence < maxDel {
		return fmt.Errorf("flush %s, targetSequence %s, tabele %v, flushedThroughSequence %d; očekivano PUBLISHED, %d, jedna tabela, ≥ %d",
			out.Result, showSeq(out.TargetSequence), out.PublishedTableIDs, out.FlushedThroughSequence, lastSeq, maxDel)
	}
	tableID := out.PublishedTableIDs[0]
	env.RecordID("tableId", strconv.FormatInt(tableID, 10))
	env.RecordID("manifestGeneration", strconv.FormatInt(out.ManifestGeneration, 10))
	published := func(st *harness.StorageStatus) bool {
		return st.Manifest != nil && st.Manifest.FlushedThroughSequence >= maxDel &&
			slices.ContainsFunc(st.SSTables, func(t harness.SSTableStatus) bool { return t.TableID == tableID })
	}
	idleCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if _, err := harness.WaitStatus(idleCtx, client, node, "flush-published", func(st *harness.StorageStatus) (bool, string) {
		return st.Lifecycle == "READY" && st.Maintenance != nil && st.Maintenance.Operation == "NONE" &&
			st.ImmutableMemtable == nil && published(st), "čeka se objavljena tabela i mirovanje"
	}); err != nil {
		return err
	}
	if st, err = status(); err != nil {
		return err
	}
	if st.Stats.ResetEpoch != epoch || st.Stats.FlushPublications != 1 {
		return fmt.Errorf("od resetEpoch %d: flushPublications %d, očekivano 1", epoch, st.Stats.FlushPublications)
	}
	if err := bothAbsent("posle flush-a"); err != nil {
		return err
	}

	// inspect checks the tombstones in the published table while no
	// process holds the volume (harness.Case.Inspect requires it).
	inspect := func() error {
		env.Phase("inspect")
		res, err := env.Case.Inspect(ctx, s, "sstable", strconv.FormatInt(tableID, 10))
		if err != nil {
			return err
		}
		if res.ExitCode != 0 {
			return Fail("inspect", "inspect sstable %d: exit %d: %s", tableID, res.ExitCode, res.Stderr)
		}
		var in sstInspection
		if err := json.Unmarshal([]byte(res.Stdout), &in); err != nil {
			return Fail("inspect", "inspect sstable JSON: %v", err)
		}
		if in.Status != "VALID" || in.TableID != tableID {
			return Fail("inspect", "tabela %d: status %s, tableId %d", tableID, in.Status, in.TableID)
		}
		for _, k := range []string{key, ghost} {
			tombstone := false
			for _, r := range in.Records {
				if r.Key != k {
					continue
				}
				switch {
				case r.Kind == "DELETE" && r.Tombstone && r.ValueLength == 0 && r.Value == nil && r.Sequence == delSeq[k]:
					tombstone = true
				case r.Kind == "PUT" && r.ValueLength == 0:
					return Fail("inspect", "%s je u tabeli prazan PUT, a ne tombstone", k)
				case r.Kind == "PUT" && (k == ghost || r.Sequence >= delSeq[k]):
					return Fail("inspect", "%s ima PUT sa sequence %d uz brisanje %d", k, r.Sequence, delSeq[k])
				case r.Kind != "PUT":
					return Fail("inspect", "%s ima zapis %s/%v sequence %d, očekivan tombstone sa %d", k, r.Kind, r.Tombstone, r.Sequence, delSeq[k])
				}
			}
			if !tombstone {
				return Fail("inspect", "tabela %d nema tombstone za %s sa sequence %d", tableID, k, delSeq[k])
			}
		}
		env.OraclePassed("API-002 tombstone u SSTable")
		return nil
	}

	env.Phase("crash")
	if err := kill(); err != nil {
		return err
	}
	inspectBefore := env.Params.String("inspect-when") == "before-restart"
	if inspectBefore {
		if err := inspect(); err != nil {
			return err
		}
	}
	env.Phase("restart")
	if err := start(); err != nil {
		return err
	}
	if err := bothAbsent("posle restarta"); err != nil {
		return err
	}
	if st, err = status(); err != nil {
		return err
	}
	if err := save("status-after-restart", st); err != nil {
		return err
	}
	if !published(st) {
		return fmt.Errorf("posle restarta tabela %d nije objavljena ili flushedThroughSequence %d < %d", tableID, st.Manifest.FlushedThroughSequence, maxDel)
	}
	if !inspectBefore {
		env.Phase("crash")
		if err := kill(); err != nil {
			return err
		}
		return inspect()
	}
	return nil
}
