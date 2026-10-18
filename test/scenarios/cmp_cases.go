package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"dlsm/test/harness"
)

func (r *maintenanceCase) tables(tombstones bool, count int) error {
	groups := [][]mutation{
		{{Kind: "PUT", Key: "alpha", Value: r.value("A1")}, {Kind: "PUT", Key: "beta", Value: r.value("B1")}, {Kind: "PUT", Key: "delta", Value: r.value("D1")}},
		{{Kind: "PUT", Key: "alpha", Value: r.value("A2")}, {Kind: "PUT", Key: "gamma", Value: r.value("G2")}},
		{{Kind: "PUT", Key: "beta", Value: r.value("B3")}, {Kind: "PUT", Key: "delta", Value: r.value("D3")}, {Kind: "PUT", Key: "epsilon", Value: r.value("E3")}},
	}
	if tombstones {
		groups = [][]mutation{
			{{Kind: "PUT", Key: "alpha", Value: r.value("A1")}, {Kind: "PUT", Key: "beta", Value: r.value("B1")}},
			{{Kind: "DELETE", Key: "alpha"}, {Kind: "DELETE", Key: "ghost"}, {Kind: "PUT", Key: "beta", Value: r.value("B2")}},
		}
	}
	for i, group := range groups[:count] {
		for _, m := range group {
			if err := r.apply(m.Kind, m.Key, m.Value); err != nil {
				return err
			}
		}
		for extra := int64(0); extra < r.env.Params.Int("extra-keys"); extra++ {
			if err := r.apply("PUT", fmt.Sprintf("extra-%03d", extra), r.value(fmt.Sprintf("v%d", i))); err != nil {
				return err
			}
		}
		out, err := r.flush()
		if err != nil {
			return err
		}
		if out.Result != "PUBLISHED" || len(out.PublishedTableIDs) != 1 {
			return errors.New("priprema nije objavila jednu tabelu")
		}
		st, err := r.idle()
		if err != nil {
			return err
		}
		if len(st.SSTables) != i+1 || st.ActiveMemtable == nil || st.ActiveMemtable.EntryCount != 0 {
			return errors.New("compaction priprema nema očekivane tabele i prazne MemTable")
		}
	}
	return r.verify()
}

// 1 Three overlapping SSTables, empty MemTables; 2 compact, NO_OP, restart;
// 3 SIGKILL after completion; 4 PUBLISHED/NO_OP; 5 same exact model;
// 6 one max-sequence record/key, new index/Bloom, unchanged H; 7 I3/I4, not all seeds.
func runCMP001(ctx context.Context, env *Env) error { return runCompactSuccess(ctx, env, false) }

// 1 Two tables with alpha/ghost DELETE and beta=B2; 2 compact/restart;
// 3 SIGKILL after completion; 4 PUBLISHED, alpha/ghost NOT_FOUND;
// 5 only beta live; 6 three physical records, both tombstones in Bloom;
// 7 I8, logical absence alone does not prove tombstone retention.
func runCMP002(ctx context.Context, env *Env) error { return runCompactSuccess(ctx, env, true) }

func runCompactSuccess(ctx context.Context, env *Env, tombstones bool) error {
	r, err := newMaintenanceCase(ctx, env, "merge")
	if err != nil {
		return err
	}
	empty, err := r.compact()
	if err != nil {
		return err
	}
	if empty.Result != "NO_OP" || len(empty.InputTableIDs) != 0 || empty.ManifestGeneration != 0 {
		return errors.New("prazna baza nije compaction NO_OP")
	}
	initial, err := r.status()
	if err != nil {
		return err
	}
	if initial.Stats.CompactionAttempts != 0 || initial.Stats.CompactionPublications != 0 {
		return errors.New("prazan compaction NO_OP je povećao brojače")
	}
	count := 3
	if tombstones {
		count = 2
	}
	if err = r.tables(tombstones, count); err != nil {
		return err
	}
	before, err := r.status()
	if err != nil {
		return err
	}
	inputs := maintenanceIDs(before)
	epoch, err := r.reset()
	if err != nil {
		return err
	}
	out, err := r.compact()
	if err != nil {
		return err
	}
	if err = compactReplacement(before, out); err != nil {
		return err
	}
	st, err := r.idle()
	if err != nil {
		return err
	}
	if !slices.Equal(maintenanceIDs(st), []int64{*out.OutputTableID}) || st.Manifest.FlushedThroughSequence != before.Manifest.FlushedThroughSequence || st.Stats.ResetEpoch != epoch || st.Stats.CompactionAttempts != 1 || st.Stats.CompactionPublications != 1 {
		return errors.New("compaction nije jedna potpuna zamena uz nepromenjen H")
	}
	if tombstones && st.SSTables[0].EntryCount != int64(len(r.records)) {
		return errors.New("izlaz ne čuva svaki zapis uključujući oba tombstone-a")
	}
	if err = r.verify(); err != nil {
		return err
	}
	noop, err := r.compact()
	if err != nil {
		return err
	}
	after, err := r.status()
	if err != nil {
		return err
	}
	if noop.Result != "NO_OP" || noop.ManifestGeneration != out.ManifestGeneration || len(noop.InputTableIDs) > 0 && !slices.Equal(noop.InputTableIDs, []int64{*out.OutputTableID}) || after.Stats.CompactionAttempts != 1 || after.Stats.CompactionPublications != 1 {
		return errors.New("compaction NO_OP je promenio manifest/brojače ili izabrao pogrešan ulaz")
	}
	for _, id := range inputs {
		if err = r.filesGone(sstRel(id)); err != nil {
			return err
		}
	}
	if err = r.stop(); err != nil {
		return err
	}
	if err = r.inspectBase(); err != nil {
		return err
	}
	output, err := r.inspect("sstable", strconv.FormatInt(*out.OutputTableID, 10))
	if err != nil {
		return err
	}
	if err = checkMaintenanceSST([]byte(output.Stdout), *out.OutputTableID, r.records); err != nil {
		return err
	}
	if err = r.start(nil); err != nil {
		return err
	}
	return r.verify()
}

func compactReplacement(before *harness.StorageStatus, out *harness.CompactResult) error {
	ids := slices.Clone(out.InputTableIDs)
	slices.Sort(ids)
	if out.Result != "PUBLISHED" || out.OutputTableID == nil || !slices.Equal(ids, maintenanceIDs(before)) || *out.OutputTableID < before.Manifest.NextTableID || slices.Contains(ids, *out.OutputTableID) || out.ManifestGeneration != before.Manifest.ManifestGeneration+1 {
		return errors.New("compaction odgovor nije zamena tačno izabranog skupa novim ID-jem")
	}
	return nil
}

// 1 Two overlapping published tables; 2 compact/restart; 3 CRASH after output finalize;
// 4 no success; 5 old model; 6 old M/inputs, orphan removed, no publication;
// 7 I4/I6, counters of a new process do not prove old-process timing.
func runCMP003(ctx context.Context, env *Env) error { return runCompactCrash(ctx, env, false) }

// 1 Two tables including tombstones; 2 compact/two restarts;
// 3 CRASH after manifest publish; 4 no response; 5 same model;
// 6 output authoritative, old inputs cleaned, H unchanged; 7 I4/I8, not reader lifetime.
func runCMP004(ctx context.Context, env *Env) error { return runCompactCrash(ctx, env, true) }

func runCompactCrash(ctx context.Context, env *Env, published bool) error {
	r, err := newMaintenanceCase(ctx, env, "crash")
	if err != nil {
		return err
	}
	if err = r.tables(published, 2); err != nil {
		return err
	}
	old, err := r.disk()
	if err != nil {
		return err
	}
	hook := "compaction.after-output-finalize.before-manifest"
	if published {
		hook = "compaction.after-manifest-publish.before-input-delete"
	}
	if _, err = r.reset(); err != nil {
		return err
	}
	if err = r.arm("crash", hook, harness.ActionCrash); err != nil {
		return err
	}
	if err = r.crash("COMPACTION", "crash"); err != nil {
		return err
	}
	stopped, err := r.disk()
	if err != nil {
		return err
	}
	if err = retainedInputs(old, stopped); err != nil {
		return err
	}
	if stopped.Manifest.FlushedThrough != old.Manifest.FlushedThrough {
		return errors.New("compaction pomerio H")
	}
	var outputID int64
	if published {
		if stopped.Manifest.Generation != old.Manifest.Generation+1 || len(stopped.Manifest.Tables) != 1 {
			return errors.New("nov manifest nije potpuno zamenio ulaze")
		}
		outputID = stopped.Manifest.Tables[0].TableID
		if slices.Contains(manifestIDs(old.Manifest), outputID) || !slices.Equal(stopped.unreferencedTables(), manifestIDs(old.Manifest)) {
			return errors.New("objavljeni ulazi nisu tačno stari orphan skup")
		}
	} else {
		if err = sameManifest(old, stopped); err != nil {
			return err
		}
		ids := stopped.unreferencedTables()
		if len(ids) != 1 {
			return fmt.Errorf("konačni orphan izlaz: %v", ids)
		}
		outputID = ids[0]
	}
	if err = r.inspectBase(); err != nil {
		return err
	}
	output, err := r.inspect("sstable", strconv.FormatInt(outputID, 10))
	if err != nil {
		return err
	}
	if err = checkMaintenanceSST([]byte(output.Stdout), outputID, r.records); err != nil {
		return err
	}
	if err = r.recoverStopped(stopped); err != nil {
		return err
	}
	st, err := r.status()
	if err != nil {
		return err
	}
	if st.Stats.CompactionPublications != 0 {
		return errors.New("oporavak tvrdi novu compaction objavu za prekinuti posao")
	}
	if published {
		return r.restartVerify()
	}
	return nil
}

// 1 Two SSTables plus newcomer in active; 2 compact then asynchronous flush;
// 3 PAUSE after selection, release only after flush is sent; 4 both PUBLISHED;
// 5 union survives restart; 6 exact once replacement plus flush table;
// 7 I4, exercises the team's serialized policy without sleep-based scheduling.
func runCMP005(ctx context.Context, env *Env) error {
	r, err := newMaintenanceCase(ctx, env, "race")
	if err != nil {
		return err
	}
	if err = r.tables(false, 2); err != nil {
		return err
	}
	before, err := r.status()
	if err != nil {
		return err
	}
	if err = r.apply("PUT", "newcomer", r.value("newcomer")); err != nil {
		return err
	}
	if err = r.arm("selected", "compaction.after-selection.before-output", harness.ActionPause); err != nil {
		return err
	}
	compactPending := r.send("COMPACTION")
	if err = r.paused("selected"); err != nil {
		return err
	}
	selected, err := r.status()
	if err != nil {
		return err
	}
	if selected.Maintenance.Operation != "COMPACTION" || !slices.Equal(selected.Maintenance.InputTableIDs, maintenanceIDs(before)) {
		return errors.New("izabrani compaction ulazi nisu objavljeni u statusu pre hook-a")
	}
	flushPending := r.send("FLUSH")
	if err = flushPending.WaitSent(ctx); err != nil {
		return err
	}
	r.sub.Note("flush request sent while compaction selection is paused")
	if err = r.release("selected"); err != nil {
		return err
	}
	compacted, err := decodeCompact(compactPending.Wait())
	if err != nil {
		return err
	}
	if err = compactReplacement(before, compacted); err != nil {
		return err
	}
	flushed, err := decodeFlush(flushPending.Wait())
	if err != nil {
		return err
	}
	if err = r.save("race-responses", map[string]any{"compact": compacted, "flush": flushed}); err != nil {
		return err
	}
	if flushed.Result != "PUBLISHED" || len(flushed.PublishedTableIDs) != 1 || *flushed.TargetSequence != r.sequence || flushed.ManifestGeneration != compacted.ManifestGeneration+1 {
		return errors.New("serijalizovan flush nije objavio newcomer posle compaction-a")
	}
	st, err := r.idle()
	if err != nil {
		return err
	}
	want := append([]int64{*compacted.OutputTableID}, flushed.PublishedTableIDs...)
	slices.Sort(want)
	if want[0] == want[1] || !slices.Equal(maintenanceIDs(st), want) || st.Manifest.FlushedThroughSequence < r.sequence {
		return errors.New("konačan manifest je izgubio/duplirao jedan izlaz")
	}
	if err = r.verify(); err != nil {
		return err
	}
	return r.restartVerify()
}
