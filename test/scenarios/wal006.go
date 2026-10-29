// Owner: Paja.
//
// wal006.go is CP1-WAL-006 (spec §29.2): a CRASH after the whole frame was
// written but before Sync leaves the candidate either exactly present or
// absent, never partial; older acknowledged data and later mutations
// always survive and sequences never collide.

package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"dlsm/test/harness"
)

var wal006Params = []ParamSpec{
	{Name: "value-bytes", Kind: IntParam, Default: "64", Min: 0, Max: 262144, Help: "veličina vrednosti kandidata (§29.2 varijacije)"},
	{Name: "prior-mutations", Kind: IntParam, Default: "0", Min: 0, Max: 1000, Help: "potvrđene mutacije posle base, pre kandidata (§30)"},
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "1048576", Min: 64, Max: 1 << 30, Help: "MEMTABLE_MAX_BYTES; manji prag daje više prethodnih segmenata (§29.2 varijacije)"},
	{Name: "restarts", Kind: IntParam, Default: "1", Min: 1, Max: 10, Help: "SIGKILL restarti posle PUT after (§29.2 varijacije)"},
	{Name: "lose-unsynced", Kind: StringParam, Default: "no", Choices: []string{"no", "yes"},
		Help: "posle pada skrati aktivni segment na dužinu pre kandidata, kao okruženje koje ne zadrži bajtove bez force-a (§29.2 varijacije)"},
}

const (
	wal006RequestID = "CP1-WAL-006-put"
	wal006Hook      = "wal.after-append.before-sync"
)

// 1 Clean node with MEMTABLE_MAX_BYTES from the parameter; PUT base=V and
// prior-mutations PUTs acknowledged; CRASH armed on
// wal.after-append.before-sync, filtered on request CP1-WAL-006-put;
// 2 PUT candidate=C with that ID, wait for the CRASH exit, restart, read,
// PUT after=R, `restarts` × (SIGKILL, restart, read); 3 CRASH after the
// complete append, before Sync; 4 no response for the candidate; after 200;
// 5 base=V and the priors always; candidate exactly C or absent after the
// first restart, and the same choice after every later restart; after=R;
// 6 after the first restart READY, walTornTailsTruncated 0, no
// lastFatalError, nextSequence = candidate's sequence + 1 when it was kept,
// = its sequence when not; PUT after gets exactly that nextSequence;
// 7 I1 for base and after, I6, no sequence reused. SIGKILL keeps the page
// cache, so the candidate is normally kept (CLAUDE.md §10-K13);
// lose-unsynced=yes cuts the stopped segment back to its length before the
// candidate, the environment that lost the unsynced bytes, and the absent
// outcome is then required. Not proven: a real device losing them.
func runWAL006(ctx context.Context, env *Env) error {
	env.Phase("setup")
	gen := harness.NewGen(env.Seed)
	w, err := newWALRun(ctx, env, "wal006")
	if err != nil {
		return err
	}
	w.opts.MemtableMaxBytes = env.Params.Int("memtable-max-bytes")
	if err := w.start(); err != nil {
		return err
	}
	model := kvState{}
	keys := []string{"base", "candidate", "after"}
	if err := w.mutate(model, mutation{Kind: "PUT", Key: "base", Value: gen.Value(32)}); err != nil {
		return err
	}
	for i := range int(env.Params.Int("prior-mutations")) {
		k := "prior-" + strconv.Itoa(i)
		keys = append(keys, k)
		if err := w.mutate(model, mutation{Kind: "PUT", Key: k, Value: gen.Value(32)}); err != nil {
			return err
		}
	}
	candidate := mutation{Kind: "PUT", Key: "candidate", Value: gen.Value(int(env.Params.Int("value-bytes")))}
	if candidate.Value == nil {
		candidate.Value = []byte{}
	}
	before, err := w.status()
	if err != nil {
		return err
	}
	if err := w.save("status-before-crash", before); err != nil {
		return err
	}
	seq := *before.NextSequence
	env.RecordID("candidateSequence", strconv.FormatInt(seq, 10))
	active, _ := activeSegment(before)
	var activeSize int64
	for _, s := range before.WALSegments {
		if s.SegmentID == active {
			activeSize = s.SizeBytes
		}
	}
	lose := env.Params.String("lose-unsynced") == "yes"

	env.Phase("crash")
	const token = "wal006-crash"
	if _, err := w.client.ArmFailpoint(ctx, token, harness.FailpointRule{Name: wal006Hook, Action: harness.ActionCrash,
		Filters: &harness.FailpointFilters{RequestID: harness.String(wal006RequestID)}}); err != nil {
		return err
	}
	if err := w.crash(harness.PutRequest(candidate.Key, candidate.Value).WithRequestID(wal006RequestID), token); err != nil {
		return Fail("crash", "%v", err)
	}
	env.OraclePassed("WAL-006 pad posle dopisivanja, pre force-a, bez odgovora")
	if lose {
		// No process holds the volume after the CRASH exit (CLAUDE.md
		// §10-K8): the cut is recorded with file, old and new length.
		path := filepath.Join(w.sub.DataDir, "lsm", "wal", fmt.Sprintf("wal-%020d.log", active))
		fi, err := os.Stat(path)
		if err != nil {
			return err
		}
		if want := activeSize + walFrameLength(candidate); fi.Size() != want {
			return Fail("crash", "%s ima %d B, očekivano %d (pre kandidata %d + okvir)", filepath.Base(path), fi.Size(), want, activeSize)
		}
		if err := os.Truncate(path, activeSize); err != nil {
			return err
		}
		env.RecordID("lostUnsynced", fmt.Sprintf("%s %d->%d", filepath.Base(path), fi.Size(), activeSize))
	}

	env.Phase("recovery")
	if err := w.start(); err != nil {
		return fmt.Errorf("restart: %w", err)
	}
	st, err := w.status()
	if err != nil {
		return err
	}
	if err := w.save("status-after-restart", st); err != nil {
		return err
	}
	v, present, err := w.get("candidate")
	if err != nil {
		return err
	}
	if present && !bytes.Equal(v, candidate.Value) {
		return Fail("recovery", "candidate ima %d B koji nisu C (delimična ili tuđa vrednost)", len(v))
	}
	env.RecordID("candidatePresent", strconv.FormatBool(present))
	if lose && present {
		return Fail("recovery", "candidate prisutan iako su njegovi bajtovi uklonjeni")
	}
	next := seq
	if present {
		model.apply(candidate)
		next = seq + 1
	}
	if st.Lifecycle != "READY" || st.LastFatalError != nil || st.Stats.WalTornTailsTruncated != 0 {
		return Fail("recovery", "lifecycle %s, lastFatalError %v, walTornTailsTruncated %d; očekivano READY bez otkaza i odsecanja",
			st.Lifecycle, st.LastFatalError, st.Stats.WalTornTailsTruncated)
	}
	if st.NextSequence == nil || *st.NextSequence != next {
		return Fail("recovery", "nextSequence %s, očekivano %d (kandidat zadržan: %v)", showSeq(st.NextSequence), next, present)
	}
	if err := w.checkModel(model, keys, "posle prvog restarta"); err != nil {
		return Fail("recovery", "%v", err)
	}
	env.OraclePassed("WAL-006 kandidat ceo ili odsutan, base preživeo, nextSequence iznad zadržanih")

	env.Phase("after")
	if err := w.mutate(model, mutation{Kind: "PUT", Key: "after", Value: gen.Value(32)}); err != nil {
		return err
	}
	st, err = w.status()
	if err != nil {
		return err
	}
	if s := st.ActiveMemtable.MaxSequence; s == nil || *s != next {
		return Fail("after", "PUT after ima sequence %s, očekivano %d", showSeq(s), next)
	}
	for i := range int(env.Params.Int("restarts")) {
		env.Phase("restart-" + strconv.Itoa(i+1))
		if err := w.kill(); err != nil {
			return err
		}
		if err := w.start(); err != nil {
			return fmt.Errorf("restart %d: %w", i+1, err)
		}
		if err := w.checkModel(model, keys, fmt.Sprintf("posle restarta %d", i+1)); err != nil {
			return Fail("restart", "%v", err)
		}
	}
	env.OraclePassed("WAL-006 base, after i izbor kandidata posle restarta")
	return nil
}
