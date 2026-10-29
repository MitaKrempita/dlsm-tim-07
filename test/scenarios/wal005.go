// Owner: Paja.
//
// wal005.go is CP1-WAL-005 (spec §29.2): a CRASH right after the WAL Sync,
// before the MemTable, leaves a mutation the client never saw acknowledged
// that recovery must still replay, without appending a copy.

package scenarios

import (
	"context"
	"fmt"
	"strconv"

	"dlsm/test/harness"
)

var wal005Params = []ParamSpec{
	{Name: "op", Kind: StringParam, Default: "PUT", Choices: []string{"PUT", "DELETE"}, Help: "mutacija na kojoj se pada; DELETE briše prethodno potvrđen alpha (§29.2 varijacije)"},
	{Name: "key", Kind: StringParam, Default: "alpha", Help: "ključ (§30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 0, Max: 262144, Help: "veličina vrednosti A (§30)"},
	{Name: "prior-mutations", Kind: IntParam, Default: "0", Min: 0, Max: 1000, Help: "raniji potvrđeni zapisi (§29.2 varijacije)"},
	{Name: "second-crash", Kind: StringParam, Default: "no", Choices: []string{"no", "yes"}, Help: "drugi pad na recovery.after-wal-replay.before-ready pre prvog uspešnog oporavka (§29.2 varijacije)"},
}

const (
	wal005RequestID = "CP1-WAL-005-put"
	wal005Hook      = "wal.after-sync.before-memtable"
)

// 1 Clean node; prior-mutations acknowledged PUTs (and PUT key=A first
// when op is DELETE); CRASH armed on wal.after-sync.before-memtable,
// filtered on request CP1-WAL-005-put; 2 op on key with that request ID,
// wait for the CRASH exit, optionally a second crash on
// recovery.after-wal-replay.before-ready, restart, GET and status, SIGKILL,
// restart, GET; 3 CRASH after Sync (and the optional recovery CRASH);
// 4 no response at all for the crashed request; 5 key = A after both
// restarts (absent for DELETE), every prior key as acknowledged; 6 after
// the first successful recovery: READY, walRecordsReplayed = every record
// above flushedThroughSequence including the crashed one,
// walTornTailsTruncated 0, walAppendAttempts 0, no lastFatalError,
// nextSequence = the crashed record's sequence + 1, a new ACTIVE segment
// above every earlier one; 7 I1 (the synced frame is the only durable
// copy and is replayed) and I6. Not proven: the record's bytes reached the
// device (SIGKILL keeps the page cache, CLAUDE.md §10-K13), a crash
// before Sync (WAL-006).
func runWAL005(ctx context.Context, env *Env) error {
	env.Phase("setup")
	key := env.Params.String("key")
	if !api001ValidKey(key) {
		return Fail("setup", "key %q nije važeći ključ", key)
	}
	op := env.Params.String("op")
	gen := harness.NewGen(env.Seed)
	w, err := newWALRun(ctx, env, "wal005")
	if err != nil {
		return err
	}
	if err := w.start(); err != nil {
		return err
	}
	model := kvState{}
	keys := []string{key}
	for i := range int(env.Params.Int("prior-mutations")) {
		k := "prior-" + strconv.Itoa(i)
		keys = append(keys, k)
		if err := w.mutate(model, mutation{Kind: "PUT", Key: k, Value: gen.Value(16)}); err != nil {
			return err
		}
	}
	target := mutation{Kind: "PUT", Key: key, Value: gen.Value(int(env.Params.Int("value-bytes")))}
	if target.Value == nil {
		target.Value = []byte{}
	}
	if op == "DELETE" {
		if err := w.mutate(model, target); err != nil {
			return err
		}
		target = mutation{Kind: "DELETE", Key: key}
	}
	before, err := w.status()
	if err != nil {
		return err
	}
	if err := w.save("status-before-crash", before); err != nil {
		return err
	}
	seq := *before.NextSequence // the crashed record takes it: one writer, nothing in between
	_, greatest := activeSegment(before)
	flushed := before.Manifest.FlushedThroughSequence
	env.RecordID("targetSequence", strconv.FormatInt(seq, 10))

	env.Phase("crash")
	const token = "wal005-crash"
	if _, err := w.client.ArmFailpoint(ctx, token, harness.FailpointRule{Name: wal005Hook, Action: harness.ActionCrash,
		Filters: &harness.FailpointFilters{RequestID: harness.String(wal005RequestID)}}); err != nil {
		return err
	}
	req := harness.PutRequest(key, target.Value).WithRequestID(wal005RequestID)
	if op == "DELETE" {
		req = harness.DeleteRequest(key).WithRequestID(wal005RequestID)
	}
	if err := w.crash(req, token); err != nil {
		return Fail("crash", "%v", err)
	}
	// The hook proves a successful Sync: the mutation is durable (§9.3).
	model.apply(target)
	env.OraclePassed("WAL-005 pad posle force-a bez odgovora")

	if env.Params.String("second-crash") == "yes" {
		env.Phase("recovery-crash")
		if err := w.crashRecovery("wal005-recovery", "recovery.after-wal-replay.before-ready"); err != nil {
			return Fail("recovery-crash", "%v", err)
		}
		env.OraclePassed("WAL-005 drugi pad tokom oporavka, bez spremnosti")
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
	active, _ := activeSegment(st)
	c := st.Stats
	switch {
	case st.Lifecycle != "READY" || st.LastFatalError != nil:
		return Fail("recovery", "lifecycle %s, lastFatalError %v", st.Lifecycle, st.LastFatalError)
	case c.WalRecordsReplayed != seq-flushed:
		return Fail("recovery", "walRecordsReplayed %d, očekivano %d (svi zapisi iznad %d, uključujući %d)", c.WalRecordsReplayed, seq-flushed, flushed, seq)
	case c.WalTornTailsTruncated != 0 || c.WalAppendAttempts != 0 || c.WalBytesWritten != 0:
		return Fail("recovery", "walTornTailsTruncated %d, walAppendAttempts %d, walBytesWritten %d; očekivano 0 (kompletan okvir, replay ne dopisuje)",
			c.WalTornTailsTruncated, c.WalAppendAttempts, c.WalBytesWritten)
	case st.NextSequence == nil || *st.NextSequence != seq+1:
		return Fail("recovery", "nextSequence %s, očekivano %d", showSeq(st.NextSequence), seq+1)
	case active <= greatest:
		return Fail("recovery", "aktivni segment %d nije nov (najveći pre pada %d)", active, greatest)
	}
	env.OraclePassed("WAL-005 replay sinhronizovanog zapisa, bez kopije, nextSequence iznad")
	if err := w.checkModel(model, keys, "posle prvog restarta"); err != nil {
		return Fail("recovery", "%v", err)
	}

	env.Phase("second-restart")
	if err := w.kill(); err != nil {
		return err
	}
	if err := w.start(); err != nil {
		return fmt.Errorf("drugi restart: %w", err)
	}
	if err := w.checkModel(model, keys, "posle drugog restarta"); err != nil {
		return Fail("second-restart", "%v", err)
	}
	env.OraclePassed("WAL-005 vrednost posle oba restarta")
	return nil
}
