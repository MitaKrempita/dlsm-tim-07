// Owner: Paja.
//
// wal004.go is CP1-WAL-004 (spec §29.2): an injected IO_ERROR before the
// first byte, after a strict prefix, or after the whole frame before Sync
// never gives the candidate success or visibility, moves the write path
// to FAILED and stops every later append; a restart recovers a valid state.

package scenarios

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
)

var wal004Params = []ParamSpec{
	{Name: "subcases", Kind: StringParam, Default: "a,b,c", Help: "podslučajevi: a wal.before-append, b wal.after-record-prefix, c wal.after-append.before-sync (§29.2)"},
	{Name: "prior-mutations", Kind: IntParam, Default: "0", Min: 0, Max: 1000, Help: "potvrđene mutacije posle aktiviranja, pre kandidata: redni poziv upisa koji otkazuje (afterHits, §29.2 varijacije)"},
	{Name: "prefix-bytes", Kind: IntParam, Default: "0", Min: 0, Max: 262301, Help: "prefiks za (b), 1..frameLength-1; 0 = polovina okvira (§29.2 varijacije)"},
	{Name: "value-bytes", Kind: IntParam, Default: "64", Min: 1, Max: 262144, Help: "veličina vrednosti kandidata (§30)"},
	{Name: "next-op", Kind: StringParam, Default: "PUT", Choices: []string{"PUT", "DELETE"}, Help: "sledeća, odbijena mutacija (§29.2 varijacije)"},
}

// wal004Hooks maps a subcase to its hook (spec §26.1 IO_ERROR mappings).
var wal004Hooks = map[string]string{
	"a": "wal.before-append",
	"b": "wal.after-record-prefix",
	"c": "wal.after-append.before-sync",
}

// Per subcase: 1 clean volume, PUT base=V acknowledged, counters reset,
// IO_ERROR armed on the subcase hook with afterHits = prior-mutations and
// one trigger; 2 prior-mutations acknowledged PUTs, PUT candidate=C,
// GET candidate, next-op on base, SIGKILL, restart; 3 IO_ERROR on
// wal.before-append (a), wal.after-record-prefix with a strict prefix
// (b), wal.after-append.before-sync (c); 4 candidate 500 STORAGE_IO,
// GET candidate never 200, next-op 503 NODE_NOT_READY; 5 after restart
// base=V and the priors; candidate absent in (a) and (b), exactly C or
// absent in (c); 6 before restart engineMode FAILED; counter deltas from
// the candidate: (a) walAppendAttempts +1, walBytesWritten +0,
// walAppendsCompleted +0; (b) walBytesWritten +prefixBytes,
// walAppendsCompleted +0, walForceAttempts +0, token shows prefixBytes and
// frameLength; (c) walBytesWritten +frame, walAppendsCompleted +1,
// walForceAttempts +1, walForcesSucceeded +0; WAL files on disk grow by the
// same bytes and not at all for next-op; after restart READY,
// walTornTailsTruncated 1 in (b), 0 in (a) and (c); 7 I2 and the fatal
// write-path rule (§9.3). Not proven: an I/O error the kernel reports on
// its own (only injected ones), a crash during the failure (WAL-005,
// WAL-006, MDL-002).
func runWAL004(ctx context.Context, env *Env) error {
	env.Phase("setup")
	var subcases []string
	for _, s := range strings.Split(env.Params.String("subcases"), ",") {
		s = strings.TrimSpace(s)
		if wal004Hooks[s] == "" {
			return Fail("setup", "nepoznat podslučaj %q (a, b, c)", s)
		}
		subcases = append(subcases, s)
	}
	for _, s := range subcases {
		if err := runWAL004Subcase(ctx, env, s); err != nil {
			return fmt.Errorf("podslučaj %s: %w", s, err)
		}
	}
	return nil
}

func runWAL004Subcase(ctx context.Context, env *Env, sc string) error {
	hook := wal004Hooks[sc]
	prior := int(env.Params.Int("prior-mutations"))
	nextOp := env.Params.String("next-op")
	phase := func(p string) { env.Phase(sc + "/" + p) }
	gen := harness.NewGen(env.Seed + uint64(sc[0]))

	phase("setup")
	w, err := newWALRun(ctx, env, "wal004-"+sc)
	if err != nil {
		return err
	}
	if err := w.start(); err != nil {
		return err
	}
	model := kvState{}
	keys := []string{"base", "candidate"}
	if err := w.mutate(model, mutation{Kind: "PUT", Key: "base", Value: gen.Value(32)}); err != nil {
		return err
	}
	candidate := mutation{Kind: "PUT", Key: "candidate", Value: gen.Value(int(env.Params.Int("value-bytes")))}
	frame := walFrameLength(candidate)
	prefix := env.Params.Int("prefix-bytes")
	if prefix == 0 {
		prefix = frame / 2
	}
	if sc == "b" && (prefix < 1 || prefix >= frame) {
		return Fail(sc+"/setup", "prefix-bytes %d nije u 1..%d", prefix, frame-1)
	}
	reset, _, err := w.client.ResetStats(ctx)
	if err != nil {
		return err
	}
	env.RecordID(sc+".resetEpoch", strconv.FormatInt(reset.ResetEpoch, 10))
	token := "wal004-" + sc
	rule := harness.FailpointRule{Name: hook, Action: harness.ActionIOError,
		AfterHits: harness.Int64(int64(prior)), MaxTriggers: harness.Int64(1)}
	if sc == "b" {
		rule.Parameters = &harness.FailpointParameters{PrefixBytes: harness.Int64(prefix)}
	}
	if _, err := w.client.ArmFailpoint(ctx, token, rule); err != nil {
		return err
	}
	for i := range prior {
		k := "prior-" + strconv.Itoa(i)
		keys = append(keys, k)
		if err := w.mutate(model, mutation{Kind: "PUT", Key: k, Value: gen.Value(16)}); err != nil {
			return fmt.Errorf("mutacija pre otkaza: %w", err)
		}
	}

	phase("inject")
	s0, err := w.status()
	if err != nil {
		return err
	}
	disk0, err := w.walBytes()
	if err != nil {
		return err
	}
	res := w.client.Put(ctx, candidate.Key, candidate.Value)
	if err := res.Expect(http.StatusInternalServerError, "STORAGE_IO"); err != nil {
		return Fail(sc+"/inject", "PUT candidate: %v", err)
	}
	env.RecordOperation(int64(res.Index))
	tokCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tok, err := harness.WaitToken(tokCtx, w.client, w.node, token)
	if err != nil || tok.TriggerCount != 1 {
		return Fail(sc+"/inject", "token %s: %+v, %v; očekivano jedno aktiviranje", token, tok, err)
	}
	if sc == "b" && (tok.PrefixBytes == nil || *tok.PrefixBytes != prefix || tok.FrameLength == nil || *tok.FrameLength != frame) {
		return Fail(sc+"/inject", "token ne pokazuje prefixBytes %d i frameLength %d: %+v", prefix, frame, tok)
	}
	s1, err := w.status()
	if err != nil {
		return err
	}
	if err := w.save("status-after-failure", s1); err != nil {
		return err
	}
	if s1.EngineMode != "FAILED" || s1.Lifecycle != "FAILED" {
		return Fail(sc+"/inject", "engineMode %s lifecycle %s, očekivano FAILED", s1.EngineMode, s1.Lifecycle)
	}
	c0, c1 := s0.Stats, s1.Stats
	d := func(a, b int64) int64 { return b - a }
	type want struct{ attempts, bytes, completed, forceAttempts, forces int64 }
	expect := map[string]want{
		"a": {1, 0, 0, 0, 0},
		"b": {1, prefix, 0, 0, 0},
		"c": {1, frame, 1, 1, 0},
	}[sc]
	got := want{d(c0.WalAppendAttempts, c1.WalAppendAttempts), d(c0.WalBytesWritten, c1.WalBytesWritten),
		d(c0.WalAppendsCompleted, c1.WalAppendsCompleted), d(c0.WalForceAttempts, c1.WalForceAttempts),
		d(c0.WalForcesSucceeded, c1.WalForcesSucceeded)}
	if got != expect {
		return Fail(sc+"/inject", "priraštaji brojača (pokušaji, bajtovi, završena dopisivanja, pokušaji force-a, uspešni force) %+v, očekivano %+v", got, expect)
	}
	disk1, err := w.walBytes()
	if err != nil {
		return err
	}
	if disk1-disk0 != expect.bytes {
		return Fail(sc+"/inject", "WAL na disku porastao %d B, očekivano %d", disk1-disk0, expect.bytes)
	}
	env.OraclePassed("WAL-004 " + sc + " neuspeh, FAILED, tačni bajtovi")

	phase("refused")
	if v, ok, err := w.get("candidate"); err == nil && ok || v != nil {
		return Fail(sc+"/refused", "candidate vidljiv pre restarta")
	}
	var next *harness.Result
	if nextOp == "PUT" {
		next = w.client.Put(ctx, "base", gen.Value(32))
	} else {
		next = w.client.Delete(ctx, "base")
	}
	if err := next.Expect(http.StatusServiceUnavailable, "NODE_NOT_READY"); err != nil {
		return Fail(sc+"/refused", "%s posle otkaza: %v", nextOp, err)
	}
	s2, err := w.status()
	if err != nil {
		return err
	}
	disk2, err := w.walBytes()
	if err != nil {
		return err
	}
	if s2.Stats.WalAppendAttempts != c1.WalAppendAttempts || s2.Stats.WalBytesWritten != c1.WalBytesWritten || disk2 != disk1 {
		return Fail(sc+"/refused", "%s posle otkaza je dirao WAL: pokušaji %d→%d, bajtovi %d→%d, disk %d→%d", nextOp,
			c1.WalAppendAttempts, s2.Stats.WalAppendAttempts, c1.WalBytesWritten, s2.Stats.WalBytesWritten, disk1, disk2)
	}
	env.OraclePassed("WAL-004 " + sc + " kasnija mutacija odbijena bez dopisivanja")

	phase("restart")
	if err := w.kill(); err != nil {
		return err
	}
	if err := w.start(); err != nil {
		return fmt.Errorf("restart posle otkaza: %w", err)
	}
	st, err := w.status()
	if err != nil {
		return err
	}
	if err := w.save("status-after-restart", st); err != nil {
		return err
	}
	torn := int64(0)
	if sc == "b" {
		torn = 1
	}
	if st.Lifecycle != "READY" || st.LastFatalError != nil || st.Stats.WalTornTailsTruncated != torn {
		return Fail(sc+"/restart", "lifecycle %s, lastFatalError %v, walTornTailsTruncated %d (očekivano READY, null, %d)",
			st.Lifecycle, st.LastFatalError, st.Stats.WalTornTailsTruncated, torn)
	}
	if sc == "c" {
		// A complete frame without a successful Sync: either complete model
		// is correct (§9.3); record which one recovery chose.
		_, present, err := w.get("candidate")
		if err != nil {
			return err
		}
		if present {
			model.apply(candidate)
		}
		env.RecordID("c.candidatePresent", strconv.FormatBool(present))
	}
	if err := w.checkModel(model, keys, "posle restarta"); err != nil {
		return Fail(sc+"/restart", "%v", err)
	}
	env.OraclePassed("WAL-004 " + sc + " oporavak daje dozvoljen model")
	return nil
}
