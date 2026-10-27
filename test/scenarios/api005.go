// Owner: Boki.
//
// api005.go is CP1-API-005 (spec §29.1): a SCAN paused right after it took
// its view, while a PUT and a DELETE (and optionally a manual flush) are
// invoked; the paused SCAN must return exactly the captured state.

package scenarios

import (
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

var api005Params = []ParamSpec{
	{Name: "kept-key", Kind: StringParam, Default: "alpha", Help: "ključ koji ostaje (§30)"},
	{Name: "deleted-key", Kind: StringParam, Default: "gamma", Help: "ključ obrisan dok je skeniranje pauzirano (§29.1)"},
	{Name: "inserted-key", Kind: StringParam, Default: "beta", Help: "ključ ubačen dok je skeniranje pauzirano (§29.1)"},
	{Name: "scan-start", Kind: StringParam, Default: "alpha", Help: "početak opsega skeniranja (§30)"},
	{Name: "scan-end", Kind: StringParam, Default: "omega", Help: "isključivi kraj opsega skeniranja (§30)"},
	{Name: "scan-limit", Kind: IntParam, Default: "100", Min: 1, Max: 1000, Help: "limit skeniranja (§30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 1, Max: 262144, Help: "veličina binarnih vrednosti (§30)"},
	{Name: "maintenance", Kind: StringParam, Default: "none", Choices: []string{"none", "flush"}, Help: "flush: postavka je u tabeli, a ručni flush nepovezane MemTable stiže dok je skeniranje pauzirano (§29.1)"},
	{Name: "unrelated-key", Kind: StringParam, Default: "zulu", Help: "ključ nepovezane tabele u varijanti flush (§29.1)"},
}

// api005PauseHook is reached once the SCAN holds its view (spec §12.1,
// §26.2).
const api005PauseHook = "scan.after-snapshot.before-merge"

// 1 Clean volume: kept=A, deleted=G (with maintenance=flush both flushed
// into a table, then unrelated=U in the active MemTable), counters reset;
// 2 SCAN [start,end) paused after its snapshot, then PUT inserted=B,
// DELETE deleted (and a manual flush) from other clients, release, the
// same SCAN again, SIGKILL, restart, the same SCAN; 3 PAUSE/release on
// scan.after-snapshot.before-merge, then SIGKILL; 4 both mutations 200
// (and the flush PUBLISHED); 5 the paused SCAN sees the captured model
// (alpha, gamma), the later and the post-restart SCAN the model after both
// mutations (alpha, beta); 6 two successful WAL forces in the measured
// epoch, mutations replayed or flushed after restart; 7 one SCAN reads
// one protected view (§12.1, §13.1): no mixture, no duplicate, no
// deadlock. Not proven: a snapshot spanning several requests.
func runAPI005(ctx context.Context, env *Env) error {
	env.Phase("setup")
	kept, deleted, inserted := env.Params.String("kept-key"), env.Params.String("deleted-key"), env.Params.String("inserted-key")
	unrelated := env.Params.String("unrelated-key")
	scanStart, scanEnd := env.Params.String("scan-start"), env.Params.String("scan-end")
	limit := int(env.Params.Int("scan-limit"))
	withFlush := env.Params.String("maintenance") == "flush"
	keys := []string{kept, deleted, inserted, unrelated, scanStart, scanEnd}
	for _, k := range keys {
		if !api001ValidKey(k) {
			return Fail("setup", "%q nije važeći ključ", k)
		}
	}
	if len(map[string]bool{kept: true, deleted: true, inserted: true, unrelated: true}) != 4 || scanStart >= scanEnd {
		return Fail("setup", "ključevi moraju biti različiti, a scan-start %q manji od scan-end %q", scanStart, scanEnd)
	}
	s, err := env.Case.Subcase("api005")
	if err != nil {
		return err
	}
	node, err := env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return err
	}
	admin := env.Case.NewClient(s, node)
	start := func() error {
		readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second) // standalone ready budget, PI §26.1
		defer cancel()
		if err := harness.Restart(readyCtx, node, harness.StartOptions{TestMode: true}); err != nil {
			return err
		}
		return harness.WaitReady(readyCtx, admin, node)
	}
	// expected is the exact SCAN of model: keys in [start,end), sorted,
	// at most limit of them.
	expected := func(model kvState) []string {
		var out []string
		for _, k := range slices.Sorted(maps.Keys(model)) {
			if k >= scanStart && k < scanEnd && len(out) < limit {
				out = append(out, k)
			}
		}
		return out
	}
	scan := func(res *harness.Result, model kvState, what string) error {
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("SCAN %s: %w", what, err)
		}
		if err := checkScanItems(res, expected(model), model); err != nil {
			return fmt.Errorf("SCAN [%s,%s) %s: %w", scanStart, scanEnd, what, err)
		}
		env.OraclePassed("API-005 SCAN " + what)
		return nil
	}
	if err := start(); err != nil {
		return err
	}
	gen := harness.NewGen(env.Seed)
	value := func() []byte { return gen.Value(int(env.Params.Int("value-bytes"))) }
	model := kvState{}
	put := func(k string, v []byte) error {
		if err := admin.Put(ctx, k, v).Expect(http.StatusOK, ""); err != nil {
			return err
		}
		model.apply(mutation{Kind: "PUT", Key: k, Value: v})
		return nil
	}
	if err := put(kept, value()); err != nil {
		return err
	}
	if err := put(deleted, value()); err != nil {
		return err
	}
	if withFlush {
		out, _, err := admin.Flush(ctx, 10000)
		if err != nil {
			return err
		}
		if out.Result != "PUBLISHED" {
			return Fail("setup", "flush postavke: %s, očekivano PUBLISHED", out.Result)
		}
		if err := put(unrelated, value()); err != nil {
			return err
		}
	}
	captured := model.clone()
	bValue := value()
	model.apply(mutation{Kind: "PUT", Key: inserted, Value: bValue})
	model.apply(mutation{Kind: "DELETE", Key: deleted})
	if err := env.RecordModel(map[string]any{"captured": captured.digest(), "after": model.digest()}); err != nil {
		return err
	}

	env.Phase("reset")
	reset, _, err := admin.ResetStats(ctx)
	if err != nil {
		return err
	}
	epoch := reset.ResetEpoch
	env.RecordID("resetEpoch", strconv.FormatInt(epoch, 10))

	// send invokes req from a client of its own. The client deadline is
	// longer than the pause (15 s), so a deadlock ends as a TIMEOUT
	// outcome within the scenario budget, never as a hang.
	send := func(req harness.Request) (*harness.Pending, error) {
		req.ClientTimeout = 20 * time.Second
		p := env.Case.NewClient(s, node).Send(ctx, req)
		return p, p.WaitSent(ctx)
	}

	env.Phase("pause")
	const token = "api005-pause"
	if _, err := admin.ArmFailpoint(ctx, token, harness.FailpointRule{Name: api005PauseHook, Action: "PAUSE",
		Filters: &harness.FailpointFilters{RequestID: harness.String("CP1-API-005-scan")}, PauseTimeoutMs: harness.Int64(15000)}); err != nil {
		return err
	}
	paused, err := send(harness.ScanRequest(scanStart, scanEnd, limit).WithRequestID("CP1-API-005-scan").WithTimeoutMs(10000))
	if err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	go func() { // a response before the pause ends the wait at once
		select {
		case <-paused.Done():
			cancel()
		case <-waitCtx.Done():
		}
	}()
	tok, err := harness.WaitToken(waitCtx, admin, node, token)
	if err != nil || tok.State != harness.TokenTriggered {
		select {
		case <-paused.Done():
			res := paused.Wait()
			return Fail("pause", "SCAN završen pre pauze: %s HTTP %d %s", res.Outcome, res.HTTPStatus, res.Envelope.Code)
		default:
		}
		return Fail("pause", "token %s stanje %q, očekivano TRIGGERED: %v", token, tok.State, err)
	}
	env.OraclePassed("API-005 SCAN pauziran posle preuzimanja pogleda")

	env.Phase("concurrent")
	// Their responses are awaited only after the release: in this design
	// they wait behind the SCAN's read lock (CLAUDE.md §10-K16).
	putB, err := send(harness.PutRequest(inserted, bValue).WithTimeoutMs(10000))
	if err != nil {
		return err
	}
	delG, err := send(harness.DeleteRequest(deleted).WithTimeoutMs(10000))
	if err != nil {
		return err
	}
	var flush *harness.Pending
	if withFlush {
		if flush, err = send(harness.Request{Port: harness.AdminPort, Method: http.MethodPost,
			Path: "/admin/v1/storage/flush", Op: "FLUSH", TimeoutMs: 10000}); err != nil {
			return err
		}
	}

	env.Phase("release")
	if _, err := admin.ReleaseFailpoint(ctx, token); err != nil {
		return err
	}

	env.Phase("responses")
	if err := scan(paused.Wait(), captured, "pauzirano"); err != nil {
		return err
	}
	if err := putB.Wait().Expect(http.StatusOK, ""); err != nil {
		return fmt.Errorf("PUT %s: %w", inserted, err)
	}
	if err := delG.Wait().Expect(http.StatusOK, ""); err != nil {
		return fmt.Errorf("DELETE %s: %w", deleted, err)
	}
	if flush != nil {
		out, err := decodeFlush(flush.Wait())
		if err != nil {
			return fmt.Errorf("flush tokom pauze: %w", err)
		}
		if out.Result != "PUBLISHED" {
			return fmt.Errorf("flush tokom pauze: %s, očekivano PUBLISHED", out.Result)
		}
		env.RecordID("manifestGeneration", strconv.FormatInt(out.ManifestGeneration, 10))
	}
	st, _, err := admin.StorageStatus(ctx)
	if err != nil {
		return err
	}
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	if _, err := env.Case.SaveArtifact(s.Name+"/status-before-crash.json", b); err != nil {
		return err
	}
	if st.Stats == nil {
		return errors.New("nepotpun storage status")
	}
	if c := st.Stats; c.ResetEpoch != epoch || c.WalAppendsCompleted != 2 || c.WalForcesSucceeded != 2 {
		return fmt.Errorf("od resetEpoch %d: walAppendsCompleted %d, walForcesSucceeded %d, očekivano po 2 (PUT i DELETE)", epoch, c.WalAppendsCompleted, c.WalForcesSucceeded)
	}

	env.Phase("rescan")
	if err := scan(admin.Scan(ctx, scanStart, scanEnd, limit), model, "posle mutacija"); err != nil {
		return err
	}

	env.Phase("crash")
	if err := node.Kill(); err != nil { // SIGKILL (CLAUDE.md §10-K2)
		return err
	}
	exitCtx, cancelExit := context.WithTimeout(ctx, 10*time.Second)
	defer cancelExit()
	if _, err := harness.WaitExit(exitCtx, node); err != nil {
		return err
	}

	env.Phase("restart")
	if err := start(); err != nil {
		return err
	}
	return scan(admin.Scan(ctx, scanStart, scanEnd, limit), model, "posle restarta")
}
