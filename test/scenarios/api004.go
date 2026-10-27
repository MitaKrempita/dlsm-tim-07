// Owner: Boki.
//
// api004.go is CP1-API-004 (spec §29.1): concurrent PUTs of one key, one
// of them paused after its WAL Sync and before its MemTable apply, so the
// later writer is invoked only after the earlier one is linearized.

package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"dlsm/test/harness"
)

var api004Params = []ParamSpec{
	{Name: "key", Kind: StringParam, Default: "alpha", Help: "ključ (§30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 1, Max: 262142, Help: "veličina vrednosti A; B i C imaju bajt odnosno dva više, pa ih inspect wal razlikuje po dužini (§30)"},
	{Name: "paused-request", Kind: StringParam, Default: "first", Choices: []string{"first", "second"}, Help: "first: pauzira se A, B posle TRIGGERED; second: A završi, pauzira se B (§29.1)"},
	{Name: "third-writer", Kind: StringParam, Default: "no", Choices: []string{"no", "yes"}, Help: "treći pisac C: posle release-a (first) ili posle TRIGGERED (second) (§29.1)"},
}

// api004PauseHook is the boundary after which a mutation is linearized
// (its WAL frame is synced) but not yet visible (spec §9, §26.2).
const api004PauseHook = "wal.after-sync.before-memtable"

// api004Writer is one concurrent PUT.
type api004Writer struct {
	label   string // A, B, C
	id      string // fixed X-Request-Id, e.g. CP1-API-004-A
	value   []byte // a distinct length per writer
	pending *harness.Pending
	// after are the writers proven linearized (200 received or paused
	// after Sync) before this one was invoked; each must have a smaller
	// sequence (spec §29.1, "Postupak/otkaz").
	after []int
	seq   int64
}

// 1 Clean volume, counters reset, PAUSE on wal.after-sync.before-memtable
// filtered to the paused writer's request ID; 2 first: PUT A paused, PUT B
// from a second client after TRIGGERED, release, optional PUT C after the
// release; second: PUT A to 200, PUT B paused, optional PUT C after
// TRIGGERED, release; then GET, status, SIGKILL, inspect wal, restart,
// GET; 3 PAUSE/release, then SIGKILL; 4 every PUT 200; 5 the key holds
// the value of the writer with the highest sequence (B by default);
// 6 one complete WAL frame per writer, sequences strictly increasing, A
// before B, two (three) successful forces; 7 I1–I3: a synced mutation is
// linearized and a late MemTable apply cannot make an older sequence win.
// Not proven: every possible interleaving, B finishing while A is paused.
func runAPI004(ctx context.Context, env *Env) error {
	env.Phase("setup")
	key := env.Params.String("key")
	if !api001ValidKey(key) {
		return Fail("setup", "key %q nije važeći ključ", key)
	}
	pausedIndex := 0
	if env.Params.String("paused-request") == "second" {
		pausedIndex = 1
	}
	labels := []string{"A", "B"}
	if env.Params.String("third-writer") == "yes" {
		labels = append(labels, "C")
	}
	gen := harness.NewGen(env.Seed)
	writers := make([]*api004Writer, len(labels))
	for i, l := range labels {
		writers[i] = &api004Writer{label: l, id: "CP1-API-004-" + l,
			value: gen.Value(int(env.Params.Int("value-bytes")) + i)}
	}
	s, err := env.Case.Subcase("api004")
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
	if err := start(); err != nil {
		return err
	}

	env.Phase("reset")
	reset, _, err := admin.ResetStats(ctx)
	if err != nil {
		return err
	}
	epoch := reset.ResetEpoch
	env.RecordID("resetEpoch", strconv.FormatInt(epoch, 10))

	var proven []int
	// send invokes writer i from its own client. The client deadline is
	// longer than the pause (15 s), so a deadlock ends as a TIMEOUT
	// outcome within the scenario budget, never as a hang.
	send := func(i int) error {
		w := writers[i]
		w.after = append([]int(nil), proven...)
		req := harness.PutRequest(key, w.value).WithRequestID(w.id).WithTimeoutMs(10000)
		req.ClientTimeout = 20 * time.Second
		w.pending = env.Case.NewClient(s, node).Send(ctx, req)
		return w.pending.WaitSent(ctx)
	}
	await := func(i int) error {
		res := writers[i].pending.Wait()
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("PUT %s: %w", writers[i].label, err)
		}
		return nil
	}

	env.Phase("before-pause")
	for i := 0; i < pausedIndex; i++ {
		if err := send(i); err != nil {
			return err
		}
		if err := await(i); err != nil {
			return err
		}
		proven = append(proven, i)
	}

	env.Phase("pause")
	const token = "api004-pause"
	paused := writers[pausedIndex]
	if _, err := admin.ArmFailpoint(ctx, token, harness.FailpointRule{Name: api004PauseHook, Action: "PAUSE",
		Filters: &harness.FailpointFilters{RequestID: harness.String(paused.id)}, PauseTimeoutMs: harness.Int64(15000)}); err != nil {
		return err
	}
	if err := send(pausedIndex); err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	go func() { // a response before the pause ends the wait at once
		select {
		case <-paused.pending.Done():
			cancel()
		case <-waitCtx.Done():
		}
	}()
	tok, err := harness.WaitToken(waitCtx, admin, node, token)
	if err != nil || tok.State != harness.TokenTriggered {
		select {
		case <-paused.pending.Done():
			res := paused.pending.Wait()
			return Fail("pause", "PUT %s završen pre pauze: %s HTTP %d %s", paused.label, res.Outcome, res.HTTPStatus, res.Envelope.Code)
		default:
		}
		return Fail("pause", "token %s stanje %q, očekivano TRIGGERED: %v", token, tok.State, err)
	}
	proven = append(proven, pausedIndex)
	env.OraclePassed("API-004 " + paused.label + " pauziran posle Sync")

	env.Phase("concurrent")
	next := pausedIndex + 1
	if next < len(writers) {
		if err := send(next); err != nil {
			return err
		}
		next++
	}

	env.Phase("release")
	if _, err := admin.ReleaseFailpoint(ctx, token); err != nil {
		return err
	}
	for ; next < len(writers); next++ {
		if err := send(next); err != nil {
			return err
		}
	}

	env.Phase("responses")
	for i := pausedIndex; i < len(writers); i++ {
		if err := await(i); err != nil {
			return err
		}
	}
	env.OraclePassed("API-004 svi PUT 200")

	env.Phase("read")
	before := admin.Get(ctx, key)
	if err := before.Expect(http.StatusOK, ""); err != nil {
		return err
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
	if st.Stats == nil || st.ActiveMemtable == nil {
		return errors.New("nepotpun storage status")
	}
	n := int64(len(writers))
	if c := st.Stats; c.ResetEpoch != epoch || c.WalAppendsCompleted != n || c.WalForcesSucceeded != n {
		return fmt.Errorf("od resetEpoch %d: walAppendsCompleted %d, walForcesSucceeded %d, očekivano po %d", epoch, c.WalAppendsCompleted, c.WalForcesSucceeded, n)
	}
	if st.ActiveMemtable.EntryCount != 1 {
		return fmt.Errorf("aktivna MemTable ima %d zapisa, očekivan jedan za %s", st.ActiveMemtable.EntryCount, key)
	}
	env.RecordID("walSegmentId", strconv.FormatInt(st.ActiveMemtable.WalSegmentID, 10))

	env.Phase("crash")
	if err := node.Kill(); err != nil { // SIGKILL (CLAUDE.md §10-K2)
		return err
	}
	exitCtx, cancelExit := context.WithTimeout(ctx, 10*time.Second)
	defer cancelExit()
	if _, err := harness.WaitExit(exitCtx, node); err != nil {
		return err
	}

	env.Phase("inspect")
	res, err := env.Case.Inspect(ctx, s, "wal", "")
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return Fail("inspect", "inspect wal: exit %d: %s", res.ExitCode, res.Stderr)
	}
	var wal walInspect
	if err := json.Unmarshal([]byte(res.Stdout), &wal); err != nil {
		return Fail("inspect", "inspect wal JSON: %v", err)
	}
	var lastSeq int64
	found := 0
	for _, seg := range wal.Segments {
		if seg.Status != "VALID" || seg.TornTail != nil || seg.Corruption != nil {
			return Fail("inspect", "WAL segment %d: status %s; svi okviri su potvrđeni pre SIGKILL-a", seg.SegmentID, seg.Status)
		}
		for _, r := range seg.Records {
			if r.MutationSequence <= lastSeq {
				return Fail("inspect", "sequence %d posle %d nije strogo rastući", r.MutationSequence, lastSeq)
			}
			lastSeq = r.MutationSequence
			if r.Key != key {
				continue
			}
			w := api004WriterByLength(writers, r.ValueLength)
			if r.Kind != "PUT" || w == nil || w.seq != 0 {
				return Fail("inspect", "okvir %s %s dužine %d sequence %d ne odgovara jednom piscu", r.Kind, r.Key, r.ValueLength, r.MutationSequence)
			}
			w.seq = r.MutationSequence
			found++
		}
	}
	if found != len(writers) {
		return Fail("inspect", "WAL ima %d okvira za %s, očekivano %d (svaki uspešan PUT)", found, key, len(writers))
	}
	winner := writers[0]
	for _, w := range writers {
		env.RecordID("sequence."+w.label, strconv.FormatInt(w.seq, 10))
		for _, j := range w.after {
			if writers[j].seq >= w.seq {
				return Fail("inspect", "%s (sequence %d) pozvan posle linearizacije %s (sequence %d), a nema veći redni broj", w.label, w.seq, writers[j].label, writers[j].seq)
			}
		}
		if w.seq > winner.seq {
			winner = w
		}
	}
	env.RecordID("winner", winner.label)
	if st.ActiveMemtable.MaxSequence == nil || *st.ActiveMemtable.MaxSequence != winner.seq {
		return Fail("inspect", "activeMemtable.maxSequence %s, a pobednik %s ima %d", showSeq(st.ActiveMemtable.MaxSequence), winner.label, winner.seq)
	}
	if !bytes.Equal(before.Value, winner.value) {
		return Fail("inspect", "GET pre pada nije vrednost %s, pisca sa najvećim sequence %d", winner.label, winner.seq)
	}
	env.OraclePassed("API-004 WAL redosled i GET pre pada")

	env.Phase("restart")
	if err := start(); err != nil {
		return err
	}
	after := admin.Get(ctx, key)
	if err := after.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	if !bytes.Equal(after.Value, winner.value) {
		return fmt.Errorf("GET posle restarta nije vrednost %s (sequence %d)", winner.label, winner.seq)
	}
	env.OraclePassed("API-004 GET posle restarta")
	return nil
}

// api004WriterByLength returns the writer whose value has length n.
func api004WriterByLength(writers []*api004Writer, n int) *api004Writer {
	for _, w := range writers {
		if len(w.value) == n {
			return w
		}
	}
	return nil
}
