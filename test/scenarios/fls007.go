// Owner: Paja.
//
// fls007.go is CP1-FLS-007 (spec §29.3): with the flush of the only
// immutable generation paused, a writer that needs the next rotation
// waits visibly (backpressure), reads go on, and after release the flush
// publishes, the writer finishes within its deadline and every value
// survives a restart.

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

var fls007Params = []ParamSpec{
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "1024", Min: 64, Max: 1 << 20, Help: "MEMTABLE_MAX_BYTES = S (§29.3, §30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "1024", Min: 1, Max: 262144, Help: "veličina vrednosti; entryBytes mora biti ≥ S (§29.3)"},
	{Name: "waiters", Kind: IntParam, Default: "1", Min: 1, Max: 8, Help: "broj pisaca koji čekaju na backpressure (§29.3 varijacije)"},
	{Name: "pause-hook", Kind: StringParam, Default: "sstable.after-write.before-sync",
		Choices: []string{"sstable.after-write.before-sync", "sstable.after-sync.before-rename",
			"sstable.after-rename.before-directory-sync", "flush.after-sstable-finalize.before-manifest"},
		Help: "faza flush-a u kojoj je pauza, pre objave manifesta (§29.3 varijacije)"},
	{Name: "request-timeout-ms", Kind: IntParam, Default: "10000", Min: 1000, Max: 10000, Help: "X-Request-Timeout-Ms pisaca koji čekaju; dug rok (§29.3)"},
	{Name: "reads-during", Kind: StringParam, Default: "yes", Choices: []string{"yes", "no"}, Help: "GET i SCAN tokom backpressure-a (§29.3 varijacije)"},
}

// fls007Pause is longer than the scenario budget, so the pause never ends
// on its own (§29.3 setup).
const fls007PauseMs = 120000

// 1 Clean volume, MEMTABLE_MAX_BYTES = S, values with entryBytes ≥ S,
// counters reset; PAUSE armed on pause-hook with one trigger and a pause
// longer than the test; 2 PUT old (reaches S), PUT current (rotates old's
// generation, whose flush pauses, and fills the new active one), wait for
// TRIGGERED, then `waiters` PUT waiting-i with a long deadline, sent
// asynchronously; poll the status; optional GET/SCAN; release; wait for
// the waiters, maintenance idle, SIGKILL, restart; 3 one PAUSE, released;
// 4 old and current 200 before the pause, every waiter 200 only after
// release; 5 model old, current, every waiting-i; 6 during the pause one
// active and one immutable MemTable (the same generation throughout, one
// IMMUTABLE WAL segment), rotationRequired, writeBackpressure,
// engineMode BACKPRESSURED, backpressuredWriters = waiters, no SSTable
// published; after release flushPublications ≥ 1 since resetEpoch,
// writeBackpressure false, backpressuredWriters 0, SERVING; 7 at most one
// immutable MemTable (CLAUDE.md §10-C1), the waiting writer releases
// engineLock (else the flush could not publish: deadlock). Not proven:
// throughput, a crash during backpressure (MDL-002), the deadline expiry
// path (engine unit test TestMutateBackpressure).
func runFLS007(ctx context.Context, env *Env) error {
	env.Phase("setup")
	threshold := env.Params.Int("memtable-max-bytes")
	valueBytes := int(env.Params.Int("value-bytes"))
	waiters := int(env.Params.Int("waiters"))
	hook := env.Params.String("pause-hook")
	timeoutMs := int(env.Params.Int("request-timeout-ms"))
	reads := env.Params.String("reads-during") == "yes"
	// entryBytes = 32 + key + value (§10); the shortest key is "old".
	if 32+3+int64(valueBytes) < threshold {
		return Fail("setup", "value-bytes %d daje entryBytes %d < S %d", valueBytes, 32+3+valueBytes, threshold)
	}
	waitKey := func(i int) string { return "waiting-" + strconv.Itoa(i+1) }

	s, err := env.Case.Subcase("fls007")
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
	gen := harness.NewGen(env.Seed)
	put := func(key string) error {
		m := mutation{Kind: "PUT", Key: key, Value: gen.Value(valueBytes)}
		res := client.Put(ctx, m.Key, m.Value)
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("PUT %s: %w", key, err)
		}
		env.RecordOperation(int64(res.Index))
		model.apply(m)
		return nil
	}
	checkModel := func(when string) error {
		for _, k := range []string{"old", "current"} {
			res := client.Get(ctx, k)
			if err := res.Expect(http.StatusOK, ""); err != nil || !bytes.Equal(res.Value, model[k]) {
				return fmt.Errorf("GET %s %s: %v (bajtovi jednaki modelu: %v)", k, when, err, bytes.Equal(res.Value, model[k]))
			}
		}
		for i := range waiters {
			k := waitKey(i)
			want, ok := model[k]
			res := client.Get(ctx, k)
			if !ok {
				if err := res.Expect(http.StatusNotFound, "NOT_FOUND"); err != nil {
					return fmt.Errorf("GET %s %s: %w", k, when, err)
				}
				continue
			}
			if err := res.Expect(http.StatusOK, ""); err != nil || !bytes.Equal(res.Value, want) {
				return fmt.Errorf("GET %s %s: %v", k, when, err)
			}
		}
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
	const token = "fls007-flush"
	if _, err := client.ArmFailpoint(ctx, token, harness.FailpointRule{Name: hook, Action: "PAUSE",
		MaxTriggers: harness.Int64(1), PauseTimeoutMs: harness.Int64(fls007PauseMs)}); err != nil {
		return err
	}

	env.Phase("fill")
	if err := put("old"); err != nil {
		return err
	}
	st, err := status()
	if err != nil {
		return err
	}
	if !st.ActiveMemtable.RotationRequired || st.ImmutableMemtable != nil {
		return Fail("fill", "posle PUT old: rotationRequired %v, immutableMemtable %v; očekivano prag dostignut bez rotacije",
			st.ActiveMemtable.RotationRequired, st.ImmutableMemtable != nil)
	}
	if err := put("current"); err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tok, err := harness.WaitToken(waitCtx, client, node, token)
	if err != nil || tok.State != harness.TokenTriggered {
		return Fail("fill", "flush nije stigao do pauze na %s: stanje %q, %v", hook, tok.State, err)
	}
	env.OraclePassed("FLS-007 prva dva PUT-a 200, flush pauziran")

	env.Phase("waiters")
	pending := make([]*harness.Pending, waiters)
	values := make([][]byte, waiters)
	for i := range waiters {
		values[i] = gen.Value(valueBytes)
		req := harness.PutRequest(waitKey(i), values[i]).WithTimeoutMs(timeoutMs)
		req.ClientTimeout = time.Duration(timeoutMs)*time.Millisecond + 10*time.Second
		pending[i] = env.Case.NewClient(s, node).Send(ctx, req)
		if err := pending[i].WaitSent(ctx); err != nil {
			return err
		}
	}
	bpCtx, cancelBP := context.WithTimeout(ctx, 10*time.Second)
	defer cancelBP()
	var immutableGen int64
	during, err := harness.WaitStatus(bpCtx, client, node, "backpressure", func(st *harness.StorageStatus) (bool, string) {
		if st.ImmutableMemtable != nil && immutableGen == 0 {
			immutableGen = st.ImmutableMemtable.MemtableGeneration
		}
		ok := st.ImmutableMemtable != nil && st.ActiveMemtable != nil && st.ActiveMemtable.RotationRequired &&
			st.WriteBackpressure && st.EngineMode == "BACKPRESSURED" && st.BackpressuredWriters == int64(waiters)
		return ok, fmt.Sprintf("engineMode %s writeBackpressure %v backpressuredWriters %d", st.EngineMode, st.WriteBackpressure, st.BackpressuredWriters)
	})
	if err != nil {
		return Fail("waiters", "status nije pokazao backpressure: %v", err)
	}
	if err := save("status-during-backpressure", during); err != nil {
		return err
	}
	immutableSegments := 0
	for _, w := range during.WALSegments {
		if w.Role == "IMMUTABLE" {
			immutableSegments++
		}
	}
	if during.ImmutableMemtable.MemtableGeneration != immutableGen || immutableSegments != 1 || len(during.SSTables) != 0 {
		return Fail("waiters", "tokom pauze: nepromenljiva generacija %d (prva viđena %d), IMMUTABLE segmenata %d, SSTable %d; očekivano ista, 1, 0",
			during.ImmutableMemtable.MemtableGeneration, immutableGen, immutableSegments, len(during.SSTables))
	}
	env.RecordID("immutableGeneration", strconv.FormatInt(immutableGen, 10))
	env.OraclePassed("FLS-007 backpressure vidljiv, jedna nepromenljiva")
	if reads {
		if err := checkModel("tokom backpressure-a"); err != nil {
			return err
		}
		res := client.Scan(ctx, "a", "z", 1000)
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("SCAN tokom backpressure-a: %w", err)
		}
		if err := checkScanItems(res, []string{"current", "old"}, model); err != nil {
			return fmt.Errorf("SCAN tokom backpressure-a: %w", err)
		}
		env.OraclePassed("FLS-007 čitanja rade tokom backpressure-a")
	}
	for i, p := range pending {
		select {
		case <-p.Done():
			res := p.Wait()
			return Fail("waiters", "PUT %s završen pre oslobađanja: %s HTTP %d %s", waitKey(i), res.Outcome, res.HTTPStatus, res.Envelope.Code)
		default:
		}
	}

	env.Phase("release")
	if _, err := client.ReleaseFailpoint(ctx, token); err != nil {
		return err
	}
	for i, p := range pending {
		res := p.Wait()
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return Fail("release", "PUT %s posle oslobađanja: %v", waitKey(i), err)
		}
		env.RecordOperation(int64(res.Index))
		model.apply(mutation{Kind: "PUT", Key: waitKey(i), Value: values[i]})
	}
	env.OraclePassed("FLS-007 pisci uspevaju posle oslobađanja")

	idleCtx, cancelIdle := context.WithTimeout(ctx, 30*time.Second)
	defer cancelIdle()
	idle, err := harness.WaitStatus(idleCtx, client, node, "maintenance-idle", func(st *harness.StorageStatus) (bool, string) {
		ok := st.Maintenance != nil && st.Maintenance.Operation == "NONE" && st.ImmutableMemtable == nil && !st.WriteBackpressure
		return ok, "maintenance, immutableMemtable, writeBackpressure"
	})
	if err != nil {
		return Fail("release", "održavanje nije stalo posle oslobađanja: %v", err)
	}
	if err := save("status-after-release", idle); err != nil {
		return err
	}
	c := idle.Stats
	if c.ResetEpoch != epoch || c.FlushPublications < 1 || idle.BackpressuredWriters != 0 || idle.EngineMode != "SERVING" {
		return Fail("release", "posle oslobađanja: resetEpoch %d (očekivano %d), flushPublications %d, backpressuredWriters %d, engineMode %s",
			c.ResetEpoch, epoch, c.FlushPublications, idle.BackpressuredWriters, idle.EngineMode)
	}
	if err := checkModel("posle oslobađanja"); err != nil {
		return err
	}
	env.OraclePassed("FLS-007 flush objavljen, backpressure prestao")
	if err := env.RecordModel(map[string]any{"digest": model.digest(), "keys": len(model)}); err != nil {
		return err
	}

	env.Phase("restart")
	if err := node.Kill(); err != nil {
		return err
	}
	exitCtx, cancelExit := context.WithTimeout(ctx, 10*time.Second)
	defer cancelExit()
	if _, err := harness.WaitExit(exitCtx, node); err != nil {
		return err
	}
	if err := start(); err != nil {
		return fmt.Errorf("restart: %w", err)
	}
	if err := checkModel("posle restarta"); err != nil {
		return err
	}
	env.OraclePassed("FLS-007 sve vrednosti posle restarta")
	return nil
}
