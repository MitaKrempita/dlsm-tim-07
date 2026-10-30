// Owner: Fića.
//
// mdl002.go runs CP1-MDL-002, the seeded crash and failpoint campaign
// (spec §29.6; docs/tim/fica.md, "Tvoj test"). The seven parts of spec
// §28 for this scenario:
//
//  1. Initial state: an empty volume; the campaign builds a WAL-only or a
//     mixed (WAL + published SSTables) state through the API (start-state).
//  2. Operations: per the plan (mdl002_plan.go): between crashes seeded
//     mutations, reads and an occasional successful flush or compaction;
//     each step prepares the state its boundary needs (mdl002_matrix.go)
//     and runs one operation into it. At most one mutation or one
//     maintenance operation is in flight when a process stops: calls are
//     sequential, and the node is idle (no maintenance, no immutable
//     MemTable, fewer than four tables, no pending rotation in mutation
//     steps) when a failpoint is armed.
//  3. Failpoints and damage: one named failpoint per step (CRASH; IO_ERROR
//     outside the crash cycles; recovery hooks through bootstrap rules),
//     each proven by evidence (harness.WaitCrash, token status); then byte
//     edits of cloned stopped volumes and the startup guards.
//  4. Client outcome: every mutation is classified before the model is
//     updated (classifyMutation: spec §9.3, CLAUDE.md §10-K3).
//  5. Logical model after restart: the observed state (every key and a
//     full scan) equals one of at most two candidates, and every confirmed
//     operation is in all of them (mdl002_model.go).
//  6. Files and lifecycle: the matrix row's checks (mdl002_checks.go);
//     damaged authoritative state gives an explicit FAILED with its
//     category and changes nothing; a second process fails on LOCK.
//  7. Invariants: I1–I9 together; not proven: linearizability of
//     concurrent operations (one in flight only), durability against a
//     lying or crashing disk (SIGKILL keeps the page cache, CLAUDE.md
//     §10-K13), and any seed other than the one run.
//
// The campaign stops at the first broken oracle: later state would rest
// on an unproven one. The report (campaign.json) and the coverage table
// are written however the run ends.

package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/test/harness"
)

// Start states (spec §29.6, staff variation).
const (
	startWALOnly = "wal-only"
	startMixed   = "mixed"
)

// Bounds of the campaign's waits and preparation loops.
const (
	mdlCrashWait   = 15 * time.Second // from the operation to the crash exit
	mdlStatusWait  = 20 * time.Second // idle, settled lifecycle (spec File 01 §26.1)
	mdlScanLimit   = 1000             // spec File 01 §18.1 maximum
	mdlCampaignArt = "campaign.json"
)

// Full-scan bounds: "-" is the smallest key and 128 × "~" is above every
// key shorter than 128 bytes; the key space has no 128-byte "~" key.
var (
	scanStart = "-"
	scanEnd   = strings.Repeat("~", harness.MaxKeyLength)
)

// edgeKeys are always in the key space: "." and ".." (routing, CLAUDE.md
// §10-I1), the smallest key and a 128-byte key.
var edgeKeys = []string{".", "..", "-", strings.Repeat("z", harness.MaxKeyLength)}

// mdlParams are the CP1-MDL-002 parameters the staff may change (spec §30;
// CLAUDE.md §10-K11). Defaults are the spec minimums or a seeded choice.
var mdlParams = []ParamSpec{
	{Name: "cycles", Kind: IntParam, Default: "50", Min: 1, Max: 10_000,
		Help: "najmanji broj ciklusa pada i restarta (§29.6: najmanje 50; §30 broj ciklusa); plan uvek pokriva i sve obavezne hook-ove"},
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "16384", Min: 1024, Max: 1 << 30,
		Help: "MEMTABLE_MAX_BYTES (§30 MemTable prag; CLAUDE.md §10-K14: mali prag)"},
	{Name: "max-after-hits", Kind: IntParam, Default: "2", Min: 0, Max: 16,
		Help: "najveći afterHits za hook-ove mutacija (§30 redno pojavljivanje na kome se failpoint aktivira)"},
	{Name: "prefix-bytes", Kind: IntParam, Default: "0", Min: 0, Max: 262301,
		Help: "presek prvog wal.after-record-prefix koraka; 0 = po seed-u (§30 mesto preseka)"},
	{Name: "recovery-repeats", Kind: IntParam, Default: "2", Min: 2, Max: 10,
		Help: "broj uzastopnih padova na svakom recovery hook-u (§30 broj ponovljenih padova)"},
	{Name: "start-state", Kind: StringParam, Default: startMixed, Choices: []string{startWALOnly, startMixed},
		Help: "početno stanje: samo WAL ili mešovito objavljeno stanje (§29.6 varijacije)"},
	{Name: "key-space", Kind: IntParam, Default: "40", Min: 4, Max: 900,
		Help: "broj generisanih ključeva uz četiri granična (§30 ključevi)"},
	{Name: "delete-percent", Kind: IntParam, Default: "25", Min: 0, Max: 100,
		Help: "udeo DELETE među mutacijama (§29.6 mešavina operacija)"},
	{Name: "wal-corrupt-offset", Kind: IntParam, Default: "-1", Min: -1, Max: 1 << 40,
		Help: "offset bajta u kompletnom WAL zapisu (≥ 24); -1 = po seed-u (§30 bajt promenjen u WAL strukturi)"},
	{Name: "sst-corrupt-offset", Kind: IntParam, Default: "-1", Min: -1, Max: 1 << 40,
		Help: "offset bajta referencirane SSTable; -1 = po seed-u (§30 bajt promenjen u SSTable strukturi)"},
	{Name: "sst-truncate-to", Kind: IntParam, Default: "-1", Min: -1, Max: 1 << 40,
		Help: "skraćivanje referencirane SSTable na ovu dužinu umesto promene bajta; -1 = promena bajta (§30 dužina skraćivanja)"},
}

// mdlConfigFrom reads the resolved parameters.
func mdlConfigFrom(p Params) mdlConfig {
	return mdlConfig{
		Cycles:           int(p.Int("cycles")),
		MemtableMaxBytes: p.Int("memtable-max-bytes"),
		MaxAfterHits:     int(p.Int("max-after-hits")),
		PrefixBytes:      p.Int("prefix-bytes"),
		RecoveryRepeats:  int(p.Int("recovery-repeats")),
		StartState:       p.String("start-state"),
		KeySpace:         int(p.Int("key-space")),
		DeletePercent:    int(p.Int("delete-percent")),
		WALCorruptOffset: p.Int("wal-corrupt-offset"),
		SSTCorruptOffset: p.Int("sst-corrupt-offset"),
		SSTTruncateTo:    p.Int("sst-truncate-to"),
	}
}

// mdlRun is one campaign.
type mdlRun struct {
	ctx   context.Context
	env   *Env
	c     *harness.Case
	cfg   mdlConfig
	plan  mdlPlan
	gen   *harness.Gen
	keys  []string
	model *candidates
	cov   *coverage
	rep   *campaignReport
	cycle int // crash cycles with evidence
	// chkTableIDFresh: tables in sst/ and tmp/ after the last recovery,
	// and the greatest table ID the process started there may not allocate.
	liveTables   map[int64]bool
	tableIDFloor int64

	sub  *harness.Subcase
	node *harness.ChildProcess
	cl   *harness.Client
}

// runMDL002 is the body of CP1-MDL-002.
func runMDL002(ctx context.Context, env *Env) (err error) {
	cfg := mdlConfigFrom(env.Params)
	plan, err := buildMDLPlan(env.Seed, cfg)
	if err != nil {
		return Fail("plan", "%v", err)
	}
	r := &mdlRun{
		ctx: ctx, env: env, c: env.Case, cfg: cfg, plan: plan,
		gen:        harness.NewGen(plan.opSeed),
		model:      newCandidates(),
		cov:        newCoverage(cfg.Cycles),
		liveTables: map[int64]bool{},
		rep: &campaignReport{SchemaVersion: 1, CaseID: env.Case.ID(), Seed: plan.Seed, Plan: plan,
			Cycles: []*cycleRecord{}, Holes: []string{}},
	}
	r.keys = mdlKeySpace(r.gen, cfg.KeySpace)
	defer func() { err = r.finish(err) }()
	return r.execute()
}

// mdlKeySpace draws n distinct keys of 1..16 bytes and adds edgeKeys.
func mdlKeySpace(g *harness.Gen, n int) []string {
	seen := map[string]bool{}
	for _, k := range edgeKeys {
		seen[k] = true
	}
	for len(seen) < n+len(edgeKeys) {
		seen[g.Key(1, 16)] = true
	}
	return slices.Sorted(maps.Keys(seen))
}

// finish fills the coverage table, turns a hole into the failure of a run
// that otherwise passed, and writes campaign.json in every case.
func (r *mdlRun) finish(runErr error) error {
	r.rep.CrashCycles = r.cycle
	r.rep.Coverage = r.cov.table()
	r.rep.Holes = r.cov.holes()
	if r.rep.Holes == nil {
		r.rep.Holes = []string{}
	}
	if runErr == nil && len(r.rep.Holes) > 0 {
		runErr = holesError(r.rep.Holes)
	}
	r.rep.Result = resultPassed
	if runErr != nil {
		r.rep.Result = resultFailed
		r.rep.Failure = runErr.Error()
	}
	data, err := json.MarshalIndent(r.rep, "", "  ")
	if err == nil {
		_, err = r.c.SaveArtifact(mdlCampaignArt, append(data, '\n'))
	}
	if err != nil && runErr == nil {
		runErr = Fail("report", "campaign.json: %v", err)
	}
	return runErr
}

func (r *mdlRun) startOpts() harness.StartOptions {
	return harness.StartOptions{TestMode: true, MemtableMaxBytes: r.cfg.MemtableMaxBytes}
}

func (r *mdlRun) execute() error {
	r.env.Phase("setup")
	sub, err := r.c.Subcase("campaign")
	if err != nil {
		return Fail("setup", "%v", err)
	}
	node, err := r.c.NewNode(sub, "node", "")
	if err != nil {
		return Fail("setup", "%v", err)
	}
	r.sub, r.node, r.cl = sub, node, r.c.NewClient(sub, node)
	_ = r.env.RecordModel(r.model.summary())

	r.env.Phase("start")
	if err := r.startReady(r.node, r.cl, r.startOpts()); err != nil {
		return Fail("start", "dlsm serve ne dostiže READY na praznom volumenu: %v", err)
	}
	r.env.Phase("initial-state")
	if err := r.initialState(); err != nil {
		return err
	}
	for _, s := range r.plan.Steps {
		if err := r.ctx.Err(); err != nil {
			return Fail(r.env.Progress().Phase, "kampanja prekinuta pre koraka %d: %v", s.Step, err)
		}
		r.env.RecordID("step", fmt.Sprint(s.Step))
		var err error
		switch s.Kind {
		case stepCrash:
			err = r.crashStep(s)
		case stepIOError:
			err = r.ioStep(s)
		case stepCorruption, stepGuard:
			continue // after the loop, over one stopped source
		}
		if err != nil {
			return err
		}
	}
	return r.damageAndGuards()
}

// phase names the current stage of a step in the report and trace.
func (r *mdlRun) phase(s mdlStep, stage string) {
	what := s.Hook
	if what == "" {
		what = s.Corruption + s.Guard
	}
	if what == "" {
		what = "source"
	}
	r.env.Phase(fmt.Sprintf("step-%03d/%s/%s/%s", s.Step, s.Kind, what, stage))
}

// fail records err in the step's record and returns it as the failure of
// the current phase.
func (r *mdlRun) fail(rec *cycleRecord, format string, args ...any) error {
	err := Fail(r.env.Progress().Phase, format, args...)
	if rec != nil {
		rec.Result = resultFailed
		rec.Error = err.Error()
	}
	return err
}

// newRecord appends the record of a step.
func (r *mdlRun) newRecord(s mdlStep, row string) *cycleRecord {
	rec := &cycleRecord{Entry: len(r.rep.Cycles), Step: s.Step, Kind: s.Kind, Hook: s.Hook, Action: s.Action,
		Operation: s.Operation, AfterHits: s.AfterHits, Row: row, Corruption: s.Corruption, Guard: s.Guard,
		Evidence: []evidenceRecord{}, CandidatesBefore: []string{}, Checks: []checkRecord{}}
	r.rep.Cycles = append(r.rep.Cycles, rec)
	return rec
}

// mdlReadyWait bounds every wait for READY by the standalone readiness
// budget (spec File 01 §26.1), not by the whole campaign budget: a process
// that stays alive in RECOVERING (e.g. "dlsm serve" before the engine
// exists) fails the start at once with its last log lines. A variable only
// so the test can shorten it.
var mdlReadyWait = 20 * time.Second

// startReady starts p and waits for READY; a process that ends first is
// reported with its exit and the start of its stderr, one that is still
// not READY after mdlReadyWait with the end of its stdout log.
func (r *mdlRun) startReady(p *harness.ChildProcess, cl *harness.Client, opts harness.StartOptions) error {
	if err := p.Start(r.ctx, opts); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.ctx, mdlReadyWait)
	defer cancel()
	if err := harness.WaitReady(ctx, cl, p); err != nil {
		return fmt.Errorf("%w%s%s", err, stderrTail(p), stdoutTail(p))
	}
	return nil
}

// stdoutTail returns the last lines (at most 600 bytes) of the latest
// start's stdout log, e.g. the lifecycle and engine.unavailable events.
func stdoutTail(p *harness.ChildProcess) string {
	data, err := os.ReadFile(p.StdoutPath(p.Starts()))
	data = bytes.TrimSpace(data)
	if err != nil || len(data) == 0 {
		return ""
	}
	if len(data) > 600 {
		data = data[len(data)-600:]
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			data = data[i+1:]
		}
	}
	return "; stdout: " + string(data)
}

// stderrTail returns the first bytes of the latest start's stderr.
func stderrTail(p *harness.ChildProcess) string {
	data, err := os.ReadFile(p.StderrPath(p.Starts()))
	if err != nil || len(bytes.TrimSpace(data)) == 0 {
		return ""
	}
	if len(data) > 300 {
		data = data[:300]
	}
	return "; stderr: " + strings.TrimSpace(string(data))
}

// restart starts a new process over the campaign directory without any
// failpoint and waits for READY (spec §29: a restart is a new process).
// resetTableFloor records the tables of a new process: stopped is the
// directory it recovered, running its listing after READY. A flush or
// compaction started after READY may already have its output in tmp/;
// the next cycle sees that table as live.
func (r *mdlRun) resetTableFloor(stopped, running *dirState) {
	r.liveTables = map[int64]bool{}
	r.tableIDFloor = tableIDFloor(stopped)
	for _, id := range tableIDs([]*dirState{running}) {
		r.liveTables[id] = true
		r.tableIDFloor = max(r.tableIDFloor, id)
	}
}

func (r *mdlRun) restart() error {
	if r.node.Running() {
		return errors.New("restart: the process is still running")
	}
	return r.startReady(r.node, r.cl, r.startOpts())
}

// killIdle stops an idle node with SIGKILL (never an orderly stop).
func (r *mdlRun) killIdle(p *harness.ChildProcess) error {
	if err := p.Kill(); err != nil {
		return err
	}
	exit, err := harness.WaitExit(r.ctx, p)
	if err != nil {
		return err
	}
	if exit.Kind != harness.ExitKindKilled {
		return &harness.UnexpectedExitError{Exit: exit, Want: harness.ExitKindKilled}
	}
	return nil
}

// waitIdle waits until the node is READY with no maintenance running or
// due: no immutable MemTable, fewer than four tables and no automatic
// compaction queued (with four or more tables one is queued or running,
// spec §20.1; the queued one is maintenance.autoCompactionQueued).
func (r *mdlRun) waitIdle() (*harness.StorageStatus, error) {
	ctx, cancel := context.WithTimeout(r.ctx, mdlStatusWait)
	defer cancel()
	return harness.WaitStatus(ctx, r.cl, r.node, "maintenance-idle", maintenanceIdle)
}

// maintenanceIdle is the idle predicate of waitIdle: the status and the
// short state it was judged on, for the wait log.
func maintenanceIdle(st *harness.StorageStatus) (bool, string) {
	op, tables, queued := "?", int64(-1), false
	if st.Maintenance != nil {
		op = st.Maintenance.Operation + "/" + st.Maintenance.Phase
		queued = st.Maintenance.AutoCompactionQueued
	}
	if st.Manifest != nil {
		tables = st.Manifest.SSTableCount
	}
	ok := st.Lifecycle == harness.LifecycleReady && st.ImmutableMemtable == nil &&
		st.Maintenance != nil && st.Maintenance.Operation == "NONE" && !queued && tables >= 0 && tables < 4 &&
		st.ActiveMemtable != nil && st.NextSequence != nil
	return ok, fmt.Sprintf("lifecycle=%s immutable=%v maintenance=%s autoCompactionQueued=%v tables=%d",
		st.Lifecycle, st.ImmutableMemtable != nil, op, queued, tables)
}

// snapshot waits for idle and lists the running directory: s0 and l0.
func (r *mdlRun) snapshot() (*harness.StorageStatus, *dirState, error) {
	st, err := r.waitIdle()
	if err != nil {
		return nil, nil, err
	}
	l, err := readDirState(r.node.DataDir(), true)
	if err != nil {
		return nil, nil, err
	}
	return st, l, nil
}

// --- operations ---

// drawValueLen draws a value length: empty, small, medium, rarely large.
func (r *mdlRun) drawValueLen() int {
	g := r.gen.Rand()
	switch p := g.IntN(100); {
	case p < 8:
		return 0
	case p < 70:
		return 1 + g.IntN(256)
	case p < 95:
		return 257 + g.IntN(1792)
	default:
		return 2049 + g.IntN(14336)
	}
}

// drawMutation draws a mutation over the key space; kind "" draws it by
// delete-percent; maxValue < 0 means no cap.
func (r *mdlRun) drawMutation(kind string, maxValue int) mutation {
	g := r.gen.Rand()
	key := r.keys[g.IntN(len(r.keys))]
	if kind == "" {
		kind = "PUT"
		if g.IntN(100) < r.cfg.DeletePercent {
			kind = "DELETE"
		}
	}
	if kind == "DELETE" {
		return mutation{Kind: kind, Key: key}
	}
	n := r.drawValueLen()
	if maxValue >= 0 {
		n = min(n, maxValue)
	}
	return mutation{Kind: kind, Key: key, Value: r.gen.Value(n)}
}

// drawTarget draws the target of a mutation step. A PUT target is never
// empty (so with and without differ); a prefix target's frame is longer
// than the cut. A prefix target is always a PUT: a DELETE frame is
// 30+len(key) bytes and carries no value to pad, so a cut at or past its
// end would never fire wal.after-record-prefix.
func (r *mdlRun) drawTarget(s mdlStep, maxValue int) mutation {
	prefix := s.Hook == failpoint.PrefixFailpoint || s.TornTail
	kind := s.Mutation
	if prefix {
		kind = "PUT"
	}
	m := r.drawMutation(kind, maxValue)
	if m.Kind == "PUT" && len(m.Value) == 0 {
		m.Value = r.gen.Value(1)
	}
	if prefix {
		need := s.PrefixBytes + 1 - walFrameOverhead - int64(len(m.Key))
		if need > harness.MaxValueLength {
			m.Key = edgeKeys[3] // the 128-byte key
			need = s.PrefixBytes + 1 - walFrameOverhead - int64(len(m.Key))
		}
		if need > int64(len(m.Value)) {
			m.Value = r.gen.Value(int(need))
		}
	}
	return m
}

func mutationRequest(m mutation) harness.Request {
	if m.Kind == "DELETE" {
		return harness.DeleteRequest(m.Key)
	}
	return harness.PutRequest(m.Key, m.Value)
}

func requestRecordOf(res *harness.Result, m *mutation) *requestRecord {
	rr := &requestRecord{Index: res.Index, RequestID: res.RequestID, Op: res.Op, Outcome: string(res.Outcome),
		HTTPStatus: res.HTTPStatus, Code: res.Envelope.Code}
	if m != nil {
		rr.Key = m.Key
		rr.FrameLen = walFrameLength(*m)
		if m.Kind == "PUT" {
			n := len(m.Value)
			rr.ValueLen = &n
		}
	}
	return rr
}

// confirm sends m and requires 200; the model then applies it to every
// candidate. It returns the frame length of m.
func (r *mdlRun) confirm(m mutation) (int64, error) {
	res := r.cl.Call(r.ctx, mutationRequest(m))
	if res.Index >= 0 {
		r.env.RecordOperation(int64(res.Index))
	}
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return 0, fmt.Errorf("potvrđena mutacija %s %q: %w", m.Kind, m.Key, err)
	}
	if err := r.model.update(m, fateApplied); err != nil {
		return 0, err
	}
	return walFrameLength(m), nil
}

// expectGet compares one GET with the single candidate.
func (r *mdlRun) expectGet(key string) error {
	model, err := r.model.single()
	if err != nil {
		return err
	}
	res := r.cl.Get(r.ctx, key)
	want, ok := model[key]
	switch {
	case ok:
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return fmt.Errorf("GET %q: %w", key, err)
		}
		if !bytes.Equal(res.Value, want) {
			return fmt.Errorf("GET %q: %d B, model %d B", key, len(res.Value), len(want))
		}
	default:
		if err := res.Expect(http.StatusNotFound, "NOT_FOUND"); err != nil {
			return fmt.Errorf("GET %q (odsutan u modelu): %w", key, err)
		}
	}
	return nil
}

// expectScan compares one SCAN with the single candidate.
func (r *mdlRun) expectScan(start, end string, limit int) error {
	model, err := r.model.single()
	if err != nil {
		return err
	}
	var want []string
	for _, k := range slices.Sorted(maps.Keys(model)) {
		if k >= start && k < end && len(want) < limit {
			want = append(want, k)
		}
	}
	res := r.cl.Scan(r.ctx, start, end, limit)
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return fmt.Errorf("SCAN [%q,%q) %d: %w", start, end, limit, err)
	}
	if len(res.Items) != len(want) {
		return fmt.Errorf("SCAN [%q,%q) %d: %d stavki, model %d", start, end, limit, len(res.Items), len(want))
	}
	for i, it := range res.Items {
		if it.Key != want[i] || !bytes.Equal(it.Value, model[want[i]]) {
			return fmt.Errorf("SCAN [%q,%q): stavka %d je %q (%d B), model %q (%d B)",
				start, end, i, it.Key, len(it.Value), want[i], len(model[want[i]]))
		}
	}
	return nil
}

// observe reads every key and one full scan; the scan must agree with
// the reads (no partial scan prefix is accepted).
func (r *mdlRun) observe() (kvState, error) {
	obs := kvState{}
	for _, k := range r.keys {
		res := r.cl.Get(r.ctx, k)
		if res.Index >= 0 {
			r.env.RecordOperation(int64(res.Index))
		}
		switch {
		case res.Expect(http.StatusOK, "") == nil:
			obs[k] = res.Value
		case res.Expect(http.StatusNotFound, "NOT_FOUND") == nil:
		default:
			return nil, fmt.Errorf("GET %q posle oporavka: %v", k, res.Expect(http.StatusOK, ""))
		}
	}
	res := r.cl.Scan(r.ctx, scanStart, scanEnd, mdlScanLimit)
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return nil, fmt.Errorf("SCAN celog opsega: %w", err)
	}
	keys := slices.Sorted(maps.Keys(obs))
	if len(res.Items) != len(keys) {
		return nil, fmt.Errorf("SCAN celog opsega vratio %d stavki, GET vidi %d živih ključeva", len(res.Items), len(keys))
	}
	for i, it := range res.Items {
		if it.Key != keys[i] || !bytes.Equal(it.Value, obs[keys[i]]) {
			return nil, fmt.Errorf("SCAN stavka %d %q se ne slaže sa GET %q", i, it.Key, keys[i])
		}
	}
	return obs, nil
}

// verifyModel observes the state and keeps the matching candidate.
func (r *mdlRun) verifyModel(where string) (string, error) {
	obs, err := r.observe()
	if err != nil {
		return "", err
	}
	digest, err := r.model.resolve(obs)
	if err != nil {
		return "", err
	}
	_ = r.env.RecordModel(r.model.summary())
	r.env.OraclePassed(where)
	return digest, nil
}

// interlude sends 1..3 seeded operations between crashes: mutations,
// reads compared with the model, an occasional flush or compaction.
func (r *mdlRun) interlude() error {
	g := r.gen.Rand()
	for i, n := 0, 1+g.IntN(3); i < n; i++ {
		switch p := g.IntN(100); {
		case p < 50:
			if _, err := r.confirm(r.drawMutation("", -1)); err != nil {
				return err
			}
		case p < 70:
			if err := r.expectGet(r.keys[g.IntN(len(r.keys))]); err != nil {
				return err
			}
		case p < 85:
			a, b := r.keys[g.IntN(len(r.keys))], r.keys[g.IntN(len(r.keys))]
			if a == b {
				continue
			}
			if a > b {
				a, b = b, a
			}
			if err := r.expectScan(a, b, 1+g.IntN(20)); err != nil {
				return err
			}
		case p < 95:
			if _, _, err := r.cl.Flush(r.ctx, 0); err != nil {
				return fmt.Errorf("povremeni flush: %w", err)
			}
		default:
			if _, _, err := r.cl.Compact(r.ctx, 0); err != nil {
				return fmt.Errorf("povremeni compaction: %w", err)
			}
		}
	}
	return nil
}

// --- initial state ---

func (r *mdlRun) initialState() error {
	n := max(2, r.cfg.KeySpace/2)
	put := func(count int) error {
		for i := 0; i < count; i++ {
			// Small values keep a WAL-only start below the threshold.
			if _, err := r.confirm(r.drawMutation("PUT", 64)); err != nil {
				return Fail("initial-state", "%v", err)
			}
		}
		return nil
	}
	if err := put(n); err != nil {
		return err
	}
	if r.cfg.StartState == startMixed {
		if _, _, err := r.cl.Flush(r.ctx, 0); err != nil {
			return Fail("initial-state", "flush mešovitog početnog stanja: %v", err)
		}
		if _, err := r.waitIdle(); err != nil {
			return Fail("initial-state", "%v", err)
		}
		if err := put(max(1, n/2)); err != nil {
			return err
		}
	}
	if _, err := r.verifyModel("početno stanje (" + r.cfg.StartState + ")"); err != nil {
		return Fail("initial-state", "%v", err)
	}
	return nil
}

// --- preparation (mdl002_matrix.go, "Reach") ---

// prepareMutations makes room for muts in the active MemTable, so neither
// the confirmed mutations nor the target cause a rotation and with it a
// flush in flight at the crash: rotationRequired false and the logical
// bytes plus every entry below the threshold. A manual flush rotates and
// empties the active MemTable when needed.
func (r *mdlRun) prepareMutations(muts []mutation) error {
	var need int64
	for _, m := range muts {
		need += 32 + int64(len(m.Key)) + int64(len(m.Value)) // entryBytes, CLAUDE.md §6
	}
	for i := 0; i < 4; i++ {
		st, err := r.waitIdle()
		if err != nil {
			return err
		}
		a := st.ActiveMemtable
		if !a.RotationRequired && (a.LogicalBytes+need < r.cfg.MemtableMaxBytes || a.EntryCount == 0) {
			return nil
		}
		if _, _, err := r.cl.Flush(r.ctx, 0); err != nil {
			return fmt.Errorf("flush pre koraka mutacije: %w", err)
		}
	}
	return errors.New("aktivna MemTable nema mesta za korak ni posle flush-a")
}

// prepareRotation puts values until a rotation is pending and no
// immutable MemTable blocks it.
func (r *mdlRun) prepareRotation() error {
	start := r.gen.Rand().IntN(len(r.keys))
	limit := len(r.keys) + 1
	for i := 0; i < limit; i++ {
		st, err := r.waitIdle()
		if err != nil {
			return err
		}
		if st.ActiveMemtable.RotationRequired {
			return nil
		}
		if _, err := r.confirm(r.rotationPut(start + i)); err != nil {
			return err
		}
	}
	return fmt.Errorf("rotationRequired nije postao true posle %d PUT-ova", limit)
}

// rotationPut is the i-th PUT of prepareRotation: the keys go round-robin
// and each value has min(threshold, maximum) bytes. Up to the maximum one
// PUT reaches the threshold (its entry alone is larger); above it every
// PUT leaves its key at the largest entry, so the logical bytes never
// shrink and one pass over the key space reaches any threshold
// validateMDLConfig accepts (memtable-max-bytes is a staff variation,
// spec §30).
func (r *mdlRun) rotationPut(i int) mutation {
	n := int(min(int64(harness.MaxValueLength), r.cfg.MemtableMaxBytes))
	return mutation{Kind: "PUT", Key: r.keys[i%len(r.keys)], Value: r.gen.Value(n)}
}

// prepareFlush leaves at least one entry in the active MemTable.
func (r *mdlRun) prepareFlush() error {
	st, err := r.waitIdle()
	if err != nil {
		return err
	}
	if st.ActiveMemtable.EntryCount == 0 {
		_, err = r.confirm(r.drawMutation("PUT", 256))
	}
	return err
}

// prepareCompaction builds two or three published tables (with four an
// automatic compaction would race the manual one).
func (r *mdlRun) prepareCompaction() error {
	for i := 0; i < 8; i++ {
		st, err := r.waitIdle()
		if err != nil {
			return err
		}
		if st.Manifest.SSTableCount >= 2 {
			return nil
		}
		if err := r.prepareFlush(); err != nil {
			return err
		}
		if _, _, err := r.cl.Flush(r.ctx, 0); err != nil {
			return fmt.Errorf("flush za compaction: %w", err)
		}
	}
	return errors.New("nisu nastale dve objavljene tabele")
}

// maintenanceRequest is the asynchronous form of Flush and Compact.
func maintenanceRequest(op string) harness.Request {
	path, label := "/admin/v1/storage/flush", "FLUSH"
	if op == opCompact {
		path, label = "/admin/v1/storage/compact", "COMPACT"
	}
	return harness.Request{Port: harness.AdminPort, Method: http.MethodPost, Path: path, Op: label}
}

// maintenance runs a flush or compaction synchronously.
func (r *mdlRun) maintenance(op string) *harness.Result {
	return r.cl.Call(r.ctx, maintenanceRequest(op))
}

// --- evidence and records ---

func evidenceFromLog(t harness.TriggerLog, exit harness.Exit, cycle, repeat int) evidenceRecord {
	code := exit.Code
	return evidenceRecord{Source: harness.EvidenceLog, Token: t.Token, Hook: t.Failpoint, Action: t.Action,
		State: harness.TokenTriggered, Hit: t.Hit, Trigger: t.Trigger, PrefixBytes: t.PrefixBytes,
		FrameLength: t.FrameLength, ExitKind: exit.Kind, ExitCode: &code, RequestID: t.RequestID,
		Cycle: cycle, RepeatNumber: repeat}
}

func evidenceFromStatus(st harness.TokenStatus) evidenceRecord {
	return evidenceRecord{Source: harness.EvidenceStatus, Token: st.Token, Hook: st.Name, Action: st.Action,
		State: st.State, Hit: st.Hits, Trigger: st.TriggerCount, PrefixBytes: st.PrefixBytes, FrameLength: st.FrameLength}
}

// recordIDs fills the observed IDs of a cycle and the report's relevant IDs.
func (r *mdlRun) recordIDs(rec *cycleRecord, cc *cycleCtx) {
	ids := &rec.IDs
	if cc.s0 != nil {
		if cc.s0.Manifest != nil {
			g := cc.s0.Manifest.ManifestGeneration
			ids.ManifestGenerationBefore = &g
		}
		ids.NextSequenceBefore = cc.s0.NextSequence
	}
	if d := cc.last(); d != nil {
		if d.Manifest != nil {
			g := d.Manifest.Generation
			ids.ManifestGenerationOnDisk = &g
		}
		ids.WALSegmentIDsOnDisk = sortedIDs(d.walSegments())
		ids.SSTableIDsOnDisk = sortedIDs(d.sstFiles())
		ids.TempFilesOnDisk = d.tmpFiles()
	}
	if st := cc.s1; st != nil {
		if st.Manifest != nil {
			g := st.Manifest.ManifestGeneration
			ids.ManifestGenerationAfter = &g
			r.env.RecordID("manifestGeneration", fmt.Sprint(g))
		}
		if st.ActiveMemtable != nil {
			w := st.ActiveMemtable.WalSegmentID
			ids.ActiveWALSegmentAfter = &w
			r.env.RecordID("activeWalSegmentId", fmt.Sprint(w))
		}
		ids.NextSequenceAfter = st.NextSequence
		if st.NextSequence != nil {
			r.env.RecordID("nextSequence", fmt.Sprint(*st.NextSequence))
		}
	}
}

// targetBytes is how many bytes of the target frame the hook leaves in
// the WAL (spec §26.2): none before the append and on a rotation hook,
// the prefix, or the whole frame from the complete append on.
func targetBytes(hook string, m *mutation, prefix int64) int64 {
	switch hook {
	case "wal.after-record-prefix":
		return prefix
	case "wal.after-append.before-sync", "wal.after-sync.before-memtable", "memtable.after-apply.before-response":
		return walFrameLength(*m)
	}
	return 0
}

// applyTarget classifies the target, updates the model and returns the
// digests of the candidates without the target.
func (r *mdlRun) applyTarget(rec *cycleRecord, m mutation, res *harness.Result, hook string) (map[string]bool, string, error) {
	rr := requestRecordOf(res, &m)
	fate, reason, err := classifyMutation(clientObs{Outcome: res.Outcome, HTTPStatus: res.HTTPStatus,
		Code: res.Envelope.Code, Hook: hook})
	rr.Fate, rr.Reason = fate, reason
	rec.Request = rr
	if err != nil {
		return nil, "", err
	}
	without := map[string]bool{}
	for _, d := range r.model.digests() {
		without[d] = true
	}
	if err := r.model.update(m, fate); err != nil {
		return nil, "", err
	}
	rec.CandidatesBefore = r.model.digests()
	_ = r.env.RecordModel(r.model.summary())
	return without, fate, nil
}

// resolveTarget runs the logical oracle and sets cc.applied: whether the
// kept candidate is one with the target.
func (r *mdlRun) resolveTarget(rec *cycleRecord, cc *cycleCtx, without map[string]bool, fate, where string) error {
	digest, err := r.verifyModel(where)
	rec.Checks = append(rec.Checks, checkRecord{Name: "logical-model", Passed: err == nil, Detail: errText(err)})
	if err != nil {
		return err
	}
	rec.CandidateAfter = digest
	switch fate {
	case fateApplied:
		cc.applied = true
	case fateAmbiguous:
		cc.applied = !without[digest]
		if without[digest] && len(rec.CandidatesBefore) == 1 {
			// with and without were the same state: the frame's survival
			// is not observable, so nextSequence may be either.
			cc.appliedUnknown = true
		}
	}
	return nil
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// recoverAndCheck restarts, reads s1 before any client call, runs the
// logical oracle and the row's recovery checks.
func (r *mdlRun) recoverAndCheck(rec *cycleRecord, cc *cycleCtx, row matrixRow, s mdlStep, without map[string]bool, fate string) error {
	r.phase(s, "restart")
	if err := r.restart(); err != nil {
		return r.fail(rec, "oporavak bez failpoint-a ne dostiže READY: %v", err)
	}
	r.phase(s, "recovered")
	st, _, err := r.cl.StorageStatus(r.ctx)
	if err != nil {
		return r.fail(rec, "status posle oporavka: %v", err)
	}
	cc.s1 = st
	r.phase(s, "logical-oracle")
	if err := r.resolveTarget(rec, cc, without, fate, fmt.Sprintf("korak %d %s: model posle oporavka", s.Step, row.ID())); err != nil {
		return r.fail(rec, "%v", err)
	}
	r.phase(s, "physical-oracle")
	if cc.after, err = readDirState(r.node.DataDir(), true); err != nil {
		return r.fail(rec, "%v", err)
	}
	r.recordIDs(rec, cc)
	cc.liveTables, cc.tableIDFloor = r.liveTables, r.tableIDFloor
	if err := runChecks(append(slices.Clone(row.repeat), row.recovery...), cc, rec); err != nil {
		return r.fail(rec, "red %s: %v", row.ID(), err)
	}
	r.resetTableFloor(cc.last(), cc.after)
	r.env.OraclePassed(fmt.Sprintf("korak %d %s: fizički oracle", s.Step, row.ID()))
	rec.Result = resultPassed
	return nil
}

// --- CRASH steps ---

func (r *mdlRun) crashStep(s mdlStep) error {
	row := crashRows[s.Hook]
	rec := r.newRecord(s, row.ID())
	if s.Operation == opRestart {
		return r.recoveryStep(s, row, rec)
	}
	r.phase(s, "prepare")
	if err := r.interlude(); err != nil {
		return r.fail(rec, "%v", err)
	}
	cc := &cycleCtx{prefixBytes: s.PrefixBytes}
	var muts []mutation
	var target mutation
	valueCap := mutationValueCap(r.cfg.MemtableMaxBytes, s.AfterHits)
	switch s.Operation {
	case opMutation:
		for i := int64(0); i < s.AfterHits; i++ {
			muts = append(muts, r.drawMutation("", valueCap))
		}
		target = r.drawTarget(s, valueCap)
		if err := r.prepareMutations(append(slices.Clone(muts), target)); err != nil {
			return r.fail(rec, "%v", err)
		}
	case opScan:
		if err := r.prepareMutations(nil); err != nil {
			return r.fail(rec, "%v", err)
		}
	case opRotation:
		if err := r.prepareRotation(); err != nil {
			return r.fail(rec, "%v", err)
		}
		target = r.drawTarget(mdlStep{Mutation: "PUT"}, valueCap)
	case opFlush:
		if err := r.prepareFlush(); err != nil {
			return r.fail(rec, "%v", err)
		}
	case opCompact:
		if err := r.prepareCompaction(); err != nil {
			return r.fail(rec, "%v", err)
		}
	}
	var err error
	if cc.s0, cc.l0, err = r.snapshot(); err != nil {
		return r.fail(rec, "%v", err)
	}

	r.phase(s, "arm")
	token := fmt.Sprintf("mdl002-%03d", s.Step)
	rule := harness.FailpointRule{Name: s.Hook, Action: harness.ActionCrash, AfterHits: harness.Int64(s.AfterHits)}
	reqID := ""
	if s.Hook == failpoint.PrefixFailpoint || s.Operation == opScan {
		reqID, _ = r.c.IDs.Reserve()
		rule.Filters = &harness.FailpointFilters{RequestID: harness.String(reqID)}
	}
	if s.Hook == failpoint.PrefixFailpoint {
		rule.Parameters = &harness.FailpointParameters{PrefixBytes: harness.Int64(s.PrefixBytes)}
	}
	if _, err := r.cl.ArmFailpoint(r.ctx, token, rule); err != nil {
		return r.fail(rec, "aktiviranje failpoint-a: %v", err)
	}

	r.phase(s, "operate")
	var pending *harness.Pending
	switch s.Operation {
	case opMutation, opRotation:
		for _, m := range muts {
			frame, err := r.confirm(m)
			if err != nil {
				return r.fail(rec, "mutacija pre zadatog pogotka (afterHits=%d): %v", s.AfterHits, err)
			}
			cc.confirmed++
			cc.confFrames += frame
		}
		req := mutationRequest(target)
		if reqID != "" {
			req = req.WithRequestID(reqID)
		}
		pending = r.cl.Send(r.ctx, req)
		cc.target = &target
	case opScan:
		pending = r.cl.Send(r.ctx, harness.ScanRequest(scanStart, scanEnd, mdlScanLimit).WithRequestID(reqID))
	case opFlush, opCompact:
		pending = r.cl.Send(r.ctx, maintenanceRequest(s.Operation))
	}
	rec.Confirmed = int(cc.confirmed)

	r.phase(s, "crash")
	wctx, cancel := context.WithTimeout(r.ctx, mdlCrashWait)
	exit, trig, err := harness.WaitCrash(wctx, r.cl, r.node, token)
	cancel()
	res := pending.Wait()
	if err != nil {
		return r.fail(rec, "hook %s nije dokazano dostignut (operacija: %s HTTP %d %s): %v",
			s.Hook, res.Outcome, res.HTTPStatus, res.Envelope.Code, err)
	}
	if trig.Failpoint != s.Hook {
		return r.fail(rec, "token %s je okinuo na %s, a ne na %s", token, trig.Failpoint, s.Hook)
	}
	r.cycle++
	rec.Cycle = r.cycle
	ev := evidenceFromLog(trig, exit, r.cycle, 0)
	rec.Evidence = append(rec.Evidence, ev)
	cc.trigger = &ev
	if res.Index >= 0 {
		r.env.RecordOperation(int64(res.Index))
	}

	r.phase(s, "classify")
	without, fate := map[string]bool{}, ""
	switch s.Operation {
	case opMutation, opRotation:
		if without, fate, err = r.applyTarget(rec, target, res, s.Hook); err != nil {
			return r.fail(rec, "klasifikacija: %v", err)
		}
		cc.targetBytes = targetBytes(s.Hook, &target, s.PrefixBytes)
	default:
		// A read or maintenance changes no candidate (spec §28.3).
		rec.Request = requestRecordOf(res, nil)
		rec.CandidatesBefore = r.model.digests()
	}

	r.phase(s, "stopped-files")
	if cc.f1, err = readDirState(r.node.DataDir(), false); err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := runChecks(row.crash, cc, rec); err != nil {
		return r.fail(rec, "red %s posle pada: %v", row.ID(), err)
	}
	if err := r.recoverAndCheck(rec, cc, row, s, without, fate); err != nil {
		return err
	}
	r.cov.crash(s.Hook, s.Step, 1)
	if s.Hook == failpoint.PrefixFailpoint {
		r.cov.prefixCut(s.PrefixCut, s.Step)
	}
	return nil
}

// recoveryStep crashes recovery-repeats times on a recovery hook through
// a bootstrap rule, then starts without it.
func (r *mdlRun) recoveryStep(s mdlStep, row matrixRow, rec *cycleRecord) error {
	r.phase(s, "prepare")
	if err := r.interlude(); err != nil {
		return r.fail(rec, "%v", err)
	}
	cc := &cycleCtx{prefixBytes: s.PrefixBytes}
	// Unflushed records, so the recovery has a WAL suffix to replay.
	for i, n := 0, 1+r.gen.Rand().IntN(3); i < n; i++ {
		if _, err := r.confirm(r.drawMutation("PUT", 256)); err != nil {
			return r.fail(rec, "%v", err)
		}
	}
	var target mutation
	if s.TornTail {
		target = r.drawTarget(s, -1)
		if err := r.prepareMutations([]mutation{target}); err != nil {
			return r.fail(rec, "%v", err)
		}
	}
	var err error
	if cc.s0, cc.l0, err = r.snapshot(); err != nil {
		return r.fail(rec, "%v", err)
	}

	without, fate := map[string]bool{}, ""
	if s.TornTail {
		// A torn tail first: wal.after-record-prefix CRASH on one PUT.
		r.phase(s, "torn-tail")
		token := fmt.Sprintf("mdl002-%03d-tail", s.Step)
		reqID, _ := r.c.IDs.Reserve()
		rule := harness.FailpointRule{Name: failpoint.PrefixFailpoint, Action: harness.ActionCrash,
			Filters:    &harness.FailpointFilters{RequestID: harness.String(reqID)},
			Parameters: &harness.FailpointParameters{PrefixBytes: harness.Int64(s.PrefixBytes)}}
		if _, err := r.cl.ArmFailpoint(r.ctx, token, rule); err != nil {
			return r.fail(rec, "aktiviranje failpoint-a: %v", err)
		}
		pending := r.cl.Send(r.ctx, mutationRequest(target).WithRequestID(reqID))
		wctx, cancel := context.WithTimeout(r.ctx, mdlCrashWait)
		exit, trig, err := harness.WaitCrash(wctx, r.cl, r.node, token)
		cancel()
		res := pending.Wait()
		if err != nil {
			return r.fail(rec, "nepotpun kraj nije napravljen: %v", err)
		}
		rec.Evidence = append(rec.Evidence, evidenceFromLog(trig, exit, 0, 0))
		if without, fate, err = r.applyTarget(rec, target, res, failpoint.PrefixFailpoint); err != nil {
			return r.fail(rec, "klasifikacija: %v", err)
		}
		cc.target, cc.targetBytes = &target, s.PrefixBytes
	} else {
		r.phase(s, "kill")
		rec.CandidatesBefore = r.model.digests()
		if err := r.killIdle(r.node); err != nil {
			return r.fail(rec, "SIGKILL u mirovanju: %v", err)
		}
	}
	if cc.f1, err = readDirState(r.node.DataDir(), false); err != nil {
		return r.fail(rec, "%v", err)
	}
	if s.TornTail {
		if err := runChecks([]string{chkWALAppendOnly, chkWALBytes}, cc, rec); err != nil {
			return r.fail(rec, "nepotpun kraj: %v", err)
		}
	}

	for i := 1; i <= s.Repeats; i++ {
		r.phase(s, fmt.Sprintf("recovery-crash-%d", i))
		token := fmt.Sprintf("mdl002-%03d-r%d", s.Step, i)
		opts := r.startOpts()
		opts.BootstrapRules = []harness.FailpointRule{{Token: token, Name: s.Hook, Action: harness.ActionCrash,
			AfterHits: harness.Int64(0), MaxTriggers: harness.Int64(1)}}
		if err := r.node.Start(r.ctx, opts); err != nil {
			return r.fail(rec, "start sa bootstrap pravilom: %v", err)
		}
		exit, werr := harness.WaitExitNeverReady(r.ctx, r.cl, r.node)
		cc.neverReady = append(cc.neverReady, werr)
		if werr != nil {
			rec.Checks = append(rec.Checks, checkRecord{Name: chkRecoveryNeverReady, Passed: false, Detail: werr.Error()})
			return r.fail(rec, "prekinuto pokretanje %d: %v", i, werr)
		}
		trig, err := harness.CrashEvidence(r.cl, r.node, exit, token)
		if err != nil {
			return r.fail(rec, "pad %d na %s nije dokazan: %v%s", i, s.Hook, err, stderrTail(r.node))
		}
		if trig.Failpoint != s.Hook {
			return r.fail(rec, "token %s je okinuo na %s, a ne na %s", token, trig.Failpoint, s.Hook)
		}
		r.cycle++
		if rec.Cycle == 0 {
			rec.Cycle = r.cycle
		}
		rec.Evidence = append(rec.Evidence, evidenceFromLog(trig, exit, r.cycle, i))
		d, err := readDirState(r.node.DataDir(), false)
		if err != nil {
			return r.fail(rec, "%v", err)
		}
		cc.repeats = append(cc.repeats, d)
	}
	if err := r.recoverAndCheck(rec, cc, row, s, without, fate); err != nil {
		return err
	}
	for i := 1; i <= s.Repeats; i++ {
		r.cov.crash(s.Hook, s.Step, i)
	}
	return nil
}

// --- IO_ERROR steps ---

func (r *mdlRun) ioStep(s mdlStep) error {
	row := ioRows[s.Hook]
	rec := r.newRecord(s, row.ID())
	r.phase(s, "prepare")
	if err := r.interlude(); err != nil {
		return r.fail(rec, "%v", err)
	}
	cc := &cycleCtx{prefixBytes: s.PrefixBytes}
	var target mutation
	switch s.Operation {
	case opMutation:
		target = r.drawTarget(s, int(max(0, r.cfg.MemtableMaxBytes/4-48)))
		if err := r.prepareMutations([]mutation{target}); err != nil {
			return r.fail(rec, "%v", err)
		}
	case opFlush:
		if err := r.prepareFlush(); err != nil {
			return r.fail(rec, "%v", err)
		}
	case opCompact:
		if err := r.prepareCompaction(); err != nil {
			return r.fail(rec, "%v", err)
		}
	}
	var err error
	if cc.s0, cc.l0, err = r.snapshot(); err != nil {
		return r.fail(rec, "%v", err)
	}

	r.phase(s, "arm")
	token := fmt.Sprintf("mdl002-%03d-io", s.Step)
	rule := harness.FailpointRule{Name: s.Hook, Action: harness.ActionIOError}
	if s.Operation == opMutation {
		reqID, _ := r.c.IDs.Reserve()
		rule.Filters = &harness.FailpointFilters{RequestID: harness.String(reqID)}
		if s.Hook == failpoint.PrefixFailpoint {
			rule.Parameters = &harness.FailpointParameters{PrefixBytes: harness.Int64(s.PrefixBytes)}
		}
		if _, err := r.cl.ArmFailpoint(r.ctx, token, rule); err != nil {
			return r.fail(rec, "aktiviranje failpoint-a: %v", err)
		}
		return r.ioMutation(s, row, rec, cc, token, reqID, target)
	}
	if _, err := r.cl.ArmFailpoint(r.ctx, token, rule); err != nil {
		return r.fail(rec, "aktiviranje failpoint-a: %v", err)
	}
	return r.ioMaintenance(s, row, rec, cc, token)
}

// ioEvidence reads the token status: the failure must come from this
// token's single activation.
func (r *mdlRun) ioEvidence(rec *cycleRecord, cc *cycleCtx, token string) error {
	ctx, cancel := context.WithTimeout(r.ctx, mdlStatusWait)
	defer cancel()
	st, err := harness.WaitToken(ctx, r.cl, r.node, token)
	if err != nil {
		return err
	}
	if st.TriggerCount != 1 {
		return fmt.Errorf("token %s: triggerCount %d, očekivano 1", token, st.TriggerCount)
	}
	ev := evidenceFromStatus(st)
	rec.Evidence = append(rec.Evidence, ev)
	cc.trigger = &ev
	return nil
}

// immediate records one check of the immediate column.
func immediate(rec *cycleRecord, name string, err error) error {
	rec.Checks = append(rec.Checks, checkRecord{Name: name, Passed: err == nil, Detail: errText(err)})
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

// waitSettled waits until the lifecycle leaves RECOVERING (or stays
// READY) and returns the status; used where FAILED is expected, so a
// node that answers READY fails at once instead of at a deadline.
func (r *mdlRun) waitSettled(p *harness.ChildProcess, cl *harness.Client) (*harness.StorageStatus, error) {
	ctx, cancel := context.WithTimeout(r.ctx, mdlStatusWait)
	defer cancel()
	return harness.WaitStatus(ctx, cl, p, "lifecycle-settled", func(st *harness.StorageStatus) (bool, string) {
		return st.Lifecycle != harness.LifecycleRecovering, "lifecycle " + st.Lifecycle
	})
}

// expectFailed requires an explicit FAILED: the process alive, ready 503,
// lifecycle FAILED and lastFatalError set (spec §21.4, §22).
func (r *mdlRun) expectFailed(p *harness.ChildProcess, cl *harness.Client) (*harness.StorageStatus, error) {
	st, err := r.waitSettled(p, cl)
	if err != nil {
		return st, fmt.Errorf("%w%s", err, stderrTail(p))
	}
	if st.Lifecycle != harness.LifecycleFailed {
		return st, fmt.Errorf("lifecycle %s umesto FAILED (zdravo umanjeno stanje je zabranjeno)", st.Lifecycle)
	}
	ctx, cancel := context.WithTimeout(r.ctx, mdlStatusWait)
	defer cancel()
	st, err = harness.WaitFailed(ctx, cl, p)
	if err != nil {
		return st, err
	}
	if st.LastFatalError == nil || st.LastFatalError.Code == "" {
		return st, errors.New("FAILED bez lastFatalError.code")
	}
	return st, nil
}

func (r *mdlRun) ioMutation(s mdlStep, row matrixRow, rec *cycleRecord, cc *cycleCtx, token, reqID string, target mutation) error {
	r.phase(s, "operate")
	res := r.cl.Call(r.ctx, mutationRequest(target).WithRequestID(reqID))
	cc.target = &target
	if res.Index >= 0 {
		r.env.RecordOperation(int64(res.Index))
	}
	r.phase(s, "immediate")
	if err := immediate(rec, "io-mutation-500", res.Expect(http.StatusInternalServerError, "STORAGE_IO")); err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := immediate(rec, "io-evidence", r.ioEvidence(rec, cc, token)); err != nil {
		return r.fail(rec, "%v", err)
	}
	without, fate, err := r.applyTarget(rec, target, res, s.Hook)
	if err != nil {
		return r.fail(rec, "klasifikacija: %v", err)
	}
	st, err := r.expectFailed(r.node, r.cl)
	if err := immediate(rec, "io-write-path-failed", err); err != nil {
		return r.fail(rec, "%v", err)
	}
	rec.IDs.FatalCode = st.LastFatalError.Code
	// FAILED rejects every public request with 503 (team choice, CLAUDE.md
	// §11); a probe mutation is classified ABSENT and changes no candidate.
	probe := r.drawMutation("PUT", 16)
	pres := r.cl.Call(r.ctx, mutationRequest(probe))
	if err := immediate(rec, "io-failed-rejects-mutation", pres.Expect(http.StatusServiceUnavailable, "NODE_NOT_READY")); err != nil {
		return r.fail(rec, "%v", err)
	}
	if f, _, err := classifyMutation(clientObs{Outcome: pres.Outcome, HTTPStatus: pres.HTTPStatus, Code: pres.Envelope.Code}); err != nil || f != fateAbsent {
		return r.fail(rec, "probna mutacija posle FAILED: %s %v", f, err)
	}
	gres := r.cl.Get(r.ctx, target.Key)
	if err := immediate(rec, "io-target-not-visible", gres.Expect(http.StatusServiceUnavailable, "NODE_NOT_READY")); err != nil {
		return r.fail(rec, "%v", err)
	}
	r.phase(s, "stop")
	if err := r.killIdle(r.node); err != nil {
		return r.fail(rec, "%v", err)
	}
	if cc.f1, err = readDirState(r.node.DataDir(), false); err != nil {
		return r.fail(rec, "%v", err)
	}
	cc.targetBytes = targetBytes(s.Hook, &target, s.PrefixBytes)
	if err := runChecks(row.crash, cc, rec); err != nil {
		return r.fail(rec, "red %s posle greške: %v", row.ID(), err)
	}
	if err := r.recoverAndCheck(rec, cc, row, s, without, fate); err != nil {
		return err
	}
	r.cov.ioError(s.Hook, s.Step)
	return nil
}

func (r *mdlRun) ioMaintenance(s mdlStep, row matrixRow, rec *cycleRecord, cc *cycleCtx, token string) error {
	r.phase(s, "operate")
	res := r.maintenance(s.Operation)
	rec.Request = requestRecordOf(res, nil)
	rec.CandidatesBefore = r.model.digests()
	r.phase(s, "immediate")
	if err := immediate(rec, "io-maintenance-500", res.Expect(http.StatusInternalServerError, "STORAGE_IO")); err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := immediate(rec, "io-evidence", r.ioEvidence(rec, cc, token)); err != nil {
		return r.fail(rec, "%v", err)
	}
	var err error
	if s.Hook == "manifest.after-rename.before-directory-sync" {
		st, err := r.expectFailed(r.node, r.cl)
		if err := immediate(rec, "io-failed-restart-required", err); err != nil {
			return r.fail(rec, "%v", err)
		}
		rec.IDs.FatalCode = st.LastFatalError.Code
		r.phase(s, "stop")
		if err := r.killIdle(r.node); err != nil {
			return r.fail(rec, "%v", err)
		}
		if cc.f1, err = readDirState(r.node.DataDir(), false); err != nil {
			return r.fail(rec, "%v", err)
		}
		if err := runChecks(row.crash, cc, rec); err != nil {
			return r.fail(rec, "red %s posle greške: %v", row.ID(), err)
		}
		if err := r.recoverAndCheck(rec, cc, row, s, nil, ""); err != nil {
			return err
		}
		r.phase(s, "retry")
		retry := r.maintenance(s.Operation)
		if err := immediate(rec, "io-retry-after-restart", retry.Expect(http.StatusOK, "")); err != nil {
			return r.fail(rec, "%v", err)
		}
		if _, err := r.verifyModel(fmt.Sprintf("korak %d %s: model posle ponovnog pokušaja", s.Step, row.ID())); err != nil {
			return r.fail(rec, "%v", err)
		}
		r.cov.ioError(s.Hook, s.Step)
		return nil
	}

	// The pre-rename mappings: the attempt fails, the node stays READY and
	// the old manifest stays authoritative (team default, CLAUDE.md §11).
	st, _, err := r.cl.StorageStatus(r.ctx)
	if err == nil && st.Lifecycle != harness.LifecycleReady {
		err = fmt.Errorf("lifecycle %s posle neuspelog održavanja, polazna vrednost tima je READY", st.Lifecycle)
	}
	if err := immediate(rec, "io-stays-ready", err); err != nil {
		return r.fail(rec, "%v", err)
	}
	if st.Manifest == nil || st.Manifest.ManifestGeneration != cc.s0.Manifest.ManifestGeneration {
		return r.fail(rec, "io-no-publish: generacija manifesta se promenila posle neuspelog održavanja")
	}
	rec.Checks = append(rec.Checks, checkRecord{Name: "io-no-publish", Passed: true})
	// The directory right after the failure (the node is idle).
	if cc.f1, err = readDirState(r.node.DataDir(), true); err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := runChecks(row.crash, cc, rec); err != nil {
		return r.fail(rec, "red %s posle greške: %v", row.ID(), err)
	}

	r.phase(s, "retry")
	retry := r.maintenance(s.Operation)
	if err := immediate(rec, "io-retry-succeeds", retry.Expect(http.StatusOK, "")); err != nil {
		return r.fail(rec, "%v", err)
	}
	after, err := r.waitIdle()
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := immediate(rec, "io-retry-fresh-ids", retryFreshIDs(cc.f1, after)); err != nil {
		return r.fail(rec, "%v", err)
	}
	if _, err := r.verifyModel(fmt.Sprintf("korak %d %s: model posle ponovnog pokušaja", s.Step, row.ID())); err != nil {
		return r.fail(rec, "%v", err)
	}
	r.phase(s, "stop")
	if cc.s0, err = r.waitIdle(); err != nil { // nextSequence and the files from here on
		return r.fail(rec, "%v", err)
	}
	if err := r.killIdle(r.node); err != nil {
		return r.fail(rec, "%v", err)
	}
	if cc.stopped, err = readDirState(r.node.DataDir(), false); err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := r.recoverAndCheck(rec, cc, row, s, nil, ""); err != nil {
		return err
	}
	r.cov.ioError(s.Hook, s.Step)
	return nil
}

// retryFreshIDs requires that the tables the retry (or the engine's own
// repeat) published use IDs no file on disk had after the failure: a
// retry gets a new tableId, never the abandoned one (spec §19.2, §20.4,
// FLS-005; CLAUDE.md §11). The failed attempt reserved an ID of at least
// the manifest's nextTableId (§18.3, CLAUDE.md §10-E3) even when it left
// no file behind, so every newly published ID must also be above it.
func retryFreshIDs(failed *dirState, st *harness.StorageStatus) error {
	old := map[int64]bool{}
	var reserved int64 // the lowest ID the failed attempt may have taken
	if failed.Manifest != nil {
		for _, id := range failed.Manifest.tableIDs() {
			old[id] = true
		}
		reserved = failed.Manifest.NextTableID
	}
	onDisk := map[int64]bool{}
	for id := range failed.sstFiles() {
		onDisk[id] = true
	}
	for _, id := range failed.tmpTableIDs() {
		onDisk[id] = true
	}
	published := 0
	for _, t := range st.SSTables {
		if old[t.TableID] {
			continue
		}
		published++
		if onDisk[t.TableID] {
			return fmt.Errorf("ponovni pokušaj je objavio tabelu %d, čiji fajl je ostao od neuspelog pokušaja", t.TableID)
		}
		if t.TableID <= reserved {
			return fmt.Errorf("ponovni pokušaj je objavio tabelu %d, a neuspeli pokušaj je rezervisao ID od %d (nextTableId manifesta) naviše", t.TableID, reserved)
		}
	}
	if published == 0 {
		return errors.New("ponovni pokušaj nije objavio novu tabelu")
	}
	return nil
}

// --- corruption and startup guards ---

// corruptionCodes are the categories each damage may report (spec §29.2
// WAL-003, §29.4 SST-006; CLAUDE.md §10-G13). One changed byte of the
// 24-byte segment header always gives CHECKSUM, because the header CRC is
// checked first (FORMAT.md "Zaglavlje segmenta"). The SSTable header
// (magic, format version, §17.2) has no category in §29.4; the team's name
// is HEADER (FORMAT.md "SSTable", "Redosled provera pri otvaranju").
var corruptionCodes = map[string][]string{
	corruptWALRecord:  {"CHECKSUM", "WAL_FRAME", "WAL_LENGTH_GUARD"},
	corruptWALHeader:  {"CHECKSUM"},
	corruptManifest:   {"MANIFEST_INVALID"},
	corruptSSTMissing: {"REFERENCED_FILE_MISSING"},
	corruptSSTRegion:  {"HEADER", "DATA_BLOCK", "INDEX", "BLOOM", "FOOTER", "TRUNCATED_REGION", "MANIFEST_TABLE_MISMATCH"},
}

// guardCodes are the categories each startup guard over a clone must
// report (DESIGN.md "Oporavak i politika oštećenja", CLAUDE.md §10-G13):
// the clone always has a manifest and WAL segments, so a missing node.json
// or a missing manifest is an incomplete non-empty volume (§14.2).
var guardCodes = map[string][]string{
	guardNoNodeJSON:  {"LAYOUT_INCOMPLETE"},
	guardBadNodeJSON: {"NODE_IDENTITY"},
	guardOtherNodeID: {"NODE_IDENTITY"},
	guardNoManifest:  {"LAYOUT_INCOMPLETE"},
}

// lockHeldEvent is the log event of a second process that finds LOCK held
// (CLAUDE.md §11, §10-G12; DESIGN.md "Oporavak i politika oštećenja").
const lockHeldEvent = "engine.lock.held"

// damageAndGuards runs the corruption iterations and the startup guards
// over clones of the stopped campaign directory, then restores the source
// and runs the LOCK guard against it.
func (r *mdlRun) damageAndGuards() error {
	src := mdlStep{Step: len(r.plan.Steps), Kind: "SOURCE"}
	r.phase(src, "prepare")
	st, err := r.waitIdle() // also guarantees manifest and activeMemtable in the status
	if err != nil {
		return Fail(r.env.Progress().Phase, "%v", err)
	}
	if st.Manifest.SSTableCount == 0 {
		if err := r.prepareFlush(); err != nil {
			return Fail(r.env.Progress().Phase, "%v", err)
		}
		if _, _, err := r.cl.Flush(r.ctx, 0); err != nil {
			return Fail(r.env.Progress().Phase, "flush izvora: %v", err)
		}
	}
	// Complete WAL records after the published state.
	for i := 0; i < 2; i++ {
		if _, err := r.confirm(r.drawMutation("PUT", 128)); err != nil {
			return Fail(r.env.Progress().Phase, "%v", err)
		}
	}
	if st, err = r.waitIdle(); err != nil {
		return Fail(r.env.Progress().Phase, "%v", err)
	}
	if err := r.killIdle(r.node); err != nil {
		return Fail(r.env.Progress().Phase, "%v", err)
	}
	source, err := readDirState(r.node.DataDir(), false)
	if err != nil {
		return Fail(r.env.Progress().Phase, "%v", err)
	}
	walID, ok := segmentWithRecords(st, source)
	if !ok || source.Manifest == nil || len(source.Manifest.Tables) == 0 {
		return Fail(r.env.Progress().Phase, "izvor nema WAL segment sa zapisima i referenciranu SSTable")
	}

	for _, s := range r.plan.Steps {
		if s.Kind != stepCorruption {
			continue
		}
		if err := r.corruption(s, source, walID); err != nil {
			return err
		}
	}
	for _, s := range r.plan.Steps {
		if s.Kind == stepGuard && s.Guard != guardSecondProcess {
			if err := r.guard(s); err != nil {
				return err
			}
		}
	}
	// Restore the healthy source only after every FAILED was observed.
	r.phase(src, "restore")
	if err := r.restart(); err != nil {
		return Fail(r.env.Progress().Phase, "zdrav izvor ne dostiže READY posle iteracija oštećenja: %v", err)
	}
	running, err := readDirState(r.node.DataDir(), true)
	if err != nil {
		return Fail(r.env.Progress().Phase, "%v", err)
	}
	r.resetTableFloor(source, running)
	if _, err := r.verifyModel("zdrav izvor posle iteracija oštećenja"); err != nil {
		return Fail(r.env.Progress().Phase, "%v", err)
	}
	for _, s := range r.plan.Steps {
		if s.Kind == stepGuard && s.Guard == guardSecondProcess {
			if err := r.lockGuard(s); err != nil {
				return err
			}
		}
	}
	return nil
}

// segmentWithRecords returns the newest WAL segment with records.
func segmentWithRecords(st *harness.StorageStatus, d *dirState) (int64, bool) {
	var best int64
	for _, w := range st.WALSegments {
		if w.MaxSequence != nil && w.SegmentID > best {
			if f, ok := d.walSegments()[w.SegmentID]; ok && f.Size > walSegmentHeaderBytes {
				best = w.SegmentID
			}
		}
	}
	return best, best > 0
}

// clone makes a subcase with a copy of the stopped campaign directory.
func (r *mdlRun) clone(name string) (*harness.Subcase, error) {
	sub, err := r.c.Subcase(name)
	if err != nil {
		return nil, err
	}
	return sub, sub.CloneDataFrom(r.sub)
}

func (r *mdlRun) corruption(s mdlStep, source *dirState, walID int64) error {
	rec := r.newRecord(s, "CORRUPTION:"+s.Corruption)
	r.phase(s, "edit")
	sub, err := r.clone("corrupt-" + s.Corruption)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	g := r.gen.Rand()
	mask := byte(1 + g.IntN(255))
	pickTable := func() string {
		t := source.Manifest.Tables[g.IntN(len(source.Manifest.Tables))]
		return dirSST + "/" + t.File
	}
	var edit harness.FileEdit
	switch s.Corruption {
	case corruptWALRecord:
		rel := walRel(walID)
		size := source.Files[rel].Size
		off := r.cfg.WALCorruptOffset
		if off < 0 {
			off = walSegmentHeaderBytes + g.Int64N(size-walSegmentHeaderBytes)
		} else if off < walSegmentHeaderBytes || off >= size {
			return r.fail(rec, "wal-corrupt-offset %d nije u zapisima %s (%d..%d)", off, rel, walSegmentHeaderBytes, size-1)
		}
		edit, err = sub.FlipByte(rel, off, mask)
	case corruptWALHeader:
		edit, err = sub.FlipByte(walRel(walID), g.Int64N(walSegmentHeaderBytes), mask)
	case corruptManifest:
		if g.IntN(2) == 0 {
			edit, err = sub.TruncateFile(pathManifest, source.Files[pathManifest].Size/2)
		} else {
			edit, err = sub.PatchByte(pathManifest, 0, 'x')
		}
	case corruptSSTMissing:
		edit, err = sub.RemoveFile(pickTable())
	case corruptSSTRegion:
		rel := pickTable()
		size := source.Files[rel].Size
		switch {
		case r.cfg.SSTTruncateTo >= 0:
			if err := checkSSTTruncateTo(r.cfg.SSTTruncateTo, rel, size); err != nil {
				return r.fail(rec, "%v", err)
			}
			edit, err = sub.TruncateFile(rel, r.cfg.SSTTruncateTo)
		case r.cfg.SSTCorruptOffset >= 0:
			edit, err = sub.FlipByte(rel, r.cfg.SSTCorruptOffset, mask)
		default:
			edit, err = sub.FlipByte(rel, g.Int64N(size), mask)
		}
	}
	if err != nil {
		return r.fail(rec, "izmena %s: %v", s.Corruption, err)
	}
	rec.Checks = append(rec.Checks, checkRecord{Name: "edit", Passed: true,
		Detail: fmt.Sprintf("%s %s offset %d, dužina %d → %d", edit.Edit, edit.File, edit.Offset, edit.LengthBefore, edit.LengthAfter)})
	return r.expectFailedClone(s, rec, sub, harness.StartOptions{TestMode: true, MemtableMaxBytes: r.cfg.MemtableMaxBytes},
		corruptionCodes[s.Corruption], func() { r.cov.corruption(s.Corruption, s.Step) })
}

// checkSSTTruncateTo requires that the staff length (§30) actually cuts
// into the chosen table: a length at or past its size leaves it whole or
// extends it, and a healthy READY would then look like an engine defect.
func checkSSTTruncateTo(length int64, rel string, size int64) error {
	if length < 0 || length >= size {
		return fmt.Errorf("sst-truncate-to %d nije unutar %s (0..%d)", length, rel, size-1)
	}
	return nil
}

// expectFailedClone starts a node over a damaged clone and requires an
// explicit FAILED with an allowed category and an unchanged directory
// (nothing created, nothing removed, no silent repair).
func (r *mdlRun) expectFailedClone(s mdlStep, rec *cycleRecord, sub *harness.Subcase, opts harness.StartOptions, codes []string, covered func()) error {
	before, err := readDirState(sub.DataDir, false)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	r.phase(s, "start")
	node, err := r.c.NewNode(sub, "node", "")
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	cl := r.c.NewClient(sub, node)
	if err := node.Start(r.ctx, opts); err != nil {
		return r.fail(rec, "%v", err)
	}
	st, err := r.expectFailed(node, cl)
	if err := immediate(rec, "explicit-failed", err); err != nil {
		return r.fail(rec, "%v", err)
	}
	rec.IDs.FatalCode = st.LastFatalError.Code
	if !slices.Contains(codes, st.LastFatalError.Code) {
		return r.fail(rec, "kategorija %q nije jedna od %v (lastFatalError: %s)", st.LastFatalError.Code, codes, st.LastFatalError.Message)
	}
	rec.Checks = append(rec.Checks, checkRecord{Name: "fatal-category", Passed: true, Detail: st.LastFatalError.Code})
	r.phase(s, "files")
	if err := r.killIdle(node); err != nil {
		return r.fail(rec, "%v", err)
	}
	after, err := readDirState(sub.DataDir, false)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := immediate(rec, "failed-changes-nothing", sameFiles(before, after)); err != nil {
		return r.fail(rec, "%v", err)
	}
	rec.Result = resultPassed
	covered()
	r.env.OraclePassed(fmt.Sprintf("korak %d %s%s: izričit FAILED", s.Step, s.Corruption, s.Guard))
	return nil
}

// guard runs one startup-guard subcase over a clone or fresh directories.
func (r *mdlRun) guard(s mdlStep) error {
	rec := r.newRecord(s, "GUARD:"+s.Guard)
	r.phase(s, "prepare")
	opts := harness.StartOptions{TestMode: true, MemtableMaxBytes: r.cfg.MemtableMaxBytes}
	if s.Guard == guardDirsOnly {
		return r.dirsOnlyGuard(s, rec, opts)
	}
	sub, err := r.clone("guard-" + s.Guard)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	switch s.Guard {
	case guardNoNodeJSON:
		_, err = sub.RemoveFile(pathNodeJSON)
	case guardBadNodeJSON:
		_, err = sub.PatchByte(pathNodeJSON, 0, 'x')
	case guardOtherNodeID:
		opts.NodeID = "mdl002-other-node"
	case guardNoManifest:
		_, err = sub.RemoveFile(pathManifest)
	}
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	return r.expectFailedClone(s, rec, sub, opts, guardCodes[s.Guard], func() { r.cov.guard(s.Guard, s.Step) })
}

// dirsOnlyGuard: directories without node.json are not a non-empty volume
// and must initialize (spec §14.2, the first allowed partial state).
func (r *mdlRun) dirsOnlyGuard(s mdlStep, rec *cycleRecord, opts harness.StartOptions) error {
	sub, err := r.c.Subcase("guard-" + s.Guard)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	for _, d := range []string{"lsm", dirWAL, dirSST, dirTmp} {
		if _, err := sub.MakeDir(d); err != nil {
			return r.fail(rec, "%v", err)
		}
	}
	node, err := r.c.NewNode(sub, "node", "")
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	cl := r.c.NewClient(sub, node)
	r.phase(s, "start")
	if err := r.startReady(node, cl, opts); err != nil {
		return r.fail(rec, "samo direktorijumi, bez node.json: inicijalizacija ne dostiže READY: %v", err)
	}
	st, _, err := cl.StorageStatus(r.ctx)
	if err == nil && (st.Manifest == nil || st.Manifest.ManifestGeneration != 0 || st.NextSequence == nil || *st.NextSequence != 1) {
		err = fmt.Errorf("posle inicijalizacije status nije početni (§14.2): manifest %+v, nextSequence %v", st.Manifest, st.NextSequence)
	}
	if err := immediate(rec, "initialized", err); err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := r.killIdle(node); err != nil {
		return r.fail(rec, "%v", err)
	}
	d, err := readDirState(sub.DataDir, false)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	var missing []string
	for _, p := range []string{pathNodeJSON, pathManifest} {
		if _, ok := d.Files[p]; !ok {
			missing = append(missing, p)
		}
	}
	if len(d.walSegments()) != 1 {
		missing = append(missing, "tačno jedan WAL segment")
	}
	if err := immediate(rec, "initialized-files", joinMissing(missing)); err != nil {
		return r.fail(rec, "%v", err)
	}
	rec.Result = resultPassed
	r.cov.guard(s.Guard, s.Step)
	return nil
}

func joinMissing(missing []string) error {
	if len(missing) == 0 {
		return nil
	}
	return errors.New("nedostaje: " + strings.Join(missing, ", "))
}

// lockGuard starts a second process with its own ports over the running
// campaign directory: it must fail on LOCK (exit ≠ 0 and the log event
// lockHeldEvent), and the first must stay READY with every file unchanged.
func (r *mdlRun) lockGuard(s mdlStep) error {
	rec := r.newRecord(s, "GUARD:"+s.Guard)
	r.phase(s, "prepare")
	if _, err := r.waitIdle(); err != nil {
		return r.fail(rec, "%v", err)
	}
	before, err := readDirState(r.node.DataDir(), true)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	r.phase(s, "second-process")
	second, err := r.c.NewNode(r.sub, "second", r.sub.DataDir)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := second.Start(r.ctx, r.startOpts()); err != nil {
		return r.fail(rec, "%v", err)
	}
	exit, err := harness.WaitExit(r.ctx, second)
	if err == nil && (exit.Kind != harness.ExitKindStatus || exit.Code == 0) {
		err = fmt.Errorf("drugi proces: %s, očekivan izlaz sa kodom ≠ 0", exit)
	}
	if err := immediate(rec, "second-exits-nonzero", err); err != nil {
		return r.fail(rec, "%v", err)
	}
	events, err := harness.LogEvents(second.StdoutPath(exit.Start))
	if err == nil && !slices.Contains(events, lockHeldEvent) {
		err = fmt.Errorf("log drugog procesa nema događaj %s (događaji: %v)", lockHeldEvent, events)
	}
	if err := immediate(rec, "second-logs-lock", err); err != nil {
		return r.fail(rec, "%v", err)
	}
	r.phase(s, "first-unchanged")
	st, err := r.waitIdle()
	if err == nil && !r.node.Running() {
		err = errors.New("prvi proces je završio")
	}
	if err := immediate(rec, "first-stays-ready", err); err != nil {
		return r.fail(rec, "%v", err)
	}
	_ = st
	after, err := readDirState(r.node.DataDir(), true)
	if err != nil {
		return r.fail(rec, "%v", err)
	}
	if err := immediate(rec, "files-unchanged", sameFiles(before, after)); err != nil {
		return r.fail(rec, "%v", err)
	}
	if _, err := r.verifyModel("prvi vlasnik posle odbijenog drugog procesa"); err != nil {
		return r.fail(rec, "%v", err)
	}
	rec.Result = resultPassed
	r.cov.guard(s.Guard, s.Step)
	return nil
}
