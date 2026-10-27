// Owner: Boki.
//
// wal008.go is CP1-WAL-008, repeated crashes during recovery (spec §29.2).
//
// 1 Initial state: an empty volume, one node started without rules.
// 2 Operations: base-mutations confirmed PUT/DELETE (binary values, an empty
//   value, an overwrite, a DELETE of an existing and of a missing key); one
//   more PUT cut by wal.after-record-prefix; the stopped volume is cloned
//   twice before any recovery: "control" recovers once without a crash,
//   "test" is started once per hook of hook-order (plus last-hook-repeats
//   more times on the last one), then once without rules.
// 3 Failpoint: wal.after-record-prefix CRASH with prefixBytes (API rule,
//   filtered by the PUT's request ID); bootstrap CRASH rules on
//   recovery.after-manifest-load, recovery.after-wal-tail-truncate and
//   recovery.after-wal-replay.before-ready (spec §26.3). torn-tail=false
//   replaces the torn PUT with a SIGKILL while idle.
// 4 Client outcome per mutation: every base mutation answered 200, so it is
//   present; the torn PUT stopped on a hook before its whole frame was
//   written, so it is absent (CLAUDE.md §10-K3).
// 5 Logical model after restart: the test copy gives exactly the GET and
//   SCAN results of the control copy, and both equal the independent model
//   (an empty value is 200 "", a deleted or missing key 404).
// 6 Files and lifecycle: no interrupted start ever answers ready 200; the
//   torn segment is cut once, exactly to the start of the torn frame, and
//   then stays byte-identical; no WAL file ever grows; the set of valid WAL
//   records never changes, so replay appends nothing; the final start has
//   walAppendAttempts 0, the control's walRecordsReplayed and nextSequence,
//   one truncation in total, exactly one ACTIVE segment (a new ID) and
//   READY, and that segment takes a new mutation.
// 7 Invariants: I6 (recovery is idempotent), I1 (confirmed means durable),
//   I9 (READY only after every step). Not proved: durability across an OS
//   crash (SIGKILL keeps the page cache, CLAUDE.md §10-K13), identical file
//   lists (spec: extra gaps and empty files are allowed), and anything
//   about a hook after step 11 of recovery (spec §21.1).

package scenarios

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/test/harness"
)

// wal008Hooks maps the short names of hook-order to the recovery hooks.
var wal008Hooks = map[string]string{
	"manifest-load": "recovery.after-manifest-load",
	"tail-truncate": "recovery.after-wal-tail-truncate",
	"replay":        "recovery.after-wal-replay.before-ready",
}

var wal008Params = []ParamSpec{
	{Name: "hook-order", Kind: StringParam, Default: "manifest-load,tail-truncate,replay",
		Help: "redosled bootstrap CRASH hook-ova, zarezom odvojena imena manifest-load, tail-truncate, replay (1..8; varijacija WAL-008)"},
	{Name: "last-hook-repeats", Kind: IntParam, Default: "1", Min: 0, Max: 8,
		Help: "dodatni padovi na poslednjem hook-u (§30 broj ponovljenih padova)"},
	{Name: "torn-tail", Kind: StringParam, Default: "true", Choices: []string{"true", "false"},
		Help: "nepotpun završni okvir preko wal.after-record-prefix ili SIGKILL u mirovanju (varijacija WAL-008)"},
	{Name: "base-mutations", Kind: IntParam, Default: "8", Min: 6, Max: 200,
		Help: "broj potvrđenih osnovnih mutacija (§30 broj operacija, broj WAL ulaza)"},
	{Name: "prefix-bytes", Kind: IntParam, Default: "20", Min: 1, Max: 262144,
		Help: "presek nepotpunog okvira; manje od 8 seče zaštićeno zaglavlje (§30 mesto preseka)"},
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "1048576", Min: 1024, Max: 1 << 30,
		Help: "prag MemTable (§30)"},
}

const (
	wal008Prefix   = "wal008-"
	wal008TornKey  = wal008Prefix + "torn"
	wal008ScanEnd  = "wal008~" // above every key with the prefix
	wal008MaxHooks = 8
)

// parseHookOrder returns the recovery hooks of order followed by repeats
// more copies of its last hook.
func parseHookOrder(order string, repeats int64) ([]string, error) {
	parts := strings.Split(order, ",")
	if len(parts) > wal008MaxHooks {
		return nil, fmt.Errorf("hook-order ima %d hook-ova, najviše %d", len(parts), wal008MaxHooks)
	}
	hooks := make([]string, 0, len(parts)+int(repeats))
	for _, p := range parts {
		hook, ok := wal008Hooks[strings.TrimSpace(p)]
		if !ok {
			return nil, fmt.Errorf("hook-order: nepoznat hook %q (manifest-load, tail-truncate, replay)", p)
		}
		hooks = append(hooks, hook)
	}
	for i := int64(0); i < repeats; i++ {
		hooks = append(hooks, hooks[len(hooks)-1])
	}
	return hooks, nil
}

// walInspect is the part of "dlsm inspect wal" output the oracle reads
// (spec §25; cmd/dlsm/inspect_wal.go, Paja).
type walInspect struct {
	Segments []walInspectSegment `json:"segments"`
}

type walInspectSegment struct {
	SegmentID   int64  `json:"segmentId"`
	Status      string `json:"status"`
	FileSize    int64  `json:"fileSize"`
	RecordCount int    `json:"recordCount"`
	ValidEnd    int64  `json:"validEnd"`
	TornTail    *struct {
		FrameOffset int64 `json:"frameOffset"`
		EOF         int64 `json:"eof"`
	} `json:"tornTail"`
	Corruption *struct {
		Offset   int64  `json:"offset"`
		Category string `json:"category"`
		Reason   string `json:"reason"`
	} `json:"corruption"`
	Records []walInspectRecord `json:"records"`
}

type walInspectRecord struct {
	MutationSequence int64  `json:"mutationSequence"`
	Kind             string `json:"kind"`
	Tombstone        bool   `json:"tombstone"`
	Key              string `json:"key"`
	ValueLength      int    `json:"valueLength"`
}

// records returns every valid record of every segment, ordered by sequence.
func (w *walInspect) records() []walInspectRecord {
	var out []walInspectRecord
	for _, s := range w.Segments {
		out = append(out, s.Records...)
	}
	slices.SortFunc(out, func(a, b walInspectRecord) int { return cmp.Compare(a.MutationSequence, b.MutationSequence) })
	return out
}

// walTail is the segment with the torn final frame and where it was cut.
type walTail struct {
	Rel      string
	ValidEnd int64
}

func tailRel(t *walTail) string {
	if t == nil {
		return ""
	}
	return t.Rel
}

// checkWALCrashStates is the physical oracle over the listing s0 of the
// crashed volume and the listings after each interrupted start. A WAL
// segment of s0 only ever keeps a byte prefix of itself and never grows;
// only tail.Rel may shrink, and only to tail.ValidEnd; once cut it stays
// identical (the prefix rule then pins its bytes); a segment in protected
// (records above flushedThroughSequence) never disappears; a segment that
// disappeared never comes back; a new segment never holds more than its
// header. It returns the number (from 1) of the first state with the cut
// (or with the torn segment gone), or 0 when no state has it.
func checkWALCrashStates(s0 *dirState, tail *walTail, protected map[string]bool, states []*dirState) (int, error) {
	cut := 0
	prev := s0
	for i, cur := range states {
		n := i + 1
		for rel, f := range cur.Files {
			if _, ok := walSegmentID(rel); !ok {
				continue
			}
			orig, inS0 := s0.Files[rel]
			before, inPrev := prev.Files[rel]
			if inPrev && f.Size > before.Size {
				return cut, fmt.Errorf("stanje %d: %s je narastao %d → %d B", n, rel, before.Size, f.Size)
			}
			if !inS0 {
				if f.Size > walSegmentHeaderBytes {
					return cut, fmt.Errorf("stanje %d: nov segment %s ima %d B, više od zaglavlja", n, rel, f.Size)
				}
				continue
			}
			if !inPrev {
				return cut, fmt.Errorf("stanje %d: uklonjen segment %s je ponovo nastao", n, rel)
			}
			ok, err := isPrefix(orig, f)
			if err != nil {
				return cut, err
			}
			if !ok {
				return cut, fmt.Errorf("stanje %d: %s nije prefiks svog sadržaja posle pada", n, rel)
			}
			switch {
			case f.Size == orig.Size:
			case tail != nil && rel == tail.Rel && f.Size == tail.ValidEnd:
				if cut == 0 {
					cut = n
				}
			case tail != nil && rel == tail.Rel:
				return cut, fmt.Errorf("stanje %d: %s odsečen na %d B, a nepotpun okvir počinje na %d", n, rel, f.Size, tail.ValidEnd)
			default:
				return cut, fmt.Errorf("stanje %d: %s skraćen %d → %d B, a nema nepotpun kraj", n, rel, orig.Size, f.Size)
			}
		}
		for rel := range protected {
			if _, ok := cur.Files[rel]; !ok {
				return cut, fmt.Errorf("stanje %d: segment %s sa nepokrivenim zapisima je uklonjen", n, rel)
			}
		}
		// A torn segment that held no uncovered record may be removed by
		// step 13; step 9 cut it before (spec §21.1), so it counts as cut.
		if _, ok := cur.Files[tailRel(tail)]; tail != nil && !ok && cut == 0 {
			cut = n
		}
		prev = cur
	}
	return cut, nil
}

// wal008View is what GET over every touched key and one SCAN show.
type wal008View struct {
	Present map[string][]byte `json:"present"`
	Absent  []string          `json:"absent"`
	Scan    []harness.Item    `json:"scan"`
}

// equal describes the first difference between v and w, or returns nil.
func (v *wal008View) equal(w *wal008View) error {
	if !slices.Equal(v.Absent, w.Absent) {
		return fmt.Errorf("odsutni ključevi %v ≠ %v", v.Absent, w.Absent)
	}
	for _, k := range slices.Sorted(maps.Keys(v.Present)) {
		got, ok := w.Present[k]
		if !ok || !bytes.Equal(got, v.Present[k]) {
			return fmt.Errorf("GET %s se razlikuje", k)
		}
	}
	if len(v.Present) != len(w.Present) {
		return fmt.Errorf("%d prisutnih ključeva ≠ %d", len(v.Present), len(w.Present))
	}
	if len(v.Scan) != len(w.Scan) {
		return fmt.Errorf("SCAN ima %d ≠ %d stavki", len(v.Scan), len(w.Scan))
	}
	for i := range v.Scan {
		if v.Scan[i].Key != w.Scan[i].Key || !bytes.Equal(v.Scan[i].Value, w.Scan[i].Value) {
			return fmt.Errorf("SCAN razlika na indeksu %d", i)
		}
	}
	return nil
}

// modelView is the view the independent model predicts for keys.
func modelView(model kvState, keys []string) *wal008View {
	v := &wal008View{Present: map[string][]byte{}, Scan: []harness.Item{}}
	for _, k := range keys {
		if val, ok := model[k]; ok {
			v.Present[k] = val
		} else {
			v.Absent = append(v.Absent, k)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(model)) {
		v.Scan = append(v.Scan, harness.Item{Key: k, Value: model[k]})
	}
	return v
}

// walCase is what the WAL scenarios of Boki (WAL-007, WAL-008) share:
// nodes per subcase, start and stop, artifacts, inspect and status.
type walCase struct {
	ctx      context.Context
	env      *Env
	opts     harness.StartOptions
	artifact int
}

type wal008Run struct {
	walCase
	gen     *harness.Gen
	model   kvState
	touched map[string]bool
}

// walNode is one node of a subcase with its client.
type walNode struct {
	sub  *harness.Subcase
	node *harness.ChildProcess
	cl   *harness.Client
}

func runWAL008(ctx context.Context, env *Env) error {
	env.Phase("params")
	hooks, err := parseHookOrder(env.Params.String("hook-order"), env.Params.Int("last-hook-repeats"))
	if err != nil {
		return Fail("params", "%v", err)
	}
	torn := env.Params.String("torn-tail") == "true"
	r := &wal008Run{gen: harness.NewGen(env.Seed), model: kvState{}, touched: map[string]bool{},
		walCase: walCase{ctx: ctx, env: env, opts: harness.StartOptions{TestMode: true, MemtableMaxBytes: env.Params.Int("memtable-max-bytes")}}}

	// Setup: confirmed base mutations, then the torn PUT (or an idle kill).
	env.Phase("source/setup")
	src, err := r.newNode("source")
	if err != nil {
		return err
	}
	if err = r.startReady(src, nil); err != nil {
		return err
	}
	if err = r.baseMutations(src); err != nil {
		return err
	}
	if torn {
		env.Phase("source/torn-tail")
		if err = r.tornPut(src); err != nil {
			return err
		}
	} else {
		env.Phase("source/kill")
		if err = r.stop(src); err != nil {
			return err
		}
	}

	// The crashed volume before any recovery.
	env.Phase("source/inspect")
	s0, err := r.disk(src, "s0")
	if err != nil {
		return err
	}
	w0, err := r.inspectWAL(src, "s0")
	if err != nil {
		return err
	}
	tail, protected, err := r.checkSource(s0, w0, torn)
	if err != nil {
		return err
	}
	var replayExpected int64
	for _, rec := range w0.records() {
		if rec.Key == wal008TornKey {
			return Fail("source/inspect", "nepotpun PUT je važeći zapis seq %d", rec.MutationSequence)
		}
		if rec.MutationSequence > s0.Manifest.FlushedThrough {
			replayExpected++
		}
	}
	env.RecordID("replayExpected", strconv.FormatInt(replayExpected, 10))
	env.OraclePassed("izvorni volumen: jedan nepotpun kraj, nepotpun PUT nije zapis")

	env.Phase("clone")
	control, err := r.cloneNode("control", src)
	if err != nil {
		return err
	}
	test, err := r.cloneNode("test", src)
	if err != nil {
		return err
	}

	// Control: one recovery without a crash.
	env.Phase("control/recovery")
	if err = r.startReady(control, nil); err != nil {
		return err
	}
	cst, err := r.status(control, "control-ready")
	if err != nil {
		return err
	}
	wantCut := int64(0)
	if torn {
		wantCut = 1
	}
	if err = recoveryCounters(cst, replayExpected, wantCut); err != nil {
		return Fail("control/recovery", "%v", err)
	}
	if cst.NextSequence == nil {
		return Fail("control/recovery", "nextSequence je null")
	}
	env.RecordID("controlNextSequence", strconv.FormatInt(*cst.NextSequence, 10))
	keys := slices.Sorted(maps.Keys(r.touched))
	env.Phase("control/logical")
	cview, err := r.view(control, keys, "control")
	if err != nil {
		return err
	}
	if err = modelView(r.model, keys).equal(cview); err != nil {
		return Fail("control/logical", "kontrola ≠ nezavisni model: %v", err)
	}
	env.OraclePassed("kontrola bez pada jednaka nezavisnom modelu")

	// Test copy: interrupted starts, never ready.
	var states []*dirState
	cut := 0
	for i, hook := range hooks {
		n := i + 1
		env.Phase(fmt.Sprintf("test/crash-%d", n))
		if err = r.interruptedStart(test, n, hook); err != nil {
			return err
		}
		d, err := r.disk(test, fmt.Sprintf("s%d", n))
		if err != nil {
			return err
		}
		w, err := r.inspectWAL(test, fmt.Sprintf("s%d", n))
		if err != nil {
			return err
		}
		if err = sameRecords(w0, w, s0.Manifest.FlushedThrough, n); err != nil {
			return Fail(fmt.Sprintf("test/crash-%d", n), "%v", err)
		}
		states = append(states, d)
		if cut, err = checkWALCrashStates(s0, tail, protected, states); err != nil {
			return Fail(fmt.Sprintf("test/crash-%d", n), "%v", err)
		}
		if err = tailStatus(w, tail, cut != 0); err != nil {
			return Fail(fmt.Sprintf("test/crash-%d", n), "%v", err)
		}
		env.OraclePassed(fmt.Sprintf("pad %d na %s: bez READY, WAL samo odsečen/nepromenjen, bez novih zapisa", n, hook))
	}
	env.RecordID("truncatedAtCrash", strconv.Itoa(cut))

	// Test copy: the final start without rules.
	env.Phase("test/recovery")
	if err = r.startReady(test, nil); err != nil {
		return err
	}
	tst, err := r.status(test, "test-ready")
	if err != nil {
		return err
	}
	wantCut = 0
	if torn && cut == 0 {
		wantCut = 1
	}
	if err = recoveryCounters(tst, replayExpected, wantCut); err != nil {
		return Fail("test/recovery", "%v", err)
	}
	if tst.NextSequence == nil || *tst.NextSequence != *cst.NextSequence {
		return Fail("test/recovery", "nextSequence %s ≠ kontrolin %d", showSeq(tst.NextSequence), *cst.NextSequence)
	}
	active, err := oneActive(tst, maxWALIDOf(append([]*dirState{s0}, states...)...))
	if err != nil {
		return Fail("test/recovery", "%v", err)
	}
	env.RecordID("testActiveWalSegmentId", strconv.FormatInt(active, 10))
	env.Phase("test/logical")
	tview, err := r.view(test, keys, "test")
	if err != nil {
		return err
	}
	if err = cview.equal(tview); err != nil {
		return Fail("test/logical", "test kopija ≠ kontrola: %v", err)
	}
	env.OraclePassed("test kopija posle ponavljanih padova jednaka kontroli")

	// The new active WAL is usable, and only it gets the new record.
	env.Phase("test/usable")
	probe := r.gen.Value(17)
	if err = test.cl.Put(ctx, wal008Prefix+"after", probe).Expect(http.StatusOK, ""); err != nil {
		return Fail("test/usable", "PUT posle oporavka: %v", err)
	}
	if err = r.stop(test); err != nil {
		return err
	}
	if err = r.stop(control); err != nil {
		return err
	}
	wf, err := r.inspectWAL(test, "final")
	if err != nil {
		return err
	}
	if err = probeRecord(wf, active, wal008Prefix+"after", len(probe)); err != nil {
		return Fail("test/usable", "%v", err)
	}
	if _, err = r.inspect(control, "wal"); err != nil {
		return err
	}
	for _, n := range []*walNode{control, test} {
		if _, err = r.inspect(n, "manifest"); err != nil {
			return err
		}
	}
	env.OraclePassed("nov aktivni WAL prima mutaciju; inspect obe kopije prolazi")
	return nil
}

func (r *walCase) newNode(name string) (*walNode, error) {
	s, err := r.env.Case.Subcase(name)
	if err != nil {
		return nil, err
	}
	return r.attach(s)
}

func (r *walCase) cloneNode(name string, src *walNode) (*walNode, error) {
	s, err := r.env.Case.Subcase(name)
	if err != nil {
		return nil, err
	}
	if err = s.CloneDataFrom(src.sub); err != nil {
		return nil, err
	}
	return r.attach(s)
}

func (r *walCase) attach(s *harness.Subcase) (*walNode, error) {
	node, err := r.env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return nil, err
	}
	return &walNode{sub: s, node: node, cl: r.env.Case.NewClient(s, node)}, nil
}

func (r *walCase) startReady(n *walNode, rules []harness.FailpointRule) error {
	opts := r.opts
	opts.BootstrapRules = rules
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	if err := harness.Restart(ctx, n.node, opts); err != nil {
		return err
	}
	if err := harness.WaitReady(ctx, n.cl, n.node); err != nil {
		return fmt.Errorf("%s: READY: %w%s", n.sub.Name, err, stderrTail(n.node))
	}
	return nil
}

func (r *walCase) stop(n *walNode) error {
	if !n.node.Running() {
		return nil
	}
	if err := n.node.Kill(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	_, err := harness.WaitExit(ctx, n.node)
	return err
}

func (r *walCase) save(n *walNode, name string, v any) error {
	r.artifact++
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = r.env.Case.SaveArtifact(fmt.Sprintf("%s/%03d-%s.json", n.sub.Name, r.artifact, name), b)
	return err
}

func (r *wal008Run) apply(n *walNode, m mutation) error {
	r.touched[m.Key] = true
	res := n.cl.Call(r.ctx, mutationRequest(m))
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return Fail("source/setup", "%s %s: %v", m.Kind, m.Key, err)
	}
	r.env.RecordOperation(int64(res.Index))
	r.model.apply(m)
	return r.env.RecordModel(map[string]any{"digest": r.model.digest(), "keys": len(r.model)})
}

// baseMutations confirms the fixed shapes (binary values, an empty value,
// an overwrite, a DELETE of a present and of a missing key), then PUTs of
// generated values up to base-mutations.
func (r *wal008Run) baseMutations(n *walNode) error {
	ms := []mutation{
		{Kind: "PUT", Key: wal008Prefix + "a", Value: r.gen.Value(64)},
		{Kind: "PUT", Key: wal008Prefix + "empty", Value: []byte{}},
		{Kind: "PUT", Key: wal008Prefix + "b", Value: r.gen.Value(300)},
		{Kind: "PUT", Key: wal008Prefix + "a", Value: r.gen.Value(65)},
		{Kind: "DELETE", Key: wal008Prefix + "b"},
		{Kind: "DELETE", Key: wal008Prefix + "ghost"},
	}
	for i := int64(len(ms)); i < r.env.Params.Int("base-mutations"); i++ {
		ms = append(ms, mutation{Kind: "PUT", Key: fmt.Sprintf("%sextra-%03d", wal008Prefix, i), Value: r.gen.Value(1 + r.gen.Rand().IntN(512))})
	}
	for _, m := range ms {
		if err := r.apply(n, m); err != nil {
			return err
		}
	}
	return nil
}

// tornPut sends one PUT that wal.after-record-prefix cuts after
// prefix-bytes bytes and CRASHes. Its value is prefix-bytes long, so the
// frame is always longer than the cut.
func (r *wal008Run) tornPut(n *walNode) error {
	prefix := r.env.Params.Int("prefix-bytes")
	m := mutation{Kind: "PUT", Key: wal008TornKey, Value: r.gen.Value(int(prefix))}
	r.touched[m.Key] = true
	reqID, _ := r.env.Case.IDs.Reserve()
	const token = "wal008-torn"
	rule := harness.FailpointRule{Name: failpoint.PrefixFailpoint, Action: harness.ActionCrash,
		AfterHits: harness.Int64(0), MaxTriggers: harness.Int64(1),
		Filters:    &harness.FailpointFilters{RequestID: harness.String(reqID)},
		Parameters: &harness.FailpointParameters{PrefixBytes: harness.Int64(prefix)}}
	if _, err := n.cl.ArmFailpoint(r.ctx, token, rule); err != nil {
		return Fail("source/torn-tail", "aktiviranje failpoint-a: %v", err)
	}
	pending := n.cl.Send(r.ctx, mutationRequest(m).WithRequestID(reqID))
	ctx, cancel := context.WithTimeout(r.ctx, 15*time.Second)
	defer cancel()
	_, trig, err := harness.WaitCrash(ctx, n.cl, n.node, token)
	res := pending.Wait()
	if err != nil {
		return Fail("source/torn-tail", "nepotpun kraj nije napravljen: %v%s", err, stderrTail(n.node))
	}
	if trig.PrefixBytes == nil || *trig.PrefixBytes != prefix || trig.FrameLength == nil || *trig.FrameLength != walFrameLength(m) {
		return Fail("source/torn-tail", "dokaz preseka: prefixBytes=%s frameLength=%s, očekivano %d i %d",
			showSeq(trig.PrefixBytes), showSeq(trig.FrameLength), prefix, walFrameLength(m))
	}
	fate, why, err := classifyMutation(clientObs{Outcome: res.Outcome, HTTPStatus: res.HTTPStatus, Code: res.Envelope.Code, Hook: failpoint.PrefixFailpoint})
	if err != nil {
		return Fail("source/torn-tail", "klasifikacija: %v", err)
	}
	if fate != fateAbsent {
		return Fail("source/torn-tail", "nepotpun PUT nije odsutan: %s (%s)", fate, why)
	}
	r.env.RecordID("prefixBytes", strconv.FormatInt(prefix, 10))
	r.env.RecordID("tornFrameLength", strconv.FormatInt(*trig.FrameLength, 10))
	return nil
}

func (r *walCase) disk(n *walNode, name string) (*dirState, error) {
	d, err := readDirState(n.sub.DataDir, false)
	if err != nil {
		return nil, err
	}
	if d.ManifestErr != nil || d.Manifest == nil {
		return nil, fmt.Errorf("%s: manifest: %v", name, d.ManifestErr)
	}
	return d, r.save(n, "files-"+name, d.Files)
}

func (r *walCase) inspect(n *walNode, kind string) (harness.InspectResult, error) {
	res, err := r.env.Case.Inspect(r.ctx, n.sub, kind, "")
	if err == nil && res.ExitCode != 0 {
		err = fmt.Errorf("%s: inspect %s: exit %d: %s", n.sub.Name, kind, res.ExitCode, res.Stderr)
	}
	return res, err
}

// inspectWAL requires "inspect wal" to exit 0 and decodes its output.
func (r *walCase) inspectWAL(n *walNode, name string) (*walInspect, error) {
	w, code, err := r.inspectWALAnyExit(n, name)
	if err == nil && code != 0 {
		err = fmt.Errorf("%s %s: inspect wal: exit %d", n.sub.Name, name, code)
	}
	return w, err
}

// inspectWALAnyExit decodes "inspect wal" also for a CORRUPT segment,
// which the inspector reports with JSON on stdout and exit 1 (spec §25).
func (r *walCase) inspectWALAnyExit(n *walNode, name string) (*walInspect, int, error) {
	res, err := r.env.Case.Inspect(r.ctx, n.sub, "wal", "")
	if err != nil {
		return nil, res.ExitCode, err
	}
	var w walInspect
	if err = json.Unmarshal([]byte(res.Stdout), &w); err != nil {
		return nil, res.ExitCode, fmt.Errorf("%s %s: inspect wal JSON (exit %d): %w %s", n.sub.Name, name, res.ExitCode, err, res.Stderr)
	}
	return &w, res.ExitCode, nil
}

// checkSource requires every segment VALID except, with torn, exactly one
// TORN_TAIL cut prefix-bytes after the start of its last frame. It returns
// that tail and the segments holding records above flushedThroughSequence.
func (r *wal008Run) checkSource(s0 *dirState, w0 *walInspect, torn bool) (*walTail, map[string]bool, error) {
	var tail *walTail
	protected := map[string]bool{}
	for _, s := range w0.Segments {
		rel := walRel(s.SegmentID)
		if _, ok := s0.Files[rel]; !ok {
			return nil, nil, Fail("source/inspect", "inspect navodi %s koji nije na disku", rel)
		}
		for _, rec := range s.Records {
			if rec.MutationSequence > s0.Manifest.FlushedThrough {
				protected[rel] = true
			}
		}
		switch s.Status {
		case "VALID":
		case "TORN_TAIL":
			if !torn || tail != nil || s.TornTail == nil {
				return nil, nil, Fail("source/inspect", "neočekivan nepotpun kraj u %s", rel)
			}
			prefix := r.env.Params.Int("prefix-bytes")
			if s.TornTail.EOF-s.TornTail.FrameOffset != prefix || s.ValidEnd != s.TornTail.FrameOffset || s.TornTail.EOF != s0.Files[rel].Size {
				return nil, nil, Fail("source/inspect", "%s: nepotpun kraj %d..%d, validEnd %d, očekivan presek %d B", rel, s.TornTail.FrameOffset, s.TornTail.EOF, s.ValidEnd, prefix)
			}
			tail = &walTail{Rel: rel, ValidEnd: s.ValidEnd}
			r.env.RecordID("tornWalSegmentId", strconv.FormatInt(s.SegmentID, 10))
			r.env.RecordID("tornValidEnd", strconv.FormatInt(s.ValidEnd, 10))
		default:
			return nil, nil, Fail("source/inspect", "%s ima status %s", rel, s.Status)
		}
	}
	if torn && tail == nil {
		return nil, nil, Fail("source/inspect", "posle wal.after-record-prefix nema nepotpunog kraja")
	}
	return tail, protected, nil
}

func (r *walCase) status(n *walNode, name string) (*harness.StorageStatus, error) {
	st, _, err := n.cl.StorageStatus(r.ctx)
	if err != nil {
		return nil, err
	}
	if st.Stats == nil || st.Manifest == nil {
		return nil, fmt.Errorf("%s: nepotpun status", n.sub.Name)
	}
	r.env.RecordID(n.sub.Name+".manifestGeneration", strconv.FormatInt(st.Manifest.ManifestGeneration, 10))
	return st, r.save(n, "status-"+name, st)
}

// recoveryCounters checks the counters of a fresh process read right after
// READY, before any mutation of it.
func recoveryCounters(st *harness.StorageStatus, replayed, cut int64) error {
	switch {
	case st.Lifecycle != harness.LifecycleReady:
		return fmt.Errorf("lifecycle %s", st.Lifecycle)
	case st.Stats.WalAppendAttempts != 0:
		// Only walAppendAttempts is limited to mutation frames (§24);
		// walBytesWritten may count the header of the new segment.
		return fmt.Errorf("oporavak je dopisivao okvire u WAL: walAppendAttempts=%d", st.Stats.WalAppendAttempts)
	case st.Stats.WalRecordsReplayed != replayed:
		return fmt.Errorf("walRecordsReplayed=%d, očekivano %d", st.Stats.WalRecordsReplayed, replayed)
	case st.Stats.WalTornTailsTruncated != cut:
		return fmt.Errorf("walTornTailsTruncated=%d, očekivano %d", st.Stats.WalTornTailsTruncated, cut)
	}
	return nil
}

// interruptedStart starts n with one bootstrap CRASH rule on hook and
// requires a CRASH exit on that hook without ready 200 in between.
func (r *wal008Run) interruptedStart(n *walNode, i int, hook string) error {
	phase := fmt.Sprintf("test/crash-%d", i)
	token := fmt.Sprintf("wal008-r%d", i)
	opts := r.opts
	opts.BootstrapRules = []harness.FailpointRule{{Token: token, Name: hook, Action: harness.ActionCrash,
		AfterHits: harness.Int64(0), MaxTriggers: harness.Int64(1)}}
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	if err := n.node.Start(ctx, opts); err != nil {
		return Fail(phase, "start sa bootstrap pravilom: %v", err)
	}
	exit, err := harness.WaitExitNeverReady(ctx, n.cl, n.node)
	if err != nil {
		return Fail(phase, "prekinuto pokretanje na %s: %v%s", hook, err, stderrTail(n.node))
	}
	trig, err := harness.CrashEvidence(n.cl, n.node, exit, token)
	if err != nil {
		return Fail(phase, "pad na %s nije dokazan: %v%s", hook, err, stderrTail(n.node))
	}
	if trig.Failpoint != hook {
		return Fail(phase, "token %s je okinuo na %s, a ne na %s", token, trig.Failpoint, hook)
	}
	return nil
}

// sameRecords requires the valid records of w above flushedThrough to be
// exactly those of w0 (replay appends no copy, the cut removes no complete
// frame), and every record of w at or below it to be one of w0, at most
// once: step 13 may remove a fully covered segment (spec §21.1), never add
// to one.
func sameRecords(w0, w *walInspect, flushedThrough int64, n int) error {
	split := func(recs []walInspectRecord) (covered, uncovered []walInspectRecord) {
		for _, r := range recs {
			if r.MutationSequence > flushedThrough {
				uncovered = append(uncovered, r)
			} else {
				covered = append(covered, r)
			}
		}
		return covered, uncovered
	}
	coveredA, a := split(w0.records())
	coveredB, b := split(w.records())
	if !slices.Equal(a, b) {
		return fmt.Errorf("stanje %d: nepokriveni WAL zapisi %d ≠ %d posle pada (replay dopisao ili odsečen kompletan okvir)", n, len(b), len(a))
	}
	for i, r := range coveredB {
		if !slices.Contains(coveredA, r) || i > 0 && coveredB[i-1].MutationSequence == r.MutationSequence {
			return fmt.Errorf("stanje %d: pokriven zapis seq %d nije iz izvora ili je dupliran", n, r.MutationSequence)
		}
	}
	for _, s := range w.Segments {
		if s.Status != "VALID" && s.Status != "TORN_TAIL" {
			return fmt.Errorf("stanje %d: segment %d ima status %s", n, s.SegmentID, s.Status)
		}
	}
	return nil
}

// tailStatus requires the torn segment to be TORN_TAIL before the cut and
// VALID with the same valid end after it.
func tailStatus(w *walInspect, tail *walTail, cut bool) error {
	for _, s := range w.Segments {
		rel := walRel(s.SegmentID)
		if tail == nil || rel != tail.Rel {
			if s.Status != "VALID" {
				return fmt.Errorf("%s: status %s", rel, s.Status)
			}
			continue
		}
		want := "TORN_TAIL"
		if cut {
			want = "VALID"
		}
		if s.Status != want || s.ValidEnd != tail.ValidEnd {
			return fmt.Errorf("%s: status %s validEnd %d, očekivano %s i %d", rel, s.Status, s.ValidEnd, want, tail.ValidEnd)
		}
	}
	return nil
}

// maxWALIDOf is the largest WAL segment ID, in wal/ or as a temporary in
// tmp/ (CLAUDE.md §10-B17), over every listing.
func maxWALIDOf(states ...*dirState) int64 {
	var top int64
	for _, d := range states {
		top = max(top, d.maxWALID())
	}
	return top
}

// oneActive requires exactly one ACTIVE WAL segment, paired with the
// active MemTable and newer than every segment seen before the final start.
func oneActive(st *harness.StorageStatus, seen int64) (int64, error) {
	var ids []int64
	for _, s := range st.WALSegments {
		if s.Role == "ACTIVE" {
			ids = append(ids, s.SegmentID)
		}
	}
	if len(ids) != 1 {
		return 0, fmt.Errorf("ACTIVE WAL segmenti %v, očekivan tačno jedan", ids)
	}
	if st.ActiveMemtable == nil || st.ActiveMemtable.WalSegmentID != ids[0] {
		return 0, errors.New("aktivna MemTable nije uparena sa ACTIVE segmentom")
	}
	if ids[0] <= seen {
		return 0, fmt.Errorf("ACTIVE segment %d nije nov (najveći viđeni %d)", ids[0], seen)
	}
	return ids[0], nil
}

// probeRecord requires the mutation after recovery to be the only record
// of the active segment.
func probeRecord(w *walInspect, active int64, key string, valueLen int) error {
	for _, s := range w.Segments {
		if s.SegmentID != active {
			continue
		}
		if s.Status != "VALID" || len(s.Records) != 1 || s.Records[0].Key != key || s.Records[0].Kind != "PUT" || s.Records[0].ValueLength != valueLen {
			return fmt.Errorf("aktivni segment %d: status %s, %d zapisa, očekivan samo PUT %s", active, s.Status, len(s.Records), key)
		}
		return nil
	}
	return fmt.Errorf("aktivni segment %d nije na disku", active)
}

// view reads every key with GET and the whole prefix range with one SCAN.
func (r *wal008Run) view(n *walNode, keys []string, name string) (*wal008View, error) {
	v := &wal008View{Present: map[string][]byte{}}
	for _, k := range keys {
		res := n.cl.Get(r.ctx, k)
		switch {
		case res.Expect(http.StatusOK, "") == nil:
			v.Present[k] = res.Value
		case res.Expect(http.StatusNotFound, "NOT_FOUND") == nil:
			v.Absent = append(v.Absent, k)
		default:
			return nil, Fail(name+"/logical", "GET %s: %v", k, res.Expect(http.StatusOK, ""))
		}
	}
	res := n.cl.Scan(r.ctx, wal008Prefix, wal008ScanEnd, 1000)
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return nil, Fail(name+"/logical", "SCAN: %v", err)
	}
	v.Scan = res.Items
	if v.Scan == nil {
		v.Scan = []harness.Item{}
	}
	return v, r.save(n, "view", v)
}

func showSeq(p *int64) string {
	if p == nil {
		return "null"
	}
	return strconv.FormatInt(*p, 10)
}
