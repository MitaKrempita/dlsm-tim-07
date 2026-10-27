package scenarios

import (
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"

	"dlsm/test/harness"
	"dlsm/test/model"
)

// testMDL001Config is a small configuration with every schedule kind.
func testMDL001Config() mdl001Config {
	return mdl001Config{
		Operations: 300, KeySpace: model.MinKeySpace, Mix: model.DefaultMix, MaxValueBytes: harness.MaxValueLength,
		MemtableMaxBytes: 16384, MinFlushes: 20, MinCompactions: 5, Restarts: 10, RequestTimeoutMs: 5000,
		Values: model.DefaultGenConfig().Values,
	}
}

// The defaults are the spec minimums (§29.6 MDL-001; CLAUDE.md §10-K14).
func TestMDL001ParamsDefaults(t *testing.T) {
	p, err := ResolveParams(mdl001Params, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"operations": "10000", "key-space": "512", "mix": "45/20/20/15", "min-manual-flushes": "20",
		"min-compactions": "5", "restarts": "10", "max-value-bytes": "262144", "request-timeout-ms": "5000",
		"value-shape": "10/15/40/30", "restart-at": "seed",
	}
	for name, v := range want {
		if got := p.Values()[name]; got != v {
			t.Errorf("%s = %q, want %q", name, got, v)
		}
	}
	if !p.Has("memtable-max-bytes") {
		t.Error("memtable-max-bytes is not declared")
	}
	s, ok := Lookup(All(), "CP1-MDL-001")
	if !ok || len(s.Params) != len(mdl001Params) {
		t.Fatalf("registry entry of CP1-MDL-001 does not declare mdl001Params")
	}
	cfg, err := mdl001ConfigFrom(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mix != model.DefaultMix || cfg.Operations != 10000 || cfg.KeySpace != 512 || cfg.RequestTimeoutMs != 5000 ||
		cfg.Values != model.DefaultGenConfig().Values || cfg.RestartAt != nil {
		t.Errorf("config from defaults: %+v", cfg)
	}
}

// The staff vary the value size distribution and the restart places
// (spec §29.6 "Varijacije nastavnog osoblja"; CLAUDE.md §10-K11).
func TestMDL001ParamsValueShapeAndRestartAt(t *testing.T) {
	p, err := ResolveParams(mdl001Params, map[string]string{"value-shape": "50/0/50/0", "restart-at": "9,3,3"})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := mdl001ConfigFrom(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Values != (model.ValueShape{Empty: 50, Small: 50}) || !slices.Equal(cfg.RestartAt, []int{3, 3, 9}) {
		t.Errorf("config: values %+v, restartAt %v", cfg.Values, cfg.RestartAt)
	}
	for _, bad := range []map[string]string{
		{"value-shape": "60/50/0/0"}, {"value-shape": "1/2/3"}, {"value-shape": "a/b/c/d"}, {"value-shape": "-1/0/0/0"},
		{"restart-at": "x"}, {"restart-at": "1,,2"}, {"restart-at": " 1"}, {"restart-at": "1,-2"},
	} {
		p, err := ResolveParams(mdl001Params, bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mdl001ConfigFrom(p); err == nil {
			t.Errorf("%v: accepted", bad)
		}
	}
}

// The value shape reaches the generator: all-empty values give only empty
// PUTs.
func TestMDL001ValueShapeReachesGenerator(t *testing.T) {
	cfg := testMDL001Config()
	cfg.Values = model.ValueShape{Empty: 100}
	p, err := buildMDL001Plan(5, cfg)
	if err != nil {
		t.Fatal(err)
	}
	puts := 0
	for _, op := range p.Ops {
		if op.Kind == "PUT" {
			puts++
			if *op.ValueLen != 0 {
				t.Fatalf("operation %d: PUT of %d B with value-shape 100/0/0/0", op.Index, *op.ValueLen)
			}
		}
	}
	if puts == 0 {
		t.Fatal("no PUT")
	}
}

// restart-at replaces only the restart places: the other draws, and so
// the operations and the maintenance schedule, stay those of the seed.
func TestMDL001PlanRestartAt(t *testing.T) {
	cfg := testMDL001Config()
	seeded, err := buildMDL001Plan(3, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RestartAt = []int{1, 1, 2, 3, 50, 100, 150, 200, 250, 299}
	p, err := buildMDL001Plan(3, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p.Schedule.Restarts, cfg.RestartAt) {
		t.Errorf("restarts %v, want %v", p.Schedule.Restarts, cfg.RestartAt)
	}
	if !slices.Equal(p.Schedule.Flushes, seeded.Schedule.Flushes) || !slices.Equal(p.Schedule.Compactions, seeded.Schedule.Compactions) ||
		!slices.EqualFunc(p.Ops, seeded.Ops, mdl001OpDesc.same) || p.MakeupSeed != seeded.MakeupSeed {
		t.Error("restart-at changed another part of the plan")
	}
	if p.Digest == seeded.Digest {
		t.Error("restart-at did not change the plan digest")
	}
	for name, at := range map[string][]int{
		"before the first operation": {0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
		"after the last operation":   {1, 2, 3, 4, 5, 6, 7, 8, 9, 300},
		"fewer than restarts":        {1, 2, 3},
	} {
		c := testMDL001Config()
		c.RestartAt = at
		if _, err := buildMDL001Plan(3, c); err == nil {
			t.Errorf("%s %v: accepted", name, at)
		}
	}
}

func TestMDL001ParseMix(t *testing.T) {
	if m, err := parseMix("45/20/20/15"); err != nil || m != model.DefaultMix {
		t.Errorf("parseMix(default) = %+v, %v", m, err)
	}
	if m, err := parseMix("100/0/0/0"); err != nil || m != (model.Mix{Put: 100}) {
		t.Errorf("parseMix(100/0/0/0) = %+v, %v", m, err)
	}
	for _, bad := range []string{"45/20/20", "45/20/20/16", "a/b/c/d", "45/20/20/15/0", "-5/50/40/15", "45 /20/20/15", ""} {
		if _, err := parseMix(bad); err == nil {
			t.Errorf("parseMix(%q) accepted", bad)
		}
	}
}

// Same seed and configuration give the same plan; another seed another
// (spec §29.6 "Zahtev ponovljivosti").
func TestMDL001PlanIsDeterministic(t *testing.T) {
	cfg := testMDL001Config()
	a, err := buildMDL001Plan(12345, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := buildMDL001Plan(12345, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if a.Digest == "" || a.Digest != b.Digest {
		t.Fatalf("digests %q and %q differ for one seed", a.Digest, b.Digest)
	}
	if !slices.EqualFunc(a.Ops, b.Ops, mdl001OpDesc.same) || a.MakeupSeed != b.MakeupSeed {
		t.Fatal("plans for one seed differ")
	}
	c, err := buildMDL001Plan(12346, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if c.Digest == a.Digest {
		t.Fatal("another seed gave the same plan digest")
	}
	cfg.MinFlushes++
	d, err := buildMDL001Plan(12345, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if d.Digest == a.Digest {
		t.Fatal("another configuration gave the same plan digest")
	}
}

func TestMDL001PlanSchedule(t *testing.T) {
	cfg := testMDL001Config()
	p, err := buildMDL001Plan(7, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		got  []int
		want int
	}{
		"flushes":     {p.Schedule.Flushes, cfg.MinFlushes},
		"compactions": {p.Schedule.Compactions, cfg.MinCompactions},
		"restarts":    {p.Schedule.Restarts, cfg.Restarts},
	} {
		if len(c.got) != c.want {
			t.Errorf("%s: %d planned, want %d", name, len(c.got), c.want)
		}
		if !slices.IsSorted(c.got) {
			t.Errorf("%s: %v not sorted", name, c.got)
		}
		for _, b := range c.got {
			// A boundary b is between operation b-1 and b: never before the
			// first or after the last operation.
			if b < 1 || b > cfg.Operations-1 {
				t.Errorf("%s: boundary %d outside 1..%d", name, b, cfg.Operations-1)
			}
		}
	}
	if len(p.Ops) != cfg.Operations {
		t.Fatalf("%d operations, want %d", len(p.Ops), cfg.Operations)
	}
	kinds := map[string]int{}
	for i, op := range p.Ops {
		if op.Index != i {
			t.Fatalf("operation %d has index %d", i, op.Index)
		}
		kinds[op.Kind]++
	}
	for _, k := range []string{"PUT", "DELETE", "GET", "SCAN"} {
		if kinds[k] == 0 {
			t.Errorf("no %s among %d operations", k, cfg.Operations)
		}
	}
}

func TestMDL001PlanRejectsBadConfig(t *testing.T) {
	bad := func(name string, edit func(*mdl001Config)) {
		cfg := testMDL001Config()
		edit(&cfg)
		if _, err := buildMDL001Plan(1, cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	bad("one operation with restarts", func(c *mdl001Config) { c.Operations = 1 })
	bad("small key space", func(c *mdl001Config) { c.KeySpace = model.MinKeySpace - 1 })
	bad("mix not 100", func(c *mdl001Config) { c.Mix = model.Mix{Put: 50} })
	bad("value too large", func(c *mdl001Config) { c.MaxValueBytes = harness.MaxValueLength + 1 })
	cfg := testMDL001Config()
	cfg.Operations, cfg.MinFlushes, cfg.MinCompactions, cfg.Restarts = 1, 0, 0, 0
	if _, err := buildMDL001Plan(1, cfg); err != nil {
		t.Errorf("one operation without schedule: %v", err)
	}
}

// The executor draws its own stream; it must be the plan, operation by
// operation (the determinism guard of the run).
func TestMDL001StreamMatchesPlan(t *testing.T) {
	cfg := testMDL001Config()
	p, err := buildMDL001Plan(99, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := newMDL001Stream(99, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(s.schedule.Flushes, p.Schedule.Flushes) || !slices.Equal(s.schedule.Compactions, p.Schedule.Compactions) ||
		!slices.Equal(s.schedule.Restarts, p.Schedule.Restarts) || harness.FormatSeed(s.makeupSeed) != p.MakeupSeed {
		t.Fatal("stream schedule differs from the plan")
	}
	for i := range p.Ops {
		if d := describeOp(s.gen.Next()); !d.same(p.Ops[i]) {
			t.Fatalf("operation %d: stream %+v, plan %+v", i, d, p.Ops[i])
		}
	}
}

func TestMDL001OpRequestID(t *testing.T) {
	id := mdl001OpRequestID("CP1-MDL-001", math.MaxUint64, 999_999)
	if !harness.ValidRequestID(id) || len(id) > harness.MaxRequestIDLength {
		t.Fatalf("%q is not a valid request id", id)
	}
	if mdl001OpRequestID("CP1-MDL-001", 12345, 0) != "CP1-MDL-001.12345.op-0" {
		t.Fatalf("id of operation 0 is %q", mdl001OpRequestID("CP1-MDL-001", 12345, 0))
	}
}

// response builds a complete response that passed the envelope checks.
func response(status int, code string) *harness.Result {
	return &harness.Result{Op: "TEST", Outcome: harness.OutcomeResponse, HTTPStatus: status, Envelope: harness.Envelope{Code: code}}
}

func getResponse(value []byte) *harness.Result {
	res := response(http.StatusOK, "")
	s := ""
	if len(value) > 0 {
		s = "set"
	}
	res.Found, res.Value, res.Envelope.Value = true, value, &s
	return res
}

func scanResponse(items ...harness.Item) *harness.Result {
	res := response(http.StatusOK, "")
	res.Items = items
	return res
}

func TestMDL001CheckGet(t *testing.T) {
	m := model.New()
	m.Put("empty", []byte{})
	m.Put("bin", []byte{0, 0xff})
	for _, c := range []struct {
		name string
		key  string
		res  *harness.Result
		ok   bool
	}{
		{"empty value", "empty", getResponse([]byte{}), true},
		{"empty value as absent", "empty", response(http.StatusNotFound, "NOT_FOUND"), false},
		{"empty value without \"\"", "empty", func() *harness.Result { r := getResponse([]byte{}); r.Envelope.Value = nil; return r }(), false},
		{"exact bytes", "bin", getResponse([]byte{0, 0xff}), true},
		{"other bytes", "bin", getResponse([]byte{0, 0xfe}), false},
		{"present as absent", "bin", response(http.StatusNotFound, "NOT_FOUND"), false},
		{"absent", "ghost", response(http.StatusNotFound, "NOT_FOUND"), true},
		{"absent as empty", "ghost", getResponse([]byte{}), false},
		{"404 with another code", "ghost", response(http.StatusNotFound, "INTERNAL_ERROR"), false},
		{"timeout", "bin", response(http.StatusGatewayTimeout, "DEADLINE_EXCEEDED"), false},
		{"not ready", "ghost", response(http.StatusServiceUnavailable, "NODE_NOT_READY"), false},
		{"no response", "ghost", &harness.Result{Op: "GET", Outcome: harness.OutcomeNoResponse}, false},
	} {
		if err := checkGetResult(c.res, m, c.key); (err == nil) != c.ok {
			t.Errorf("%s: err %v, want ok=%v", c.name, err, c.ok)
		}
	}
}

func TestMDL001CheckScan(t *testing.T) {
	m := model.New()
	m.Put("a", []byte{1})
	m.Put("b", []byte{})
	m.Put("c", []byte{3})
	m.Delete("c") // a tombstone in the engine, absent in the model
	m.Put("d", []byte{4})
	a, b, d := harness.Item{Key: "a", Value: []byte{1}}, harness.Item{Key: "b", Value: []byte{}}, harness.Item{Key: "d", Value: []byte{4}}
	for _, c := range []struct {
		name  string
		limit int
		res   *harness.Result
		ok    bool
	}{
		{"exact", 10, scanResponse(a, b, d), true},
		{"limit counts live keys", 2, scanResponse(a, b), true},
		{"past the limit", 2, scanResponse(a, b, d), false},
		{"missing item", 10, scanResponse(a, d), false},
		{"order", 10, scanResponse(b, a, d), false},
		{"deleted key", 10, scanResponse(a, b, harness.Item{Key: "c", Value: []byte{3}}, d), false},
		{"other bytes", 10, scanResponse(a, harness.Item{Key: "b", Value: []byte{0}}, d), false},
		{"error", 10, response(http.StatusInternalServerError, "STORAGE_IO"), false},
	} {
		if err := checkScanResult(c.res, m, "a", model.ScanCeiling, c.limit); (err == nil) != c.ok {
			t.Errorf("%s: err %v, want ok=%v", c.name, err, c.ok)
		}
	}
	if err := checkScanResult(scanResponse(b), m, "b", "c", 5); err != nil {
		t.Errorf("half-open range: %v", err)
	}
}

// Every outcome but 200 fails a valid mutation (Boki; spec §29.6
// "Dozvoljeni ishodi": no ambiguity in this scenario).
func TestMDL001CheckMutation(t *testing.T) {
	if err := checkMutationResult(response(http.StatusOK, "")); err != nil {
		t.Errorf("200: %v", err)
	}
	for _, res := range []*harness.Result{
		response(http.StatusBadRequest, "INVALID_REQUEST"),
		response(http.StatusInternalServerError, "STORAGE_IO"),
		response(http.StatusServiceUnavailable, "NODE_NOT_READY"),
		response(http.StatusGatewayTimeout, "DEADLINE_EXCEEDED"),
		{Op: "PUT", Outcome: harness.OutcomeNoResponse},
		{Op: "PUT", Outcome: harness.OutcomeTimeout},
	} {
		if err := checkMutationResult(res); err == nil {
			t.Errorf("%s %d accepted", res.Outcome, res.HTTPStatus)
		}
	}
}

// The scan parts are contiguous and together cover the whole key space.
func TestMDL001ScanPartsCoverKeySpace(t *testing.T) {
	g, err := model.NewOpGen(harness.NewGen(3), model.DefaultGenConfig())
	if err != nil {
		t.Fatal(err)
	}
	keys := g.Keys()
	m := model.New()
	for _, k := range keys {
		m.Put(k, []byte(k))
	}
	parts := scanParts(keys, mdl001ScanPart)
	if len(parts) == 0 || parts[0][0] != keys[0] || parts[len(parts)-1][1] != model.ScanCeiling {
		t.Fatalf("parts %d do not span [first key, ScanCeiling)", len(parts))
	}
	var got []string
	for i, p := range parts {
		if i > 0 && parts[i-1][1] != p[0] {
			t.Fatalf("part %d starts at %q, previous ends at %q", i, p[0], parts[i-1][1])
		}
		for _, it := range m.Scan(p[0], p[1], model.MaxScanLimit) {
			got = append(got, it.Key)
		}
	}
	if !slices.Equal(got, keys) {
		t.Fatalf("parts cover %d of %d keys", len(got), len(keys))
	}
}

// The K3 note of a failed mutation names the fate without changing the
// model.
func TestMDL001K3Note(t *testing.T) {
	note := mutationK3Note(response(http.StatusGatewayTimeout, "DEADLINE_EXCEEDED"))
	if !strings.Contains(note, fateAbsent) {
		t.Errorf("504 note %q does not say %s", note, fateAbsent)
	}
	note = mutationK3Note(&harness.Result{Op: "PUT", Outcome: harness.OutcomeNoResponse})
	if !strings.Contains(note, fateAmbiguous) {
		t.Errorf("no-response note %q does not say %s", note, fateAmbiguous)
	}
}

func TestMDL001RecentKeepsLast100(t *testing.T) {
	var r mdl001Run
	for i := 0; i < 250; i++ {
		r.pushRecent(mdl001OpRecord{mdl001OpDesc: mdl001OpDesc{Index: i}})
	}
	if len(r.recent) != mdl001RecentOps || r.recent[0].Index != 150 || r.recent[99].Index != 249 {
		t.Fatalf("recent holds %d records from %d", len(r.recent), r.recent[0].Index)
	}
}
