package scenarios

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/test/harness"
)

func defaultMDLConfig(t *testing.T) mdlConfig {
	t.Helper()
	p, err := ResolveParams(mdlParams, nil)
	if err != nil {
		t.Fatal(err)
	}
	return mdlConfigFrom(p)
}

func TestMDLPlanIsDeterministic(t *testing.T) {
	cfg := defaultMDLConfig(t)
	a, err := buildMDLPlan(12345, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := buildMDLPlan(12345, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatal("the same seed and parameters gave two schedules")
	}
	if a.OpSeed != b.OpSeed || a.opSeed != b.opSeed {
		t.Fatal("operation seed differs")
	}
	// The operation generator, too, repeats: same key space for the seed.
	if !slices.Equal(mdlKeySpace(newGenFor(a), cfg.KeySpace), mdlKeySpace(newGenFor(b), cfg.KeySpace)) {
		t.Fatal("key space differs for the same seed")
	}
	c, err := buildMDLPlan(12346, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(a.Steps, c.Steps) {
		t.Fatal("another seed gave the same schedule")
	}
}

func TestMDLPlanCoversEveryRequirement(t *testing.T) {
	base := defaultMDLConfig(t)
	configs := map[string]mdlConfig{"default": base}
	short := base
	short.Cycles = 1 // the defense repetition: coverage still complete
	configs["cycles=1"] = short
	long := base
	long.Cycles = 120
	configs["cycles=120"] = long
	prefix := base
	prefix.PrefixBytes = 5
	configs["prefix-bytes=5"] = prefix
	repeats := base
	repeats.RecoveryRepeats = 3
	configs["recovery-repeats=3"] = repeats

	for name, cfg := range configs {
		for _, seed := range []uint64{0, 1, 12345, 1 << 63} {
			p, err := buildMDLPlan(seed, cfg)
			if err != nil {
				t.Fatalf("%s seed %d: %v", name, seed, err)
			}
			if holes := planCoverage(p).holes(); len(holes) > 0 {
				t.Fatalf("%s seed %d: plan has holes %v", name, seed, holes)
			}
			if p.CrashCycles < cfg.Cycles || p.CrashCycles < 25 {
				t.Fatalf("%s seed %d: %d crash cycles", name, seed, p.CrashCycles)
			}
			checkPlanShape(t, name, p)
		}
	}
}

func checkPlanShape(t *testing.T, name string, p mdlPlan) {
	t.Helper()
	cfg := p.Config
	var io, corrupt, guards []string
	lastKind := ""
	order := map[string]int{stepCrash: 0, stepIOError: 1, stepCorruption: 2, stepGuard: 3}
	crashCount := 0
	for i, s := range p.Steps {
		if s.Step != i {
			t.Fatalf("%s: step %d numbered %d", name, i, s.Step)
		}
		if lastKind != "" && order[s.Kind] < order[lastKind] {
			t.Fatalf("%s: %s after %s", name, s.Kind, lastKind)
		}
		lastKind = s.Kind
		switch s.Kind {
		case stepCrash:
			crashCount += s.crashes()
			row, ok := crashRows[s.Hook]
			if !ok || !slices.Contains(row.ops, s.Operation) {
				t.Fatalf("%s: step %d %s operation %s not in its row", name, i, s.Hook, s.Operation)
			}
			if s.AfterHits < 0 || s.AfterHits > int64(cfg.MaxAfterHits) {
				t.Fatalf("%s: afterHits %d", name, s.AfterHits)
			}
			if s.Hook == failpoint.PrefixFailpoint || s.TornTail {
				if s.PrefixBytes < 1 || prefixCutOf(s.PrefixBytes) != s.PrefixCut {
					t.Fatalf("%s: prefix %d cut %s", name, s.PrefixBytes, s.PrefixCut)
				}
			}
			if s.Operation == opRestart && s.Mandatory && s.Repeats != cfg.RecoveryRepeats {
				t.Fatalf("%s: recovery step repeats %d", name, s.Repeats)
			}
			if s.Hook == "recovery.after-wal-tail-truncate" && !s.TornTail {
				t.Fatalf("%s: tail-truncate step without a torn tail", name)
			}
		case stepIOError:
			io = append(io, s.Hook)
			if !slices.Contains(ioRows[s.Hook].ops, s.Operation) || s.Action != "IO_ERROR" {
				t.Fatalf("%s: IO step %+v", name, s)
			}
		case stepCorruption:
			corrupt = append(corrupt, s.Corruption)
		case stepGuard:
			guards = append(guards, s.Guard)
		}
	}
	if crashCount != p.CrashCycles {
		t.Fatalf("%s: counted %d crashes, plan says %d", name, crashCount, p.CrashCycles)
	}
	slices.Sort(io)
	want := ioErrorHooks()
	slices.Sort(want)
	if !slices.Equal(io, want) {
		t.Fatalf("%s: IO steps %v, want each of %v once", name, io, want)
	}
	if !slices.Equal(corrupt, corruptionKinds) || !slices.Equal(guards, guardKinds) {
		t.Fatalf("%s: corruption %v guards %v", name, corrupt, guards)
	}
	if cfg.PrefixBytes != 0 {
		first := slices.IndexFunc(p.Steps, func(s mdlStep) bool {
			return s.Hook == failpoint.PrefixFailpoint && s.Mandatory && s.PrefixBytes == cfg.PrefixBytes
		})
		if first < 0 {
			t.Fatalf("%s: no prefix step uses prefix-bytes %d", name, cfg.PrefixBytes)
		}
	}
}

func TestMDLPlanHasFiftyCyclesByDefault(t *testing.T) {
	p, err := buildMDLPlan(7, defaultMDLConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	if p.CrashCycles < 50 {
		t.Fatalf("%d crash cycles, spec §29.6 asks for at least 50", p.CrashCycles)
	}
}

func TestMDLPlanRejectsBadConfig(t *testing.T) {
	base := defaultMDLConfig(t)
	for name, mutate := range map[string]func(*mdlConfig){
		"no repeat":   func(c *mdlConfig) { c.RecoveryRepeats = 1 },
		"no cycles":   func(c *mdlConfig) { c.Cycles = 0 },
		"tiny space":  func(c *mdlConfig) { c.KeySpace = 3 },
		"start state": func(c *mdlConfig) { c.StartState = "other" },
		// review F2: 44 keys cannot hold a 1 GiB MemTable.
		"unreachable threshold": func(c *mdlConfig) { c.MemtableMaxBytes = 1 << 30 },
		// review F2: 7 confirmed mutations of up to 160 B reach 1024 B.
		"after-hits over threshold": func(c *mdlConfig) { c.MemtableMaxBytes, c.MaxAfterHits = 1024, 16 },
		"after-hits 7 at 1024":      func(c *mdlConfig) { c.MemtableMaxBytes, c.MaxAfterHits = 1024, 7 },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := buildMDLPlan(1, cfg); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	// The bounds of the staff variations that do work stay accepted: the
	// production default threshold (CLAUDE.md §6) and the smallest one
	// with the default and the largest safe max-after-hits.
	for name, mutate := range map[string]func(*mdlConfig){
		"production threshold": func(c *mdlConfig) { c.MemtableMaxBytes = 1 << 20 },
		"smallest threshold":   func(c *mdlConfig) { c.MemtableMaxBytes = 1024 },
		"after-hits 6 at 1024": func(c *mdlConfig) { c.MemtableMaxBytes, c.MaxAfterHits = 1024, 6 },
		"after-hits 16":        func(c *mdlConfig) { c.MaxAfterHits = 16 },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := buildMDLPlan(1, cfg); err != nil {
			t.Errorf("%s rejected: %v", name, err)
		}
	}
}

func TestMDLParamsDeclared(t *testing.T) {
	sc, ok := Lookup(All(), "CP1-MDL-002")
	if !ok {
		t.Fatal("CP1-MDL-002 missing")
	}
	if sc.Run == nil || sc.EffectiveBudget() != CampaignBudget {
		t.Fatalf("scenario %+v", sc)
	}
	p, err := ResolveParams(sc.Params, map[string]string{"cycles": "60", "prefix-bytes": "9", "start-state": startWALOnly})
	if err != nil {
		t.Fatal(err)
	}
	cfg := mdlConfigFrom(p)
	if cfg.Cycles != 60 || cfg.PrefixBytes != 9 || cfg.StartState != startWALOnly || cfg.RecoveryRepeats != 2 {
		t.Fatalf("config %+v", cfg)
	}
	for _, spec := range sc.Params {
		if !strings.Contains(spec.Help, "§") {
			t.Errorf("parameter %s does not name its spec variation", spec.Name)
		}
	}
}

// A torn-tail or prefix target is always a PUT long enough for its cut:
// a DELETE frame is 30+len(key) bytes, shorter than most body cuts, and
// wal.after-record-prefix would never fire (review F1).
func TestMDLPrefixTargetIsALongEnoughPut(t *testing.T) {
	cfg := defaultMDLConfig(t)
	all := cfg
	all.DeletePercent = 100 // every drawn kind would be a DELETE
	for name, c := range map[string]mdlConfig{"default": cfg, "delete-percent=100": all} {
		for seed := uint64(0); seed < 200; seed++ {
			p, err := buildMDLPlan(seed, c)
			if err != nil {
				t.Fatal(err)
			}
			r := &mdlRun{cfg: c, gen: newGenFor(p)}
			r.keys = mdlKeySpace(r.gen, c.KeySpace)
			for _, s := range p.Steps {
				if s.Hook != failpoint.PrefixFailpoint && !s.TornTail {
					continue
				}
				for _, limit := range []int{-1, mutationValueCap(c.MemtableMaxBytes, s.AfterHits)} {
					m := r.drawTarget(s, limit)
					if m.Kind != "PUT" || walFrameLength(m) <= s.PrefixBytes {
						t.Fatalf("%s seed %d step %d (%s): target %s frame %d, cut %d",
							name, seed, s.Step, s.Hook, m.Kind, walFrameLength(m), s.PrefixBytes)
					}
				}
			}
		}
	}
}

// prepareRotation reaches any threshold the plan accepts within one pass
// over the key space, from any active MemTable below the threshold
// (review F2). The MemTable is simulated with entryBytes (CLAUDE.md §6).
func TestMDLRotationPutsReachEveryAcceptedThreshold(t *testing.T) {
	base := defaultMDLConfig(t)
	most := int64(base.KeySpace+len(edgeKeys)) * (32 + 1 + harness.MaxValueLength)
	for _, threshold := range []int64{1024, 16384, 45_000, 1 << 20, most} {
		cfg := base
		cfg.MemtableMaxBytes = threshold
		if err := validateMDLConfig(cfg); err != nil {
			t.Fatalf("threshold %d rejected: %v", threshold, err)
		}
		for seed := uint64(0); seed < 20; seed++ {
			r := &mdlRun{cfg: cfg, gen: harness.NewGen(seed)}
			r.keys = mdlKeySpace(r.gen, cfg.KeySpace)
			entries, logical := map[string]int64{}, int64(0)
			put := func(key string, value int) {
				e := 32 + int64(len(key)) + int64(value)
				logical += e - entries[key]
				entries[key] = e
			}
			// A seeded start below the threshold, as an interlude leaves it.
			g := r.gen.Rand()
			for _, k := range r.keys {
				if v := g.IntN(2048); logical+32+int64(len(k))+int64(v) < threshold {
					put(k, v)
				}
			}
			start, limit, reached := g.IntN(len(r.keys)), len(r.keys)+1, false
			for i := 0; i < limit && !reached; i++ {
				m := r.rotationPut(start + i)
				put(m.Key, len(m.Value))
				reached = logical >= threshold
			}
			if !reached {
				t.Fatalf("threshold %d seed %d: %d logical bytes after %d PUTs", threshold, seed, logical, limit)
			}
		}
	}
}
