package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dlsm/test/harness"
)

// TestMain doubles as "dlsm serve" the way it is today, before the
// storage engine exists: it prints that serve is not implemented and
// exits 1 (cmd/dlsm/main.go). The campaign must then fail early, in its
// "start" phase, with a clear diagnostic and a full report of the holes.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		fmt.Fprintln(os.Stderr, "dlsm serve: not implemented yet")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func newMDLCase(t *testing.T) *harness.Case {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	c, err := harness.NewCase(harness.CaseConfig{
		CaseID:         "CP1-MDL-002",
		Seed:           12345,
		RunID:          "run-test",
		WorkRoot:       filepath.Join(root, "work"),
		ArtifactsRoot:  filepath.Join(root, "artifacts"),
		DlsmBinary:     bin,
		ConfigTemplate: filepath.Join("..", "..", "config", "cluster.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Cleanup(context.Background()) })
	return c
}

func readCampaign(t *testing.T, c *harness.Case) campaignReport {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(c.ArtifactDir(), mdlCampaignArt))
	if err != nil {
		t.Fatal(err)
	}
	var rep campaignReport
	if err := json.Unmarshal(data, &rep); err != nil {
		t.Fatal(err)
	}
	return rep
}

func TestMDL002FailsEarlyWithoutEngine(t *testing.T) {
	c := newMDLCase(t)
	sc, _ := Lookup(All(), "CP1-MDL-002")
	params, err := ResolveParams(sc.Params, nil)
	if err != nil {
		t.Fatal(err)
	}
	env := NewEnv(c, 12345, params)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	began := time.Now()
	err = sc.Run(ctx, env)

	var f *Failure
	if !errors.As(err, &f) {
		t.Fatalf("Run = %v, want a *Failure", err)
	}
	if f.Phase != "start" || !strings.Contains(f.Diagnostic, "code 1") || !strings.Contains(f.Diagnostic, "not implemented yet") {
		t.Fatalf("failure %q: %q", f.Phase, f.Diagnostic)
	}
	if time.Since(began) > 15*time.Second {
		t.Fatal("the early failure waited for a deadline instead of the exit")
	}
	if env.Progress().Phase != "start" {
		t.Fatalf("phase %q", env.Progress().Phase)
	}

	rep := readCampaign(t, c)
	if rep.Result != resultFailed || !strings.Contains(rep.Failure, "start") || rep.Seed != "12345" {
		t.Fatalf("report result %s failure %q seed %s", rep.Result, rep.Failure, rep.Seed)
	}
	if len(rep.Plan.Steps) == 0 || rep.Plan.CrashCycles < 50 {
		t.Fatalf("plan not reported: %d steps, %d cycles", len(rep.Plan.Steps), rep.Plan.CrashCycles)
	}
	// Nothing ran, so every requirement is a hole, reported in the table.
	if len(rep.Holes) != 21+3+2+8+5+6+1 || rep.CrashCycles != 0 {
		t.Fatalf("%d holes, %d cycles", len(rep.Holes), rep.CrashCycles)
	}
	parts := map[string]int{}
	for _, it := range rep.Coverage {
		parts[it.Part]++
		if it.Covered {
			t.Fatalf("covered without evidence: %+v", it)
		}
	}
	if parts[partCrash] != 21+3+2+1 || parts[partIOError] != 8 || parts[partCorruption] != 5 || parts[partGuard] != 6 {
		t.Fatalf("coverage parts %v", parts)
	}
	found := false
	for _, p := range c.ArtifactPaths() {
		found = found || strings.HasSuffix(p, mdlCampaignArt)
	}
	if !found {
		t.Fatalf("campaign.json not in artifactPaths %v", c.ArtifactPaths())
	}
}

// A run whose cycles all passed but left a requirement without evidence
// fails in phase "coverage": a hole is never a skip.
func TestMDL002HoleFailsAPassingRun(t *testing.T) {
	c := newMDLCase(t)
	cfg := mdlConfig{Cycles: 50}
	r := &mdlRun{env: NewEnv(c, 1, Params{}), c: c, cfg: cfg, cov: newCoverage(cfg.Cycles),
		rep: &campaignReport{SchemaVersion: 1, Cycles: []*cycleRecord{}}}
	err := r.finish(nil)
	var f *Failure
	if !errors.As(err, &f) || f.Phase != "coverage" {
		t.Fatalf("finish = %v", err)
	}
	if rep := readCampaign(t, c); rep.Result != resultFailed || len(rep.Holes) == 0 {
		t.Fatalf("report %s holes %v", rep.Result, rep.Holes)
	}

	// With every requirement covered the same finish passes.
	full, err := buildMDLPlan(3, defaultMDLConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	r.cov = planCoverage(full)
	r.cycle = full.CrashCycles
	if err := r.finish(nil); err != nil {
		t.Fatalf("complete coverage: %v", err)
	}
	if rep := readCampaign(t, c); rep.Result != resultPassed || len(rep.Holes) != 0 {
		t.Fatalf("report %s holes %v", rep.Result, rep.Holes)
	}
	// An earlier failure stays the failure.
	cause := Fail("step-001/CRASH/wal.before-append/restart", "x")
	if err := r.finish(cause); err != cause {
		t.Fatalf("finish replaced the failure: %v", err)
	}
}
