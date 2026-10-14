package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dlsm/test/harness"
)

// fakeServeEnv selects how TestMain plays "dlsm serve": unset, it exits
// like a build without serve; "recovering", it stays alive in RECOVERING
// like "dlsm serve" before the storage engine exists (cmd/dlsm/serve.go).
const fakeServeEnv = "DLSM_MDL002_TEST_SERVE"

// TestMain doubles as "dlsm serve" before the storage engine exists. By
// default it prints that serve is not implemented and exits 1; with
// fakeServeEnv=recovering it answers /health/live 200 and every other
// admin request 503, forever. Either way the campaign must fail early, in
// its "start" phase, with a clear diagnostic and a full report of holes.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		if os.Getenv(fakeServeEnv) == "recovering" {
			os.Exit(fakeRecoveringServe(os.Args[2:]))
		}
		fmt.Fprintln(os.Stderr, "dlsm serve: not implemented yet")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// fakeRecoveringServe listens on standalone.adminPort of --config and
// never becomes ready.
func fakeRecoveringServe(args []string) int {
	var cfgPath string
	for _, a := range args {
		if v, ok := strings.CutPrefix(a, "--config="); ok {
			cfgPath = v
		}
	}
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	var cfg struct {
		Standalone struct {
			AdminPort int `json:"adminPort"`
		} `json:"standalone"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", cfg.Standalone.AdminPort))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Println(`{"level":"WARN","event":"engine.unavailable","lifecycle":"RECOVERING"}`)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/health/live" {
			_, _ = w.Write([]byte(`{"protocolVersion":1,"status":"OK","lifecycle":"RECOVERING"}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"ERROR","code":"NODE_NOT_READY","lifecycle":"RECOVERING"}`))
	})
	_ = http.Serve(ln, h)
	return 1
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

// "dlsm serve" that stays alive in RECOVERING (the build before the
// engine exists) fails the campaign in phase "start" after the readiness
// budget, not after the whole campaign budget, and names the state.
func TestMDL002FailsEarlyWhenServeStaysRecovering(t *testing.T) {
	t.Setenv(fakeServeEnv, "recovering")
	old := mdlReadyWait
	mdlReadyWait = 2 * time.Second
	t.Cleanup(func() { mdlReadyWait = old })

	c := newMDLCase(t)
	sc, _ := Lookup(All(), "CP1-MDL-002")
	params, err := ResolveParams(sc.Params, nil)
	if err != nil {
		t.Fatal(err)
	}
	env := NewEnv(c, 12345, params)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	began := time.Now()
	err = sc.Run(ctx, env)

	var f *Failure
	if !errors.As(err, &f) {
		t.Fatalf("Run = %v, want a *Failure", err)
	}
	if f.Phase != "start" || !strings.Contains(f.Diagnostic, "HTTP 503") || !strings.Contains(f.Diagnostic, "engine.unavailable") {
		t.Fatalf("failure %q: %q", f.Phase, f.Diagnostic)
	}
	if ctx.Err() != nil || time.Since(began) > 30*time.Second {
		t.Fatalf("the start waited %v, not the readiness budget", time.Since(began))
	}
	if rep := readCampaign(t, c); rep.Result != resultFailed || !strings.Contains(rep.Failure, "start") {
		t.Fatalf("report result %s failure %q", rep.Result, rep.Failure)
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
