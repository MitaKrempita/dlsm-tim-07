package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dlsm/test/scenarios"
)

func testOptions(t *testing.T) options {
	t.Helper()
	root := t.TempDir()
	work := filepath.Join(root, "work")
	if err := os.Mkdir(work, 0o755); err != nil {
		t.Fatal(err)
	}
	return options{
		WorkRoot:       work,
		ReportsDir:     filepath.Join(root, "reports"),
		DlsmBinary:     "/nonexistent/dlsm",
		ConfigTemplate: "/nonexistent/cluster.json",
		RunID:          "test-run",
		Grace:          2 * time.Second,
	}
}

func runWith(t *testing.T, ctx context.Context, reg []scenarios.Scenario, opts options, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(ctx, args, &out, &errOut, reg, opts)
	return code, out.String(), errOut.String()
}

func runT(t *testing.T, reg []scenarios.Scenario, opts options, args ...string) (int, string, string) {
	t.Helper()
	return runWith(t, context.Background(), reg, opts, args...)
}

func readReport(t *testing.T, path string) Report {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("report: %v", err)
	}
	var r Report
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatalf("report: %v", err)
	}
	return r
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func sc(caseID string, run scenarios.RunFunc) scenarios.Scenario {
	return scenarios.Scenario{ID: caseID, Title: "test " + caseID, Owner: "Fića", Run: run}
}

func pass(context.Context, *scenarios.Env) error { return nil }

func TestListPrintsThe33IDs(t *testing.T) {
	opts := testOptions(t)
	code, out, errOut := runT(t, scenarios.All(), opts, "checkpoint-1", "--list")
	if code != 0 {
		t.Fatalf("exit %d, stderr %s", code, errOut)
	}
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 33 {
		t.Fatalf("%d lines:\n%s", len(lines), out)
	}
	for i, s := range scenarios.All() {
		if lines[i] != s.ID {
			t.Errorf("line %d: %q, want %q", i, lines[i], s.ID)
		}
	}
	if fileExists(opts.ReportsDir) {
		t.Error("--list wrote a report")
	}
}

func TestUsageErrors(t *testing.T) {
	for name, args := range map[string][]string{
		"no suite":          {},
		"flag first":        {"--list"},
		"other suite":       {"checkpoint-3", "--list"},
		"no seed":           {"checkpoint-1"},
		"no seed with case": {"checkpoint-1", "--case", "CP1-WAL-005"},
		"bad seed":          {"checkpoint-1", "--seed", "-1"},
		"seed too large":    {"checkpoint-1", "--seed", "18446744073709551616"},
		"seed twice":        {"checkpoint-1", "--seed", "1", "--seed", "2"},
		"list with seed":    {"checkpoint-1", "--list", "--seed", "1"},
		"unknown flag":      {"checkpoint-1", "--seed", "1", "--nope"},
		"extra argument":    {"checkpoint-1", "--seed", "1", "extra"},
		"bad run id":        {"checkpoint-1", "--seed", "1", "--run-id", "a/b"},
	} {
		opts := testOptions(t)
		code, _, errOut := runT(t, scenarios.All(), opts, args...)
		if code != 2 {
			t.Errorf("%s: exit %d, want 2", name, code)
		}
		if errOut == "" {
			t.Errorf("%s: no message", name)
		}
		if fileExists(opts.ReportsDir) {
			t.Errorf("%s: wrote a report without a seed", name)
		}
	}
}

func TestOneCaseNotImplemented(t *testing.T) {
	opts := testOptions(t)
	// The registry entry keeps its owner; its body and parameters are
	// cleared, so the test does not depend on which scenarios are written.
	list := scenarios.All()
	for i := range list {
		if list[i].ID == "CP1-WAL-005" {
			list[i].Run, list[i].Params = scenarios.NotImplemented, nil
		}
	}
	code, out, _ := runT(t, list, opts, "checkpoint-1", "--case", "CP1-WAL-005", "--seed", "12345")
	if code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	path := filepath.Join(opts.ReportsDir, "checkpoint-1-12345.json")
	if !strings.Contains(out, path) {
		t.Errorf("output does not name the report:\n%s", out)
	}
	r := readReport(t, path)
	if r.SchemaVersion != 1 || r.Suite != "checkpoint-1" || r.Seed != "12345" || r.RunID != "test-run" {
		t.Fatalf("header %+v", r)
	}
	if len(r.SelectedCaseIDs) != 1 || r.SelectedCaseIDs[0] != "CP1-WAL-005" || len(r.Cases) != 1 {
		t.Fatalf("selection %v, %d cases", r.SelectedCaseIDs, len(r.Cases))
	}
	c := r.Cases[0]
	if c.ID != "CP1-WAL-005" || c.Status != StatusFailed || c.Phase != PhaseNotImplemented || c.Seed != "12345" {
		t.Fatalf("case %+v", c)
	}
	if !strings.Contains(c.Diagnostic, "Paja") || c.BudgetMs != 90000 || c.Parameters == nil {
		t.Fatalf("case %+v", c)
	}
	trace := filepath.Join(opts.ReportsDir, "artifacts", "12345", "test-run", "CP1-WAL-005", "trace.json")
	if len(c.ArtifactPaths) == 0 || c.ArtifactPaths[0] != trace || !fileExists(trace) {
		t.Fatalf("artifactPaths %v", c.ArtifactPaths)
	}
	if c.Configuration == nil || c.Configuration.Reproduce != "./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345" {
		t.Fatalf("configuration %+v", c.Configuration)
	}
	if r.Summary != (Summary{Failed: 1}) {
		t.Fatalf("summary %+v", r.Summary)
	}
	if fileExists(filepath.Join(opts.WorkRoot, "test-run")) {
		t.Error("work directory of the run was not removed")
	}
}

func TestFullSuiteHasAnEntryPerID(t *testing.T) {
	opts := testOptions(t)
	code, out, _ := runT(t, scenarios.All(), opts, "checkpoint-1", "--seed", "7")
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-7.json"))
	if len(r.Cases) != 33 || len(r.SelectedCaseIDs) != 33 {
		t.Fatalf("%d cases, %d selected", len(r.Cases), len(r.SelectedCaseIDs))
	}
	// Scenarios with a body fail here in their own early phase (no engine,
	// no config template); the rest are not implemented yet.
	implemented := map[string]bool{
		"CP1-MDL-001": true,
		"CP1-MDL-002": true,
		"CP1-WAL-001": true,
		"CP1-WAL-002": true,
		"CP1-WAL-003": true,
		"CP1-WAL-004": true,
		"CP1-WAL-005": true,
		"CP1-WAL-006": true,
		"CP1-WAL-007": true,
		"CP1-WAL-008": true,
		"CP1-FLS-001": true,
		"CP1-FLS-002": true,
		"CP1-FLS-003": true,
		"CP1-FLS-004": true,
		"CP1-FLS-005": true,
		"CP1-FLS-006": true,
		"CP1-FLS-007": true,
		"CP1-CMP-001": true,
		"CP1-CMP-002": true,
		"CP1-CMP-003": true,
		"CP1-CMP-004": true,
		"CP1-CMP-005": true,
		"CP1-API-001": true,
		"CP1-API-002": true,
		"CP1-API-004": true,
		"CP1-API-005": true,
		"CP1-API-003": true,
		"CP1-SST-001": true,
		"CP1-SST-002": true,
		"CP1-SST-003": true,
		"CP1-SST-004": true,
		"CP1-SST-005": true,
		"CP1-SST-006": true,
	}
	for i, s := range scenarios.All() {
		c := r.Cases[i]
		if c.ID != s.ID || r.SelectedCaseIDs[i] != s.ID || c.Status != StatusFailed ||
			(c.Phase == PhaseNotImplemented) == implemented[s.ID] {
			t.Errorf("entry %d: %+v", i, c)
		}
		if len(c.ArtifactPaths) == 0 || !fileExists(c.ArtifactPaths[0]) {
			t.Errorf("%s: no trace", s.ID)
		}
	}
	if r.Cases[32].Parameters["cycles"] != "50" || r.Cases[31].Parameters["operations"] != "10000" {
		t.Errorf("default parameters missing: %v %v", r.Cases[31].Parameters, r.Cases[32].Parameters)
	}
	if strings.Count(out, "FAILED") != 33 {
		t.Errorf("output:\n%s", out)
	}
}

func TestSeedIsCanonicalInReportName(t *testing.T) {
	opts := testOptions(t)
	runT(t, []scenarios.Scenario{sc("CP1-TST-001", pass)}, opts, "checkpoint-1", "--seed", "007")
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-7.json"))
	if r.Seed != "7" || r.Cases[0].Seed != "7" {
		t.Fatalf("seed %q / %q", r.Seed, r.Cases[0].Seed)
	}
	opts = testOptions(t)
	runT(t, []scenarios.Scenario{sc("CP1-TST-001", pass)}, opts, "checkpoint-1", "--seed", "18446744073709551615")
	readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-18446744073709551615.json"))
}

func TestAllPassedExitsZero(t *testing.T) {
	opts := testOptions(t)
	reg := []scenarios.Scenario{sc("CP1-TST-001", pass), sc("CP1-TST-002", pass)}
	code, _, errOut := runT(t, reg, opts, "checkpoint-1", "--seed", "1")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-1.json"))
	for _, c := range r.Cases {
		if c.Status != StatusPassed || c.Phase != "" || c.Configuration != nil || len(c.ArtifactPaths) == 0 || !fileExists(c.ArtifactPaths[0]) {
			t.Errorf("entry %+v", c)
		}
	}
}

func TestOneFailureMakesExitNonZero(t *testing.T) {
	opts := testOptions(t)
	reg := []scenarios.Scenario{sc("CP1-TST-001", pass), sc("CP1-TST-002", func(context.Context, *scenarios.Env) error {
		return errors.New("value mismatch")
	})}
	code, _, _ := runT(t, reg, opts, "checkpoint-1", "--seed", "1")
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-1.json"))
	if r.Cases[0].Status != StatusPassed || r.Cases[1].Status != StatusFailed || r.Cases[1].Phase != scenarios.PhaseRun {
		t.Fatalf("cases %+v", r.Cases)
	}
}

func TestFailureCarriesProgress(t *testing.T) {
	opts := testOptions(t)
	reg := []scenarios.Scenario{sc("CP1-TST-001", func(_ context.Context, env *scenarios.Env) error {
		env.Phase("restart")
		env.OraclePassed("model before crash")
		env.RecordID("manifestGeneration", "4")
		env.RecordOperation(17)
		if err := env.RecordModel([]string{"with", "without"}); err != nil {
			return err
		}
		if _, err := env.Case.SaveArtifact("inspect-wal.txt", []byte("CORRUPT\n")); err != nil {
			return err
		}
		return scenarios.Fail("oracle", "key k: want 3 bytes, got NOT_FOUND")
	})}
	runT(t, reg, opts, "checkpoint-1", "--seed", "9")
	c := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-9.json")).Cases[0]
	if c.Phase != "oracle" || c.Diagnostic != "key k: want 3 bytes, got NOT_FOUND" || c.LastPassedOracle != "model before crash" {
		t.Fatalf("entry %+v", c)
	}
	var model bytes.Buffer
	if err := json.Compact(&model, c.LastAcceptedModel); err != nil {
		t.Fatal(err)
	}
	if c.RelevantIDs["manifestGeneration"] != "4" || c.OperationIndex == nil || *c.OperationIndex != 17 || model.String() != `["with","without"]` {
		t.Fatalf("entry %+v", c)
	}
	if len(c.ArtifactPaths) != 2 || !strings.HasSuffix(c.ArtifactPaths[1], "inspect-wal.txt") {
		t.Fatalf("artifactPaths %v", c.ArtifactPaths)
	}
	data, err := os.ReadFile(c.ArtifactPaths[0])
	if err != nil || !strings.Contains(string(data), "phase restart") || !strings.Contains(string(data), "oracle passed: model before crash") {
		t.Fatalf("trace %s %v", data, err)
	}
}

func TestBudgetExceeded(t *testing.T) {
	opts := testOptions(t)
	slow := sc("CP1-TST-001", func(ctx context.Context, env *scenarios.Env) error {
		env.Phase("wait-for-token")
		<-ctx.Done()
		return ctx.Err()
	})
	slow.Budget = 50 * time.Millisecond
	reg := []scenarios.Scenario{slow, sc("CP1-TST-002", pass)}
	code, _, _ := runT(t, reg, opts, "checkpoint-1", "--seed", "3")
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-3.json"))
	c := r.Cases[0]
	if c.Status != StatusFailed || !c.TimedOut || c.Phase != "wait-for-token" || !strings.Contains(c.Diagnostic, "budget of 50ms exceeded") || c.BudgetMs != 50 {
		t.Fatalf("entry %+v", c)
	}
	if r.Cases[1].Status != StatusPassed {
		t.Fatalf("the next scenario did not run: %+v", r.Cases[1])
	}
}

func TestStuckScenarioIsAbandoned(t *testing.T) {
	opts := testOptions(t)
	opts.Grace = 50 * time.Millisecond
	unblock := make(chan struct{})
	t.Cleanup(func() { close(unblock) })
	stuck := sc("CP1-TST-001", func(context.Context, *scenarios.Env) error {
		<-unblock // ignores its context
		return nil
	})
	stuck.Budget = 50 * time.Millisecond
	code, _, _ := runT(t, []scenarios.Scenario{stuck, sc("CP1-TST-002", pass)}, opts, "checkpoint-1", "--seed", "3")
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-3.json"))
	if c := r.Cases[0]; !c.TimedOut || !strings.Contains(c.Diagnostic, "abandoned") {
		t.Fatalf("entry %+v", c)
	}
	if r.Cases[1].Status != StatusPassed {
		t.Fatalf("suite stopped: %+v", r.Cases[1])
	}
}

func TestPanicIsAFailure(t *testing.T) {
	opts := testOptions(t)
	reg := []scenarios.Scenario{sc("CP1-TST-001", func(context.Context, *scenarios.Env) error { panic("boom") })}
	code, _, _ := runT(t, reg, opts, "checkpoint-1", "--seed", "1")
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
	c := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-1.json")).Cases[0]
	if c.Status != StatusFailed || !strings.Contains(c.Diagnostic, "panic: boom") {
		t.Fatalf("entry %+v", c)
	}
	found := false
	for _, p := range c.ArtifactPaths {
		found = found || strings.HasSuffix(p, "panic.txt")
	}
	if !found {
		t.Fatalf("no panic.txt in %v", c.ArtifactPaths)
	}
}

func TestReportExistsWhileScenarioRuns(t *testing.T) {
	opts := testOptions(t)
	path := filepath.Join(opts.ReportsDir, "checkpoint-1-5.json")
	var during Report
	reg := []scenarios.Scenario{sc("CP1-TST-001", func(context.Context, *scenarios.Env) error {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return json.Unmarshal(data, &during)
	})}
	if code, _, _ := runT(t, reg, opts, "checkpoint-1", "--seed", "5"); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if len(during.Cases) != 1 || during.Cases[0].Status != StatusFailed || during.Cases[0].Phase != PhaseNotRun {
		t.Fatalf("report during the run: %+v", during.Cases)
	}
	// A runner that dies now still leaves a trace named by the entry.
	if p := during.Cases[0].ArtifactPaths; len(p) != 1 || !strings.HasSuffix(p[0], filepath.Join("CP1-TST-001", "trace.json")) {
		t.Fatalf("artifactPaths during the run: %v", p)
	}
}

func TestUnknownCaseWritesReportAndRunsNothing(t *testing.T) {
	opts := testOptions(t)
	ran := false
	reg := []scenarios.Scenario{sc("CP1-TST-001", func(context.Context, *scenarios.Env) error { ran = true; return nil })}
	code, _, errOut := runT(t, reg, opts, "checkpoint-1", "--seed", "4", "--case", "CP1-TST-001", "--case", "CP1-NOP-999")
	if code != 2 || ran {
		t.Fatalf("exit %d, ran %v", code, ran)
	}
	if !strings.Contains(errOut, "CP1-NOP-999") {
		t.Errorf("stderr %s", errOut)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-4.json"))
	if len(r.Cases) != 2 || r.Cases[0].Phase != PhaseConfiguration || r.Cases[1].Phase != PhaseSelection {
		t.Fatalf("cases %+v", r.Cases)
	}
	if len(r.Cases[0].ArtifactPaths) != 1 || !fileExists(r.Cases[0].ArtifactPaths[0]) || len(r.Cases[1].ArtifactPaths) != 0 {
		t.Fatalf("artifactPaths %v / %v", r.Cases[0].ArtifactPaths, r.Cases[1].ArtifactPaths)
	}
}

func TestDuplicateCaseRunsOnce(t *testing.T) {
	opts := testOptions(t)
	runs := 0
	reg := []scenarios.Scenario{sc("CP1-TST-001", func(context.Context, *scenarios.Env) error { runs++; return nil })}
	code, _, _ := runT(t, reg, opts, "checkpoint-1", "--seed", "4", "--case", "CP1-TST-001", "--case", "CP1-TST-001")
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-4.json"))
	if code != 0 || runs != 1 || len(r.Cases) != 1 || len(r.SelectedCaseIDs) != 1 {
		t.Fatalf("exit %d, runs %d, %d cases", code, runs, len(r.Cases))
	}
}

func paramRegistry(got map[string]int64) []scenarios.Scenario {
	mk := func(caseID string, specs ...scenarios.ParamSpec) scenarios.Scenario {
		s := sc(caseID, func(_ context.Context, env *scenarios.Env) error {
			for _, p := range specs {
				got[caseID+"."+p.Name] = env.Params.Int(p.Name)
			}
			return nil
		})
		s.Params = specs
		return s
	}
	cycles := scenarios.ParamSpec{Name: "cycles", Kind: scenarios.IntParam, Default: "50", Min: 1, Max: 100}
	prefix := scenarios.ParamSpec{Name: "prefix-bytes", Kind: scenarios.IntParam, Default: "8", Min: 1, Max: 30}
	return []scenarios.Scenario{mk("CP1-TST-001", cycles), mk("CP1-TST-002", cycles, prefix), mk("CP1-TST-003")}
}

func TestParamsAppliedAndReported(t *testing.T) {
	opts := testOptions(t)
	got := map[string]int64{}
	code, _, errOut := runT(t, paramRegistry(got), opts, "checkpoint-1", "--seed", "2",
		"--param", "cycles=60", "--param", "CP1-TST-002.prefix-bytes=3")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if got["CP1-TST-001.cycles"] != 60 || got["CP1-TST-002.cycles"] != 60 || got["CP1-TST-002.prefix-bytes"] != 3 {
		t.Fatalf("values %v", got)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-2.json"))
	if r.Cases[1].Parameters["prefix-bytes"] != "3" || r.Cases[0].Parameters["cycles"] != "60" || len(r.Cases[2].Parameters) != 0 {
		t.Fatalf("parameters %v %v %v", r.Cases[0].Parameters, r.Cases[1].Parameters, r.Cases[2].Parameters)
	}
	if len(r.Configuration.ParameterOverrides) != 2 {
		t.Fatalf("overrides %v", r.Configuration.ParameterOverrides)
	}
}

func TestDefaultsWithoutParam(t *testing.T) {
	opts := testOptions(t)
	got := map[string]int64{}
	if code, _, _ := runT(t, paramRegistry(got), opts, "checkpoint-1", "--seed", "2"); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if got["CP1-TST-001.cycles"] != 50 || got["CP1-TST-002.prefix-bytes"] != 8 {
		t.Fatalf("values %v", got)
	}
}

func TestBadParamsRejectedBeforeRunning(t *testing.T) {
	for name, args := range map[string][]string{
		"unknown name":            {"--param", "nope=1"},
		"undeclared in selection": {"--case", "CP1-TST-003", "--param", "cycles=5"},
		"unselected scope":        {"--case", "CP1-TST-001", "--param", "CP1-TST-002.cycles=5"},
		"scoped unknown":          {"--param", "CP1-TST-001.prefix-bytes=5"},
		"out of range":            {"--param", "cycles=0"},
		"not a number":            {"--param", "cycles=many"},
		"no equals":               {"--param", "cycles"},
		"given twice":             {"--param", "cycles=5", "--param", "CP1-TST-001.cycles=6"},
	} {
		opts := testOptions(t)
		got := map[string]int64{}
		code, _, errOut := runT(t, paramRegistry(got), opts, append([]string{"checkpoint-1", "--seed", "6"}, args...)...)
		if code != 2 || len(got) != 0 {
			t.Errorf("%s: exit %d, ran %v", name, code, got)
			continue
		}
		if errOut == "" {
			t.Errorf("%s: no message", name)
		}
		r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-6.json"))
		for _, c := range r.Cases {
			if c.Status != StatusFailed || c.Phase != PhaseConfiguration || c.Configuration == nil {
				t.Errorf("%s: entry %+v", name, c)
			}
		}
	}
}

func TestMissingWorkRootFailsSetupWithReport(t *testing.T) {
	opts := testOptions(t)
	opts.WorkRoot = filepath.Join(opts.WorkRoot, "not-mounted")
	ran := false
	reg := []scenarios.Scenario{sc("CP1-TST-001", func(context.Context, *scenarios.Env) error { ran = true; return nil })}
	code, _, _ := runT(t, reg, opts, "checkpoint-1", "--seed", "8")
	if code != 1 || ran {
		t.Fatalf("exit %d, ran %v", code, ran)
	}
	c := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-8.json")).Cases[0]
	if c.Phase != PhaseSetup || !strings.Contains(c.Diagnostic, "not-mounted") || len(c.ArtifactPaths) != 1 {
		t.Fatalf("entry %+v", c)
	}
	if fileExists(opts.WorkRoot) {
		t.Fatal("runner created the work root")
	}
}

func TestInterruptStopsTheSuite(t *testing.T) {
	opts := testOptions(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran2 := false
	reg := []scenarios.Scenario{
		sc("CP1-TST-001", func(sctx context.Context, env *scenarios.Env) error {
			env.Phase("load")
			cancel() // as SIGINT would
			<-sctx.Done()
			return sctx.Err()
		}),
		sc("CP1-TST-002", func(context.Context, *scenarios.Env) error { ran2 = true; return nil }),
	}
	code, _, _ := runWith(t, ctx, reg, opts, "checkpoint-1", "--seed", "1")
	if code != 1 || ran2 {
		t.Fatalf("exit %d, second ran %v", code, ran2)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-1.json"))
	if c := r.Cases[0]; c.Phase != "load" || !strings.Contains(c.Diagnostic, "interrupted") || c.TimedOut {
		t.Fatalf("entry %+v", c)
	}
	if c := r.Cases[1]; c.Phase != PhaseNotRun || len(c.ArtifactPaths) != 1 || !strings.Contains(c.Diagnostic, "interrupted before this scenario ran") || c.Configuration == nil {
		t.Fatalf("entry %+v", c)
	}
}

func TestReproduceCommand(t *testing.T) {
	got := reproduceCommand(Suite, "CP1-MDL-002", 12345, map[string]string{"cycles": "60", "a": "x"})
	want := "./dbctl test checkpoint-1 --case CP1-MDL-002 --seed 12345 --param CP1-MDL-002.a=x --param CP1-MDL-002.cycles=60"
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// writeData puts one file into a new subcase's data directory, as a
// scenario does before a crash.
func writeData(env *scenarios.Env) error {
	sub, err := env.Case.Subcase("main")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(sub.DataDir, "node.json"), []byte(`{"nodeId":"standalone"}`), 0o644)
}

func TestFailedCaseKeepsItsData(t *testing.T) {
	failing := sc("CP1-TST-001", func(_ context.Context, env *scenarios.Env) error {
		if err := writeData(env); err != nil {
			return err
		}
		return errors.New("value mismatch")
	})
	slow := sc("CP1-TST-002", func(ctx context.Context, env *scenarios.Env) error {
		if err := writeData(env); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	slow.Budget = 50 * time.Millisecond
	panicking := sc("CP1-TST-003", func(_ context.Context, env *scenarios.Env) error {
		if err := writeData(env); err != nil {
			return err
		}
		panic("boom")
	})
	passing := sc("CP1-TST-004", func(_ context.Context, env *scenarios.Env) error { return writeData(env) })
	opts := testOptions(t)
	if code, _, _ := runT(t, []scenarios.Scenario{failing, slow, panicking, passing}, opts, "checkpoint-1", "--seed", "11"); code != 1 {
		t.Fatalf("exit %d", code)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-11.json"))
	for _, c := range r.Cases[:3] {
		var index string
		for _, p := range c.ArtifactPaths {
			if strings.HasSuffix(p, "data-snapshot.json") {
				index = p
			}
		}
		if c.Status != StatusFailed || index == "" {
			t.Errorf("%s: status %s, artifactPaths %v", c.ID, c.Status, c.ArtifactPaths)
			continue
		}
		copied := filepath.Join(filepath.Dir(index), "data-snapshot", "main", "data", "node.json")
		if data, err := os.ReadFile(copied); err != nil || string(data) != `{"nodeId":"standalone"}` {
			t.Errorf("%s: copy %q, %v", c.ID, data, err)
		}
	}
	if c := r.Cases[3]; c.Status != StatusPassed || len(c.ArtifactPaths) != 1 {
		t.Errorf("passed entry %+v", c)
	}
	if fileExists(filepath.Join(opts.WorkRoot, "test-run")) {
		t.Error("work directory of the run was not removed")
	}
}

func TestEarlierReportKeepsItsOwnTrace(t *testing.T) {
	opts := testOptions(t)
	reg := []scenarios.Scenario{sc("CP1-TST-001", pass)}
	runT(t, reg, opts, "checkpoint-1", "--seed", "1")
	opts.RunID = "test-run-2"
	runT(t, reg, opts, "checkpoint-1", "--seed", "2")
	for _, seed := range []string{"1", "2"} {
		c := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-"+seed+".json")).Cases[0]
		data, err := os.ReadFile(c.ArtifactPaths[0])
		if err != nil {
			t.Fatal(err)
		}
		var trace struct {
			Seed string `json:"seed"`
		}
		if err := json.Unmarshal(data, &trace); err != nil || trace.Seed != seed {
			t.Fatalf("report of seed %s names %s with seed %q (%v)", seed, c.ArtifactPaths[0], trace.Seed, err)
		}
	}
}

func TestInvalidRegistryIsRejected(t *testing.T) {
	opts := testOptions(t)
	reg := []scenarios.Scenario{sc("CP1-TST-001", pass), sc("CP1-TST-001", pass)}
	if code, _, _ := runT(t, reg, opts, "checkpoint-1", "--list"); code != 2 {
		t.Fatalf("exit %d", code)
	}
}

// TestResultWinsOverExpiredBudget: a scenario that returned exactly when
// its budget ran out has a result, and that result decides the entry.
// select picks among ready cases at random, so one try is not enough.
func TestResultWinsOverExpiredBudget(t *testing.T) {
	expired := make(chan struct{})
	close(expired)
	for i := range 200 {
		done := make(chan error, 1)
		done <- nil
		returned, err := awaitScenario(done, expired)
		if !returned || err != nil {
			t.Fatalf("try %d: returned %v, err %v; the result must win", i, returned, err)
		}
	}
	returned, err := awaitScenario(make(chan error, 1), expired)
	if returned || err != nil {
		t.Fatalf("no result: returned %v, err %v", returned, err)
	}
}
