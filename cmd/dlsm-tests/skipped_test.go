package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dlsm/test/scenarios"
)

// The runner never writes SKIPPED: every way a scenario can end (pass,
// failure, not implemented, panic, budget exceeded, interrupt, a rejected
// invocation, a failed setup) gives PASSED or FAILED (spec File 01 §25.3;
// CLAUDE.md §10-K6).
func TestRunnerNeverWritesSkipped(t *testing.T) {
	slow := sc("CP1-TST-005", func(ctx context.Context, env *scenarios.Env) error {
		<-ctx.Done()
		return ctx.Err()
	})
	slow.Budget = 50 * time.Millisecond
	reg := []scenarios.Scenario{
		sc("CP1-TST-001", pass),
		sc("CP1-TST-002", func(context.Context, *scenarios.Env) error { return errors.New("broken oracle") }),
		sc("CP1-TST-003", scenarios.NotImplemented),
		sc("CP1-TST-004", func(context.Context, *scenarios.Env) error { panic("boom") }),
		slow,
		sc("CP1-TST-006", func(context.Context, *scenarios.Env) error {
			return scenarios.Fail("coverage", "a hole in the coverage table")
		}),
	}
	check := func(name string, code int, path string) {
		t.Helper()
		r := readReport(t, path)
		if code == 0 {
			t.Fatalf("%s: exit 0", name)
		}
		if r.Summary.Skipped != 0 {
			t.Fatalf("%s: summary %+v", name, r.Summary)
		}
		for _, c := range r.Cases {
			if c.Status != StatusPassed && c.Status != StatusFailed {
				t.Fatalf("%s: %s has status %q", name, c.ID, c.Status)
			}
		}
	}

	opts := testOptions(t)
	code, _, _ := runT(t, reg, opts, "checkpoint-1", "--seed", "1")
	check("run", code, filepath.Join(opts.ReportsDir, "checkpoint-1-1.json"))

	// A rejected selection and a failed setup run nothing and still skip
	// nothing.
	opts = testOptions(t)
	code, _, _ = runT(t, reg, opts, "checkpoint-1", "--seed", "2", "--case", "CP1-TST-001", "--case", "CP1-NOP-999")
	check("unknown ID", code, filepath.Join(opts.ReportsDir, "checkpoint-1-2.json"))
	opts = testOptions(t)
	if err := os.Remove(opts.WorkRoot); err != nil {
		t.Fatal(err)
	}
	code, _, _ = runT(t, reg, opts, "checkpoint-1", "--seed", "3")
	check("setup", code, filepath.Join(opts.ReportsDir, "checkpoint-1-3.json"))
}

// A SKIPPED entry, however it got into a report, fails the suite: it is
// counted, and the exit code is 1 even when every other entry passed.
func TestSkippedEntryFailsTheSuite(t *testing.T) {
	for _, tc := range []struct {
		name     string
		statuses []string
		exit     int
		summary  Summary
	}{
		{"all passed", []string{StatusPassed, StatusPassed}, 0, Summary{Passed: 2}},
		{"one skipped", []string{StatusPassed, StatusSkipped}, 1, Summary{Passed: 1, Skipped: 1}},
		{"only skipped", []string{StatusSkipped}, 1, Summary{Skipped: 1}},
		{"unknown status", []string{StatusPassed, "OK"}, 1, Summary{Passed: 1, Skipped: 1}},
		{"no entries", nil, 1, Summary{}},
	} {
		rep := &Report{}
		for i, s := range tc.statuses {
			rep.Cases = append(rep.Cases, CaseResult{ID: "CP1-TST-00" + string(rune('1'+i)), Status: s})
		}
		r := &runner{report: rep}
		if got := r.exitCode(); got != tc.exit {
			t.Errorf("%s: exit %d, want %d", tc.name, got, tc.exit)
		}
		if rep.Summary != tc.summary {
			t.Errorf("%s: summary %+v, want %+v", tc.name, rep.Summary, tc.summary)
		}
	}
}

// CP1-MDL-002 runs under the suite budget (CLAUDE.md §10-K14; spec File
// 01 §26.1) and, before the engine exists, fails early in its start phase
// with a campaign report among its artifacts.
func TestMDL002BudgetAndEarlyFailure(t *testing.T) {
	opts := testOptions(t)
	opts.ConfigTemplate = filepath.Join("..", "..", "config", "cluster.json")
	code, _, _ := runT(t, scenarios.All(), opts, "checkpoint-1", "--case", "CP1-MDL-002", "--seed", "12345")
	if code != 1 {
		t.Fatalf("exit %d", code)
	}
	r := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-1-12345.json"))
	c := r.Cases[0]
	if c.ID != "CP1-MDL-002" || c.Status != StatusFailed || c.BudgetMs != (5*time.Minute).Milliseconds() || c.TimedOut {
		t.Fatalf("entry %+v", c)
	}
	if c.Phase != "start" || !strings.Contains(c.Diagnostic, "READY") {
		t.Fatalf("phase %q diagnostic %q", c.Phase, c.Diagnostic)
	}
	if c.Parameters["cycles"] != "50" || c.Parameters["recovery-repeats"] != "2" || c.LastAcceptedModel == nil {
		t.Fatalf("parameters %v model %s", c.Parameters, c.LastAcceptedModel)
	}
	found := false
	for _, p := range c.ArtifactPaths {
		found = found || strings.HasSuffix(p, "campaign.json")
	}
	if !found {
		t.Fatalf("artifactPaths %v", c.ArtifactPaths)
	}
	if !strings.Contains(c.Configuration.Reproduce, "--param CP1-MDL-002.cycles=50") {
		t.Fatalf("reproduce %q", c.Configuration.Reproduce)
	}
}
