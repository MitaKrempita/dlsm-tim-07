package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
)

func TestClusterHostStages(t *testing.T) {
	const first, second = "CP2-RTE-005", "CP2-REP-001"
	for _, mode := range []string{"pass", "mixed", "missing", "duplicate", "seed", "case-seed", "wrong-run", "cleanup", "timeout", "interrupted", "worker-error", "bootstrap", "coverage"} {
		t.Run(mode, func(t *testing.T) {
			opts := testOptions(t)
			path := reportPath(opts.ReportsDir, clusterSuite, 42)
			root := artifactsRoot(opts.ReportsDir, 42, opts.RunID)
			reg := []scenarios.Scenario{sc(first, pass), sc(second, pass)}
			if mode == "bootstrap" || mode == "coverage" {
				reg[1].RequiredCoverage = []string{"required"}
			}
			if mode == "mixed" {
				reg[1].Run = scenarios.NotImplemented
			}
			args := []string{clusterSuite, "--case", second, "--seed", "42", "--case", first, "--case", first}
			inv, err := parseArgs(args, opts, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			execute := func(stage string, want int) string {
				t.Helper()
				t.Setenv("DLSM_TESTS_STAGE", stage)
				var out, diagnostics bytes.Buffer
				r := &runner{ctx: ctx, inv: inv, registry: reg, stdout: &out, stderr: &diagnostics, artifactsRoot: root, path: path}
				if code := r.execute(args); code != want {
					t.Fatalf("%s exit %d want %d: %s %s", stage, code, want, out.String(), diagnostics.String())
				}
				return out.String()
			}
			plan := strings.Fields(execute("plan", 0))
			if len(plan) != 5 || plan[0] != "run" || plan[2] != "42" || plan[3] != first || plan[4] != second {
				t.Fatalf("plan %v", plan)
			}
			t.Setenv("DLSM_TESTS_DEADLINE", plan[1])
			t.Setenv("DLSM_TESTS_PROJECT", "project-a")
			execute(first, 0)
			initial := readReport(t, path)
			if initial.Summary.Failed != 2 || initial.Cases[0].Phase != PhaseNotRun {
				t.Fatal("worker overwrote suite report")
			}
			t.Setenv("DLSM_TESTS_PROJECT", "project-b")
			host := first + "=0 " + second + "="
			switch mode {
			case "bootstrap":
				host += "bootstrap"
			case "missing":
				host += "setup"
			case "mixed":
				execute(second, 1)
				host += "1"
			case "timeout":
				t.Setenv("DLSM_TESTS_DEADLINE", "1")
				execute(second, 1)
				host += "1"
			default:
				execute(second, 0)
				file := filepath.Join(root, second, "result.json")
				part := readReport(t, file)
				host += "0"
				switch mode {
				case "duplicate":
					part.Cases = append(part.Cases, part.Cases[0])
				case "wrong-run":
					part.RunID = "old"
				case "seed":
					part.Seed = "41"
				case "case-seed":
					part.Cases[0].Seed = "41"
				case "cleanup":
					host = first + "=0 " + second + "=cleanup"
				case "interrupted":
					host = first + "=0"
				case "worker-error":
					host = first + "=0 " + second + "=125"
				}
				if err := harness.WriteJSONFile(file, part); err != nil {
					t.Fatal(err)
				}
			}
			tracePath := filepath.Join(root, second, "bootstrap-0.json")
			if err := harness.NewTrace(second, 42, opts.RunID).WriteFile(tracePath); err != nil {
				t.Fatal(err)
			}
			t.Setenv("DLSM_TESTS_OUTCOMES", host)
			failed := 1
			if mode == "pass" {
				failed = 0
			}
			execute("merge", failed)
			report := readReport(t, path)
			if len(report.Cases) != 2 || !reflect.DeepEqual(report.SelectedCaseIDs, []string{first, second}) ||
				report.Summary != (Summary{Passed: 2 - failed, Failed: failed}) {
				t.Fatalf("merged %+v", report)
			}
			a, b := report.Cases[0], report.Cases[1]
			if mode == "bootstrap" || mode == "coverage" {
				if n, ok := b.Cluster.Coverage["required"]; !ok || n != 0 {
					t.Fatal("missing coverage on failure", b)
				}
				if mode == "bootstrap" && (!strings.Contains(b.Diagnostic, "before worker start") || b.Phase != PhaseSetup) || mode == "coverage" && b.Phase != "coverage" {
					t.Fatal(b)
				}
			}
			if !slices.Contains(b.ArtifactPaths, tracePath) || slices.Contains(a.ArtifactPaths, tracePath) || a.ComposeProject != "project-a" || a.Status != StatusPassed || b.ID != second ||
				a.ArtifactPaths[0] == b.ArtifactPaths[0] || !fileExists(b.ArtifactPaths[0]) ||
				(failed != 0 && (b.Phase == "" || b.Diagnostic == "" || b.Configuration == nil)) ||
				(mode == "timeout" && !b.TimedOut) || (mode == "mixed" && b.Phase != PhaseNotImplemented) ||
				(mode == "cleanup" && b.Phase != PhaseCleanup) {
				t.Fatalf("a=%+v b=%+v", a, b)
			}
			execute("plan", 2) // never reuse previous results under a forced run ID
		})
	}
}

func TestBootstrapProjectSetupFailure(t *testing.T) {
	t.Setenv(EnvRunID, "unit")
	dir := t.TempDir()
	path := filepath.Join(dir, "bootstrap-0.json")
	args := []string{filepath.Join(dir, "missing.json"), "45", "CP2-MDL-002", "42", path}
	if code := bootstrapProject(t.Context(), args, io.Discard); code != 1 {
		t.Fatal(code)
	}
	data, err := os.ReadFile(path)
	var trace harness.TraceFile
	if err != nil || json.Unmarshal(data, &trace) != nil || trace.RunID != "unit" || trace.Seed != "42" || trace.CaseID != args[2] || len(trace.Events) != 1 {
		t.Fatal(err, string(data))
	}
	for _, budget := range []string{"0", "46", "invalid"} {
		args[1] = budget
		if code := bootstrapProject(t.Context(), args, io.Discard); code != 2 {
			t.Fatal(code)
		}
	}
}
