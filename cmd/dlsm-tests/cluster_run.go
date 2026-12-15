// Owner: Fića. dbctl owns Docker. The runner owns selection, the common
// deadline and reports across isolated CP2 projects (CP2 §31.2, §35).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Each worker receives the original arguments, so scoped parameters are
// validated against the whole selection. Only the named case can run.
func (r *runner) runClusterPart(plans []plan, caseID string) int {
	end, err := strconv.ParseInt(os.Getenv("DLSM_TESTS_DEADLINE"), 10, 64)
	i := slices.IndexFunc(plans, func(p plan) bool { return p.caseID == caseID })
	if err != nil || i < 0 {
		fmt.Fprintln(r.stderr, "invalid CP2 worker deadline or selection")
		return 2
	}
	ctx, cancel := context.WithDeadline(r.ctx, time.Unix(end, 0))
	defer cancel()
	r.ctx = ctx
	p := plans[i]
	res := r.newResult(p)
	if err := checkWorkRoot(r.inv.Opts.WorkRoot); err != nil || ctx.Err() != nil {
		res.Phase = PhaseSetup
		res.Configuration = r.caseConfig(p)
		res.Diagnostic = errors.Join(err, ctx.Err()).Error()
		res.TimedOut = errors.Is(ctx.Err(), context.DeadlineExceeded)
		res.ArtifactPaths = r.stubTrace(caseID, res.Diagnostic)
	} else {
		res = r.runCase(p)
	}
	res.ComposeProject = os.Getenv("DLSM_TESTS_PROJECT")
	r.report.SelectedCaseIDs = []string{caseID}
	r.report.Cases = []CaseResult{res}
	r.path = filepath.Join(r.artifactsRoot, caseID, "result.json")
	r.writeReport()
	fmt.Fprintf(r.stdout, "%-12s %-6s %8dms %s\n", res.ID, res.Status, res.DurationMs, res.Phase)
	return r.exitCode()
}

// Read exactly one result from the expected directory. A previous run of
// the same seed, duplicate IDs or a different selection cannot fill a gap.
func (r *runner) readClusterPart(caseID string) (CaseResult, error) {
	dir := filepath.Join(r.artifactsRoot, caseID)
	data, err := os.ReadFile(filepath.Join(dir, "result.json"))
	if err != nil {
		return CaseResult{}, err
	}
	var part Report
	if err := json.Unmarshal(data, &part); err != nil {
		return CaseResult{}, err
	}
	if part.SchemaVersion != r.report.SchemaVersion || part.Suite != clusterSuite ||
		part.Seed != r.report.Seed || part.RunID != r.report.RunID ||
		!slices.Equal(part.SelectedCaseIDs, []string{caseID}) || len(part.Cases) != 1 {
		return CaseResult{}, errors.New("wrong worker report identity or case count")
	}
	res := part.Cases[0]
	trace := filepath.Join(dir, "trace.json")
	if res.ID != caseID || res.Seed != part.Seed || res.Cluster == nil ||
		(res.Status != StatusPassed && res.Status != StatusFailed) ||
		!slices.Contains(res.ArtifactPaths, trace) {
		return CaseResult{}, errors.New("invalid worker case, seed, status or evidence")
	}
	for _, path := range res.ArtifactPaths {
		rel, err := filepath.Rel(dir, path)
		if err != nil || !filepath.IsLocal(rel) {
			return CaseResult{}, errors.New("artifact outside case directory")
		}
		if _, err := os.Stat(path); err != nil {
			return CaseResult{}, err
		}
	}
	return res, nil
}

// Host outcomes include cleanup, which happens after the worker exits.
// Even a valid PASSED result cannot outweigh a failed host phase.
func (r *runner) mergeCluster(plans []plan, outcomes string) int {
	host := map[string]string{}
	for _, entry := range strings.Fields(outcomes) {
		name, state, _ := strings.Cut(entry, "=")
		if _, exists := host[name]; exists {
			state = "duplicate"
		}
		host[name] = state
	}
	for i, p := range plans {
		res, err := r.readClusterPart(p.caseID)
		state := host[p.caseID]
		if err != nil {
			res = r.newResult(p)
			res.Phase = PhaseSetup
			res.Diagnostic = "missing or invalid worker result: " + err.Error()
			if state == "bootstrap" {
				res.Diagnostic = "cluster bootstrap or readiness failed before worker start"
			}
			trace := filepath.Join(r.artifactsRoot, p.caseID, "trace.json")
			if _, statErr := os.Stat(trace); statErr == nil {
				res.ArtifactPaths = []string{trace}
			} else {
				res.ArtifactPaths = r.stubTrace(p.caseID, res.Diagnostic)
			}
		}
		// Host preparation may fail before there is a worker. Keep any
		// bootstrap traces with that case even on this path.
		traces, _ := filepath.Glob(filepath.Join(r.artifactsRoot, p.caseID, "bootstrap-*.json"))
		res.ArtifactPaths = append(res.ArtifactPaths, traces...)
		if state != "0" && !(state == "1" && err == nil && res.Status == StatusFailed) {
			if state == "" {
				state = "interrupted before completion"
			}
			if res.Phase == "" {
				res.Phase = PhaseSetup
			}
			if state == PhaseCleanup && res.Status == StatusPassed {
				res.Phase = PhaseCleanup
			}
			res.Status = StatusFailed
			res.TimedOut = res.TimedOut || state == "timeout"
			res.Diagnostic = strings.TrimSpace(res.Diagnostic + " dbctl: " + state)
		}
		if res.Cluster.Coverage == nil {
			res.Cluster.Coverage = map[string]int{}
		}
		for _, name := range p.sc.RequiredCoverage {
			if res.Cluster.Coverage[name] > 0 {
				continue
			}
			res.Cluster.Coverage[name] = 0
			if res.Status == StatusPassed {
				res.Phase = "coverage"
				res.Diagnostic = "missing required coverage: " + name
				res.Status = StatusFailed
			}
		}
		if res.Status != StatusPassed {
			res.Configuration = r.caseConfig(p)
		}
		r.report.Cases[i] = res
	}
	r.writeReport()
	s := r.report.Summary
	fmt.Fprintf(r.stdout, "report %s: %d passed, %d failed, %d skipped\n", r.path, s.Passed, s.Failed, s.Skipped)
	return r.exitCode()
}
