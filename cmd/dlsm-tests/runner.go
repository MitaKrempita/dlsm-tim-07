// Owner: Fića.
//
// runner.go selects the scenarios, checks every --param against what they
// declare, and runs them one at a time, each under its budget (spec File
// 01 §26.1: 90 s for a usual scenario; the MDL campaigns get the suite
// budget, CLAUDE.md §10-K14). The runner, not the scenario, owns the
// harness.Case: it always runs Case.Cleanup (failpoints deleted, processes
// killed, trace written, only this run's directory removed), after a pass,
// a failure, a panic, a timeout and an interrupt (spec §29, "Zajednička
// pravila"; CLAUDE.md §10-K9). A scenario that overruns its budget fails;
// its context is cancelled and its processes are killed, and if it still
// does not return within the grace period it is abandoned and the suite
// goes on.

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
	"dlsm/test/scenarios/cp2"
)

// run is main without the process: it returns the exit status.
func run(ctx context.Context, args []string, stdout, stderr io.Writer, registry []scenarios.Scenario, def options) int {
	if len(args) > 0 && args[0] == "bootstrap-project" {
		return bootstrapProject(ctx, args[1:], stderr)
	}
	if len(args) > 0 && args[0] == SmokeCommand {
		return runSmoke(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == clusterSuite {
		registry = cp2.All()
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cp2.SuiteBudget)
		defer cancel()
	}
	if err := scenarios.Validate(registry); err != nil {
		fmt.Fprintf(stderr, "dlsm-tests: invalid scenario registry: %v\n", err)
		return 2
	}
	inv, err := parseArgs(args, def, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "dlsm-tests: %v\n", err)
		return 2
	}
	if inv.List {
		for _, s := range registry {
			fmt.Fprintln(stdout, s.ID)
		}
		return 0
	}
	r := &runner{
		ctx:           ctx,
		inv:           inv,
		registry:      registry,
		stdout:        stdout,
		stderr:        stderr,
		artifactsRoot: artifactsRoot(inv.Opts.ReportsDir, inv.Seed, inv.Opts.RunID),
		path:          reportPath(inv.Opts.ReportsDir, inv.Suite, inv.Seed),
	}
	return r.execute(args)
}

// artifactsRoot is reports/artifacts/<seed>/<run id>: every run writes its
// traces and artifacts to its own directory, so a later run (another seed,
// or the same seed again) never overwrites what an earlier report names
// (spec File 01 §25.3). Old runs are removed by ./dbctl reset.
func artifactsRoot(reportsDir string, seed uint64, runID string) string {
	return filepath.Join(reportsDir, "artifacts", harness.FormatSeed(seed), runID)
}

type runner struct {
	ctx           context.Context
	inv           invocation
	registry      []scenarios.Scenario
	stdout        io.Writer
	stderr        io.Writer
	artifactsRoot string
	path          string
	report        *Report
	writeErr      error
}

// plan is one selected ID.
type plan struct {
	caseID string
	sc     scenarios.Scenario
	known  bool
	params scenarios.Params
}

func (r *runner) execute(args []string) int {
	seed := harness.FormatSeed(r.inv.Seed)
	caseIDs := slices.Clone(r.inv.Cases)
	if r.inv.Suite == clusterSuite {
		// Use the registry order even for repeated out-of-order --case flags.
		selected := caseIDs
		caseIDs = nil
		for _, s := range r.registry {
			if len(selected) == 0 || slices.Contains(selected, s.ID) {
				caseIDs = append(caseIDs, s.ID)
			}
		}
		for _, name := range selected {
			if _, known := scenarios.Lookup(r.registry, name); !known {
				caseIDs = append(caseIDs, name)
			}
		}
	} else if len(caseIDs) == 0 {
		for _, s := range r.registry {
			caseIDs = append(caseIDs, s.ID)
		}
	}
	plans, errs := r.plan(caseIDs)

	r.report = &Report{
		SchemaVersion:   1,
		Suite:           r.inv.Suite,
		Seed:            seed,
		RunID:           r.inv.Opts.RunID,
		SelectedCaseIDs: caseIDs,
		Configuration: RunConfig{
			Arguments:          append([]string{}, args...),
			WorkRoot:           r.inv.Opts.WorkRoot,
			ReportsDir:         r.inv.Opts.ReportsDir,
			ArtifactsRoot:      r.artifactsRoot,
			DlsmBinary:         r.inv.Opts.DlsmBinary,
			ConfigTemplate:     r.inv.Opts.ConfigTemplate,
			ParameterOverrides: append([]string{}, r.inv.Params...),
			PCGStream:          "0x" + strconv.FormatUint(harness.PCGStream, 16),
		},
		Cases: make([]CaseResult, len(plans)),
	}
	for i, p := range plans {
		r.report.Cases[i] = r.newResult(p)
		r.report.Cases[i].Phase = PhaseNotRun
		r.report.Cases[i].Diagnostic = "the runner ended before this scenario ran"
	}

	if len(errs) > 0 {
		for _, e := range errs {
			fmt.Fprintf(r.stderr, "dlsm-tests: %s\n", e)
		}
		for i, p := range plans {
			res := &r.report.Cases[i]
			if !p.known {
				res.Phase = PhaseSelection
				res.Diagnostic = "unknown scenario ID; ./dbctl test " + r.inv.Suite + " --list prints the IDs"
				continue
			}
			res.Phase = PhaseConfiguration
			res.Diagnostic = "invocation rejected before any scenario ran: " + strings.Join(errs, "; ")
			res.ArtifactPaths = r.stubTrace(p.caseID, res.Diagnostic)
			res.Configuration = r.caseConfig(p)
		}
		r.writeReport()
		return 2
	}
	stage := ""
	if r.inv.Suite == clusterSuite {
		stage = os.Getenv("DLSM_TESTS_STAGE")
		switch stage {
		case "":
		case "plan":
			if err := os.MkdirAll(filepath.Dir(r.artifactsRoot), 0o755); err != nil {
				fmt.Fprintln(r.stderr, err)
				return 2
			}
			if err := os.Mkdir(r.artifactsRoot, 0o755); err != nil {
				fmt.Fprintf(r.stderr, "cannot reserve fresh CP2 artifact directory: %v\n", err)
				return 2
			}
		case "merge":
			return r.mergeCluster(plans, os.Getenv("DLSM_TESTS_OUTCOMES"))
		default:
			return r.runClusterPart(plans, stage)
		}
	}
	// Every entry names a trace from the first write on, so a runner that
	// dies mid-suite leaves a trace for each unrun entry too (CLAUDE.md §6,
	// "Izveštaj"). A scenario's own trace replaces it when the scenario runs.
	for i, p := range plans {
		r.report.Cases[i].ArtifactPaths = r.stubTrace(p.caseID, r.report.Cases[i].Diagnostic)
	}
	r.writeReport()

	if stage == "plan" {
		if r.writeErr != nil {
			return 2
		}
		deadline, _ := r.ctx.Deadline()
		fmt.Fprintf(r.stdout, "run %d %s %s\n", deadline.Unix(), harness.FormatSeed(r.inv.Seed), strings.Join(caseIDs, " "))
		return 0
	}

	if err := checkWorkRoot(r.inv.Opts.WorkRoot); err != nil {
		fmt.Fprintf(r.stderr, "dlsm-tests: %v\n", err)
		for i, p := range plans {
			res := &r.report.Cases[i]
			res.Phase = PhaseSetup
			res.Diagnostic = err.Error()
			res.ArtifactPaths = r.stubTrace(p.caseID, err.Error())
			res.Configuration = r.caseConfig(p)
		}
		r.writeReport()
		return r.exitCode()
	}

	for i, p := range plans {
		if r.ctx.Err() != nil {
			res := &r.report.Cases[i]
			res.Diagnostic = "the runner was interrupted before this scenario ran"
			res.ArtifactPaths = r.stubTrace(p.caseID, res.Diagnostic)
			res.Configuration = r.caseConfig(p)
			continue
		}
		res := r.runCase(p)
		r.report.Cases[i] = res
		phase := ""
		if res.Status != StatusPassed {
			phase = res.Phase
		}
		fmt.Fprintf(r.stdout, "%-12s %-6s %8dms %s\n", res.ID, res.Status, res.DurationMs, phase)
		if i < len(plans)-1 {
			r.writeReport() // the write after the loop covers the last entry
		}
	}
	r.writeReport() // before the exit code, also after an interrupt
	s := r.report.Summary
	fmt.Fprintf(r.stdout, "report %s: %d passed, %d failed, %d skipped\n", r.path, s.Passed, s.Failed, s.Skipped)
	return r.exitCode()
}

func (r *runner) exitCode() int {
	switch {
	case r.writeErr != nil:
		return 2
	case r.report.allPassed():
		return 0
	default:
		return 1
	}
}

func (r *runner) writeReport() {
	if err := r.report.write(r.path); err != nil {
		fmt.Fprintf(r.stderr, "dlsm-tests: %v\n", err)
		r.writeErr = err
	}
}

// plan resolves the selection and the parameters. A parameter is either
// "name=value", applied to every selected scenario that declares name,
// or "ID.name=value" for one selected scenario. Every error is collected,
// and none of them lets a scenario run.
func (r *runner) plan(caseIDs []string) ([]plan, []string) {
	var errs []string
	plans := make([]plan, len(caseIDs))
	index := map[string]int{}
	for i, caseID := range caseIDs {
		sc, ok := scenarios.Lookup(r.registry, caseID)
		plans[i] = plan{caseID: caseID, sc: sc, known: ok}
		index[caseID] = i
		if !ok {
			errs = append(errs, fmt.Sprintf("unknown scenario ID %q (see --list)", caseID))
		}
	}
	overrides := map[string]map[string]string{}
	add := func(raw, caseID, name, value string) {
		if overrides[caseID] == nil {
			overrides[caseID] = map[string]string{}
		}
		if _, dup := overrides[caseID][name]; dup {
			errs = append(errs, fmt.Sprintf("--param %q: %s.%s is given twice", raw, caseID, name))
			return
		}
		overrides[caseID][name] = value
	}
	for _, raw := range r.inv.Params {
		key, value, ok := strings.Cut(raw, "=")
		if !ok || key == "" {
			errs = append(errs, fmt.Sprintf("--param %q: expected [ID.]name=value", raw))
			continue
		}
		if caseID, name, scoped := strings.Cut(key, "."); scoped {
			if _, sel := index[caseID]; !sel {
				errs = append(errs, fmt.Sprintf("--param %q: scenario %s is not selected", raw, caseID))
				continue
			}
			add(raw, caseID, name, value)
			continue
		}
		applied := false
		for _, p := range plans {
			if p.known && slices.ContainsFunc(p.sc.Params, func(s scenarios.ParamSpec) bool { return s.Name == key }) {
				add(raw, p.caseID, key, value)
				applied = true
			}
		}
		if !applied {
			errs = append(errs, fmt.Sprintf("--param %q: no selected scenario declares parameter %q", raw, key))
		}
	}
	for i, p := range plans {
		if !p.known {
			continue
		}
		params, err := scenarios.ResolveParams(p.sc.Params, overrides[p.caseID])
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", p.caseID, err))
			params, _ = scenarios.ResolveParams(p.sc.Params, nil) // defaults for the report
		}
		plans[i].params = params
	}
	return plans, errs
}

// newResult is the entry of p before it runs.
func (r *runner) newResult(p plan) CaseResult {
	res := CaseResult{
		ID:            p.caseID,
		Status:        StatusFailed,
		Seed:          harness.FormatSeed(r.inv.Seed),
		ArtifactPaths: []string{},
		Parameters:    map[string]string{},
	}
	if r.inv.Suite == clusterSuite {
		res.Cluster = &scenarios.ClusterEvidence{Partitions: []uint32{}, OperationIDs: []string{}, Coverage: map[string]int{}}
		for _, name := range p.sc.RequiredCoverage {
			res.Cluster.Coverage[name] = 0
		}
	}
	if p.known {
		res.Title = p.sc.Title
		res.Owner = p.sc.Owner
		res.BudgetMs = p.sc.EffectiveBudget().Milliseconds()
		res.Parameters = p.params.Values()
	}
	return res
}

func (r *runner) caseConfig(p plan) *CaseConfig {
	values := p.params.Values()
	return &CaseConfig{
		Seed:           harness.FormatSeed(r.inv.Seed),
		RunID:          r.inv.Opts.RunID,
		BudgetMs:       p.sc.EffectiveBudget().Milliseconds(),
		Parameters:     values,
		WorkDir:        filepath.Join(r.inv.Opts.WorkRoot, r.inv.Opts.RunID, p.caseID),
		DlsmBinary:     r.inv.Opts.DlsmBinary,
		ConfigTemplate: r.inv.Opts.ConfigTemplate,
		Reproduce:      reproduceCommand(r.inv.Suite, p.caseID, r.inv.Seed, values),
	}
}

// stubTrace writes a trace with one note for a scenario that never got a
// harness.Case, so its artifactPaths still name a trace.
func (r *runner) stubTrace(caseID, note string) []string {
	path := filepath.Join(r.artifactsRoot, caseID, "trace.json")
	t := harness.NewTrace(caseID, r.inv.Seed, r.inv.Opts.RunID)
	t.Note("", note)
	if err := t.WriteFile(path); err != nil {
		fmt.Fprintf(r.stderr, "dlsm-tests: %s: %v\n", caseID, err)
		return []string{}
	}
	return []string{path}
}

// checkWorkRoot requires the work root to exist already: ./dbctl test
// mounts the per-run volume there, and the runner never creates it, so a
// missing mount cannot put scenario data into the container layer.
func checkWorkRoot(dir string) error {
	fi, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("work root %s is missing; it must be the mounted per-run volume (./dbctl test mounts it): %w", dir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("work root %s is not a directory", dir)
	}
	return nil
}

// panicError carries a scenario panic out of its goroutine.
type panicError struct{ value any }

func (p *panicError) Error() string { return fmt.Sprintf("panic: %v", p.value) }

// awaitScenario waits for the scenario's result or for the end of its
// context and reports whether the scenario returned. When both are ready
// the result wins: select picks among ready cases at random, and a
// scenario that returned right at its deadline must not be reported as
// timed out by chance.
func awaitScenario(done <-chan error, expired <-chan struct{}) (bool, error) {
	select {
	case err := <-done:
		return true, err
	case <-expired:
	}
	select {
	case err := <-done:
		return true, err
	default:
		return false, nil
	}
}

// runCase runs one known scenario and always cleans up after it.
func (r *runner) runCase(p plan) (res CaseResult) {
	start := time.Now()
	res = r.newResult(p)
	defer func() { res.DurationMs = time.Since(start).Milliseconds() }()
	fail := func(phase, diagnostic string, prog scenarios.Progress) {
		res.Status = StatusFailed
		res.Phase = phase
		res.Diagnostic = diagnostic
		res.LastPassedOracle = prog.LastPassedOracle
		if len(prog.IDs) > 0 {
			res.RelevantIDs = prog.IDs
		}
		res.OperationIndex = prog.OperationIndex
		if len(prog.Model) > 0 {
			res.LastAcceptedModel = prog.Model
		}
		res.Configuration = r.caseConfig(p)
	}

	c, err := harness.NewCase(harness.CaseConfig{
		CaseID:         p.caseID,
		Seed:           r.inv.Seed,
		RunID:          r.inv.Opts.RunID,
		WorkRoot:       r.inv.Opts.WorkRoot,
		ArtifactsRoot:  r.artifactsRoot,
		DlsmBinary:     r.inv.Opts.DlsmBinary,
		ConfigTemplate: r.inv.Opts.ConfigTemplate,
	})
	if err != nil {
		res.ArtifactPaths = r.stubTrace(p.caseID, "setup failed: "+err.Error())
		fail(PhaseSetup, err.Error(), scenarios.Progress{})
		return res
	}
	budget := p.sc.EffectiveBudget()
	env := scenarios.NewEnv(c, r.inv.Seed, p.params)
	c.Trace.Note("", fmt.Sprintf("scenario %s seed %s run %s budget %s", p.caseID, harness.FormatSeed(r.inv.Seed), r.inv.Opts.RunID, budget))

	ctx, cancel := harness.WithBudget(r.ctx, budget)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				_, _ = c.SaveArtifact("panic.txt", debug.Stack())
				done <- &panicError{value: v}
			}
		}()
		done <- p.sc.Run(ctx, env)
	}()

	returned, runErr := awaitScenario(done, ctx.Done())
	budgetOver := errors.Is(ctx.Err(), context.DeadlineExceeded)
	timedOut := budgetOver && (!returned || runErr != nil)
	interrupted := r.ctx.Err() != nil && (!returned || runErr != nil)
	cancel()
	if !returned || runErr != nil {
		// Error, panic, timeout or interrupt: Cleanup copies the data
		// directory into the artifacts before removing it.
		c.MarkFailed()
	}

	cleanupErr := c.Cleanup(context.Background())
	abandoned := false
	if !returned {
		select {
		case runErr = <-done:
			// Late return: clean up again (idempotent) so nothing the
			// scenario did after the first cleanup outlives it; this
			// also rewrites the trace.
			if err := c.Cleanup(context.Background()); err != nil {
				cleanupErr = errors.Join(cleanupErr, err)
			}
		case <-time.After(r.inv.Opts.Grace):
			abandoned = true
		}
	}
	res.ArtifactPaths = c.ArtifactPaths()
	prog := env.Progress()
	if prog.Cluster != nil {
		res.Cluster = prog.Cluster
	}

	var f *scenarios.Failure
	var pe *panicError
	switch {
	case timedOut:
		fail(prog.Phase, fmt.Sprintf("budget of %s exceeded in phase %q", budget, prog.Phase), prog)
		res.TimedOut = true
	case interrupted:
		fail(prog.Phase, fmt.Sprintf("runner interrupted in phase %q", prog.Phase), prog)
	case errors.Is(runErr, scenarios.ErrNotImplemented):
		fail(PhaseNotImplemented, fmt.Sprintf("%s is not implemented yet (owner: %s)", p.caseID, p.sc.Owner), prog)
	case errors.As(runErr, &pe):
		fail(prog.Phase, pe.Error()+" (stack in panic.txt)", prog)
	case errors.As(runErr, &f):
		phase := f.Phase
		if phase == "" {
			phase = prog.Phase
		}
		fail(phase, f.Diagnostic, prog)
	case runErr != nil:
		fail(prog.Phase, runErr.Error(), prog)
	case cleanupErr != nil:
		fail(PhaseCleanup, "cleanup: "+cleanupErr.Error(), prog)
		cleanupErr = nil
	default:
		res.Status = StatusPassed
	}
	if cleanupErr != nil {
		res.Diagnostic += "; cleanup: " + cleanupErr.Error()
	}
	if abandoned {
		res.Diagnostic += fmt.Sprintf("; the scenario did not return within %s after cleanup and was abandoned", r.inv.Opts.Grace)
	}
	return res
}
