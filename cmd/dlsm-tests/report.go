// Owner: Fića.
//
// report.go writes reports/checkpoint-1-<seed>.json (spec File 01 §25.3;
// CLAUDE.md §6, "Izveštaj"). Every selected ID has exactly one entry from
// the first write on: an entry starts as FAILED in phase "not-run" and is
// replaced when its scenario ends, and the file is rewritten after every
// scenario. So a runner that dies mid-suite still leaves a report in
// which nothing unrun counts as passed. The runner never writes SKIPPED.
//
// A FAILED entry carries the phase, a short diagnostic, the configuration,
// the last oracle that passed, the relevant IDs and generations, and for
// a randomized scenario the operation index and the last accepted
// candidate model (spec §29, "Zajednička pravila"; spec File 01 §25.3).
// Its "reproduce" field is the command that repeats the run.

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"dlsm/test/harness"
)

// Statuses (spec File 01 §25.3).
const (
	StatusPassed = "PASSED"
	StatusFailed = "FAILED"
)

// Runner phases; a scenario adds its own through Env.Phase.
const (
	PhaseNotRun         = "not-run"
	PhaseSelection      = "selection"
	PhaseConfiguration  = "configuration"
	PhaseSetup          = "setup"
	PhaseNotImplemented = "not-implemented"
	PhaseCleanup        = "cleanup"
)

// Report is the JSON document.
type Report struct {
	SchemaVersion   int          `json:"schemaVersion"`
	Suite           string       `json:"suite"`
	Seed            string       `json:"seed"`
	RunID           string       `json:"runId"`
	SelectedCaseIDs []string     `json:"selectedCaseIds"`
	Configuration   RunConfig    `json:"configuration"`
	Summary         Summary      `json:"summary"`
	Cases           []CaseResult `json:"cases"`
}

// RunConfig is the runner configuration of the whole run.
type RunConfig struct {
	Arguments          []string `json:"arguments"`
	WorkRoot           string   `json:"workRoot"`
	ReportsDir         string   `json:"reportsDir"`
	ArtifactsRoot      string   `json:"artifactsRoot"`
	DlsmBinary         string   `json:"dlsmBinary"`
	ConfigTemplate     string   `json:"configTemplate"`
	ParameterOverrides []string `json:"parameterOverrides"`
	PCGStream          string   `json:"pcgStream"`
}

// Summary counts the entries by status.
type Summary struct {
	Passed  int `json:"passed"`
	Failed  int `json:"failed"`
	Skipped int `json:"skipped"`
}

// CaseResult is one entry of "cases".
type CaseResult struct {
	ID            string            `json:"id"`
	Status        string            `json:"status"`
	Seed          string            `json:"seed"`
	DurationMs    int64             `json:"durationMs"`
	ArtifactPaths []string          `json:"artifactPaths"`
	Title         string            `json:"title,omitempty"`
	Owner         string            `json:"owner,omitempty"`
	BudgetMs      int64             `json:"budgetMs,omitempty"`
	Parameters    map[string]string `json:"parameters"`

	// Failure details; empty for PASSED.
	Phase             string            `json:"phase,omitempty"`
	Diagnostic        string            `json:"diagnostic,omitempty"`
	TimedOut          bool              `json:"timedOut,omitempty"`
	LastPassedOracle  string            `json:"lastPassedOracle,omitempty"`
	RelevantIDs       map[string]string `json:"relevantIds,omitempty"`
	OperationIndex    *int64            `json:"operationIndex,omitempty"`
	LastAcceptedModel json.RawMessage   `json:"lastAcceptedModel,omitempty"`
	Configuration     *CaseConfig       `json:"configuration,omitempty"`
}

// CaseConfig is what a FAILED entry needs to be repeated.
type CaseConfig struct {
	Seed           string            `json:"seed"`
	RunID          string            `json:"runId"`
	BudgetMs       int64             `json:"budgetMs"`
	Parameters     map[string]string `json:"parameters"`
	WorkDir        string            `json:"workDir"`
	DlsmBinary     string            `json:"dlsmBinary"`
	ConfigTemplate string            `json:"configTemplate"`
	Reproduce      string            `json:"reproduce"`
}

// reportPath is <reports dir>/checkpoint-1-<seed>.json.
func reportPath(reportsDir string, seed uint64) string {
	return filepath.Join(reportsDir, Suite+"-"+harness.FormatSeed(seed)+".json")
}

// reproduceCommand is the dbctl command that repeats one scenario with
// the same seed and parameter values.
func reproduceCommand(caseID string, seed uint64, params map[string]string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "./dbctl test %s --case %s --seed %s", Suite, caseID, harness.FormatSeed(seed))
	names := make([]string, 0, len(params))
	for name := range params {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintf(&b, " --param %s.%s=%s", caseID, name, params[name])
	}
	return b.String()
}

// summarize recomputes Summary.
func (r *Report) summarize() {
	r.Summary = Summary{}
	for _, c := range r.Cases {
		switch c.Status {
		case StatusPassed:
			r.Summary.Passed++
		case StatusFailed:
			r.Summary.Failed++
		default:
			r.Summary.Skipped++
		}
	}
}

// allPassed reports whether every entry PASSED.
func (r *Report) allPassed() bool {
	r.summarize()
	return len(r.Cases) > 0 && r.Summary.Passed == len(r.Cases)
}

// write stores the report through a temporary file and a rename in the
// same directory, so a reader never sees half a report.
func (r *Report) write(path string) error {
	r.summarize()
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("report directory: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("publish report: %w", err)
	}
	return nil
}
