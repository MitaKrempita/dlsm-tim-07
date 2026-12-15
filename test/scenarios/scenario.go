// Owner: Fića.
//
// scenario.go defines what a scenario is, what it receives (Env) and how
// it reports a failure, plus the ordered registry All.
//
// A failure report must let someone repeat and narrow the run (spec §29,
// "Zajednička pravila"; spec File 01 §25.3, §25.5): the phase that failed,
// a short diagnostic, the last oracle that passed, the relevant IDs and
// generations, and for a randomized test the operation index and the last
// accepted candidate model. A scenario records these on Env as it goes;
// the runner copies them into the report whatever way the run ends.

package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"dlsm/test/harness"
)

// DefaultBudget is the time limit of one scenario: the usual single test
// at the defense (spec File 01 §26.1). A scenario past its budget fails.
const DefaultBudget = 90 * time.Second

// CampaignBudget is the limit of the full MDL campaigns, which may use the
// budget of the whole CP1 suite (spec File 01 §26.1; CLAUDE.md §10-K14).
const CampaignBudget = 5 * time.Minute

// PhaseRun is the phase of a scenario that never called Env.Phase.
const PhaseRun = "run"

// RunFunc is the body of a scenario. ctx ends at the scenario's budget or
// when the runner is interrupted. It returns nil only when every
// mandatory subcase and oracle passed (spec §29, "Zajednička pravila").
type RunFunc func(ctx context.Context, env *Env) error

// Scenario describes a mandatory checkpoint case.
type Scenario struct {
	ID    string // e.g. "CP1-WAL-005"
	Title string // the spec heading after the ID
	// Owner is the team member who writes it (CLAUDE.md §4).
	Owner string
	// Budget is the time limit; 0 means DefaultBudget.
	Budget time.Duration
	// Params are the inputs the staff may vary (spec §30), with defaults.
	Params []ParamSpec
	// RequiredCoverage is available even if setup fails before the worker starts.
	RequiredCoverage []string
	Run              RunFunc
}

// EffectiveBudget returns Budget or DefaultBudget.
func (s Scenario) EffectiveBudget() time.Duration {
	if s.Budget > 0 {
		return s.Budget
	}
	return DefaultBudget
}

// ErrNotImplemented is returned by a scenario whose body does not exist
// yet. The runner reports it as FAILED in phase "not-implemented", never
// as SKIPPED or PASSED (spec File 01 §25.3, CLAUDE.md §10-K6).
var ErrNotImplemented = errors.New("scenario is not implemented yet")

// NotImplemented is the Run of every scenario that has no body yet.
func NotImplemented(context.Context, *Env) error { return ErrNotImplemented }

// Failure is a scenario error with an explicit phase. Any other error is
// reported in the phase last set with Env.Phase.
type Failure struct {
	Phase      string
	Diagnostic string
}

func (f *Failure) Error() string { return f.Phase + ": " + f.Diagnostic }

// Fail returns a *Failure.
func Fail(phase, format string, args ...any) error {
	return &Failure{Phase: phase, Diagnostic: fmt.Sprintf(format, args...)}
}

// Env is everything a scenario receives. Its recording methods are safe
// for use by several goroutines.
type Env struct {
	// Case owns the scenario's directories, instances, request IDs and
	// trace. The runner runs Case.Cleanup; a scenario may call it earlier.
	Case   *harness.Case
	Seed   uint64
	Params Params

	mu         sync.Mutex
	phase      string
	lastOracle string
	ids        map[string]string
	opIndex    *int64
	model      json.RawMessage
	cluster    *ClusterEvidence
}

// NewEnv returns the Env of one run.
func NewEnv(c *harness.Case, seed uint64, params Params) *Env {
	return &Env{Case: c, Seed: seed, Params: params, phase: PhaseRun, ids: map[string]string{}}
}

// Phase marks the start of a phase (e.g. "setup", "crash", "recovery",
// "oracle") in the report state and in the trace.
func (e *Env) Phase(name string) {
	e.mu.Lock()
	e.phase = name
	e.mu.Unlock()
	if e.Case != nil {
		e.Case.Trace.Note("", "phase "+name)
	}
}

// OraclePassed records the last oracle that held, e.g. "WAL-005 model
// after first restart".
func (e *Env) OraclePassed(name string) {
	e.mu.Lock()
	e.lastOracle = name
	e.mu.Unlock()
	if e.Case != nil {
		e.Case.Trace.Note("", "oracle passed: "+name)
	}
}

// RecordID records a relevant ID or generation observed in status or
// inspect output, e.g. RecordID("manifestGeneration", "3"). The latest
// value of a name wins.
func (e *Env) RecordID(name, value string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ids[name] = value
}

// RecordOperation records the index (from 0) of the operation a
// randomized scenario is executing.
func (e *Env) RecordOperation(index int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.opIndex = &index
}

// RecordModel records the last accepted candidate model of a randomized
// scenario (spec §28.3), encoded as JSON now.
func (e *Env) RecordModel(model any) error {
	data, err := json.Marshal(model)
	if err != nil {
		return fmt.Errorf("scenarios: encode model: %w", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.model = data
	return nil
}

// ClusterEvidence records observations, including partial results on failure.
// Before bootstrap the configuration digest and revision are unknown.
type ClusterEvidence struct {
	Indices             []ReplicaIndices            `json:"indices,omitempty"`
	CounterDeltas       map[string]map[string]int64 `json:"counterDeltas,omitempty"`
	ConfigurationDigest string                      `json:"configurationDigest"`
	MetadataRevision    uint64                      `json:"metadataRevision"`
	Partitions          []uint32                    `json:"partitions"`
	OperationIDs        []string                    `json:"operationIds"`
	Coverage            map[string]int              `json:"coverage"`
	ModelDigest         string                      `json:"modelDigest,omitempty"`
	ResetEpochs         map[string]int64            `json:"resetEpochs,omitempty"`
}

type ReplicaIndices struct {
	NodeID      string `json:"nodeId"`
	PartitionID uint32 `json:"partitionId"`
	Prepared    uint64 `json:"preparedIndex"`
	Committed   uint64 `json:"commitIndex"`
	Applied     uint64 `json:"appliedIndex"`
}

func (c ClusterEvidence) clone() *ClusterEvidence {
	c.Indices = slices.Clone(c.Indices)
	c.CounterDeltas = maps.Clone(c.CounterDeltas)
	for node, counts := range c.CounterDeltas {
		c.CounterDeltas[node] = maps.Clone(counts)
	}
	c.Partitions = slices.Clone(c.Partitions)
	c.OperationIDs = slices.Clone(c.OperationIDs)
	c.Coverage = maps.Clone(c.Coverage)
	c.ResetEpochs = maps.Clone(c.ResetEpochs)
	return &c
}

func (e *Env) RecordCluster(c ClusterEvidence) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cluster = c.clone()
}

// Progress is what Env recorded, for the report.
type Progress struct {
	Cluster          *ClusterEvidence
	Phase            string
	LastPassedOracle string
	IDs              map[string]string
	OperationIndex   *int64
	Model            json.RawMessage
}

// Progress returns a copy of the recorded state.
func (e *Env) Progress() Progress {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := Progress{
		Phase:            e.phase,
		LastPassedOracle: e.lastOracle,
		IDs:              maps.Clone(e.ids),
		Model:            append(json.RawMessage(nil), e.model...),
	}
	if e.cluster != nil {
		p.Cluster = e.cluster.clone()
	}
	if e.opIndex != nil {
		i := *e.opIndex
		p.OperationIndex = &i
	}
	return p
}

// All returns the 33 scenarios in spec order. It returns a new slice on
// every call.
func All() []Scenario {
	var all []Scenario
	for _, part := range [][]Scenario{
		apiScenarios(),
		walScenarios(),
		flsScenarios(),
		sstScenarios(),
		cmpScenarios(),
		mdlScenarios(),
	} {
		all = append(all, part...)
	}
	return all
}

// Lookup returns the scenario with id from list.
func Lookup(list []Scenario, id string) (Scenario, bool) {
	for _, s := range list {
		if s.ID == id {
			return s, true
		}
	}
	return Scenario{}, false
}

// Validate checks a registry: unique non-empty IDs, a title, an owner, a
// body and valid parameter declarations.
func Validate(list []Scenario) error {
	seen := map[string]bool{}
	var errs []error
	for _, s := range list {
		switch {
		case s.ID == "":
			errs = append(errs, errors.New("scenario without ID"))
			continue
		case seen[s.ID]:
			errs = append(errs, fmt.Errorf("%s: registered twice", s.ID))
		case s.Title == "", s.Owner == "", s.Run == nil:
			errs = append(errs, fmt.Errorf("%s: missing title, owner or Run", s.ID))
		}
		seen[s.ID] = true
		if err := validateSpecs(s.Params); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", s.ID, err))
		}
	}
	return errors.Join(errs...)
}
