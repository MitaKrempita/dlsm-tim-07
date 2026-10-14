// Owner: Fića.
//
// mdl002_plan.go builds the seeded schedule of CP1-MDL-002 (spec §29.6)
// before anything runs, so the same seed and parameters always give the
// same schedule and the report can name every planned step (CLAUDE.md
// §10-K7; spec File 01 §25.5). The schedule is bounded by the coverage
// requirements, never left to chance:
//
//   - every one of the 21 mandatory failpoints gets at least one CRASH
//     step, in a state where its boundary is reachable (mdl002_matrix.go);
//   - wal.after-record-prefix gets at least two steps with different cut
//     classes: inside the 8-byte protected frame header and past it
//     (CLAUDE.md §10-B11 names both as torn tails);
//   - each recovery.* step is a crash on that hook repeated
//     recovery-repeats times (≥ 2), through bootstrap rules (spec §26.3);
//   - seeded extra CRASH steps until the crash count reaches cycles (≥ 50
//     by default); a crash on a recovery hook counts once per crash;
//   - outside those cycles, one IO_ERROR step for each of the 8 mappings
//     of spec §26.1, then the 5 corruptions of a cloned volume and the 6
//     startup-guard subcases, which come last (spec §29.6).
//
// One generator, harness.NewRand(seed), draws the whole plan and finally
// the seed of the operation generator, so keys, values and the schedule
// all come from the one documented PCG stream.

package scenarios

import (
	"fmt"
	"slices"

	"dlsm/internal/failpoint"
	"dlsm/test/harness"
)

// Step kinds: the four parts of the coverage table (spec §29.6).
const (
	stepCrash      = "CRASH"
	stepIOError    = "IO_ERROR"
	stepCorruption = "CORRUPTION"
	stepGuard      = "STARTUP_GUARD"
)

// Operations that reach a hook (mdl002_matrix.go).
const (
	opMutation = "MUTATION" // a PUT or DELETE, possibly after afterHits confirmed ones
	opRotation = "ROTATION" // the PUT that performs a pending rotation (CLAUDE.md §11)
	opScan     = "SCAN"
	opFlush    = "FLUSH"   // POST /admin/v1/storage/flush
	opCompact  = "COMPACT" // POST /admin/v1/storage/compact
	opRestart  = "RESTART" // a start with a bootstrap rule (spec §26.3)
)

// Corruptions of a cloned, stopped volume (spec §29.6).
const (
	corruptWALRecord    = "wal-record"       // a byte of a complete WAL record
	corruptWALHeader    = "wal-header"       // a byte of a WAL segment header
	corruptManifest     = "manifest-invalid" // MANIFEST.json no longer valid JSON
	corruptSSTMissing   = "sstable-missing"  // a referenced SSTable removed
	corruptSSTRegion    = "sstable-region"   // a byte of a referenced SSTable changed or the file cut
	guardSecondProcess  = "lock-second-process"
	guardNoNodeJSON     = "nonempty-no-node-json"
	guardBadNodeJSON    = "nonempty-invalid-node-json"
	guardOtherNodeID    = "nonempty-other-node-id"
	guardNoManifest     = "nonempty-no-manifest"
	guardDirsOnly       = "dirs-only-initializes"
	prefixCutHeader     = "header" // 1..7: the cut is inside the protected 8-byte header
	prefixCutBody       = "body"   // ≥ 8: the header is whole, the frame passes EOF
	walProtectedHeader  = 8
	maxPrefixBodyOffset = 512 // seeded body cuts stay in the first bytes after the header
)

// corruptionKinds and guardKinds are in execution order.
var (
	corruptionKinds = []string{corruptWALRecord, corruptWALHeader, corruptManifest, corruptSSTMissing, corruptSSTRegion}
	guardKinds      = []string{guardNoNodeJSON, guardBadNodeJSON, guardOtherNodeID, guardNoManifest, guardDirsOnly, guardSecondProcess}
)

// mdlConfig holds the resolved parameters of the campaign (spec §30).
type mdlConfig struct {
	Cycles           int    `json:"cycles"`
	MemtableMaxBytes int64  `json:"memtableMaxBytes"`
	MaxAfterHits     int    `json:"maxAfterHits"`
	PrefixBytes      int64  `json:"prefixBytes"` // 0: seeded
	RecoveryRepeats  int    `json:"recoveryRepeats"`
	StartState       string `json:"startState"`
	KeySpace         int    `json:"keySpace"`
	DeletePercent    int    `json:"deletePercent"`
	WALCorruptOffset int64  `json:"walCorruptOffset"` // -1: seeded
	SSTCorruptOffset int64  `json:"sstCorruptOffset"` // -1: seeded
	SSTTruncateTo    int64  `json:"sstTruncateTo"`    // -1: change a byte instead
}

// mdlStep is one planned step.
type mdlStep struct {
	Step      int    `json:"step"` // position from 0
	Kind      string `json:"kind"`
	Hook      string `json:"hook,omitempty"`
	Action    string `json:"action,omitempty"`
	Operation string `json:"operation,omitempty"`
	// Mutation is PUT or DELETE for opMutation.
	Mutation  string `json:"mutation,omitempty"`
	AfterHits int64  `json:"afterHits"`
	// PrefixBytes is the cut of wal.after-record-prefix (also of the torn
	// tail a recovery.after-wal-tail-truncate step starts from).
	PrefixBytes int64  `json:"prefixBytes,omitempty"`
	PrefixCut   string `json:"prefixCut,omitempty"`
	// Repeats is the number of crashes on a recovery hook in a row.
	Repeats int `json:"repeats,omitempty"`
	// TornTail: the step first leaves a torn WAL tail with a
	// wal.after-record-prefix CRASH, so the recovery hook has a tail to cut.
	TornTail   bool   `json:"tornTail,omitempty"`
	Corruption string `json:"corruption,omitempty"`
	Guard      string `json:"guard,omitempty"`
	// Mandatory marks the steps the coverage rules require.
	Mandatory bool `json:"mandatory"`
}

// crashes returns how many crash cycles the step contributes.
func (s mdlStep) crashes() int {
	switch {
	case s.Kind != stepCrash:
		return 0
	case s.Operation == opRestart:
		return s.Repeats
	default:
		return 1
	}
}

// mdlPlan is the whole schedule.
type mdlPlan struct {
	Seed        string    `json:"seed"`
	OpSeed      string    `json:"opSeed"`
	Config      mdlConfig `json:"config"`
	CrashCycles int       `json:"crashCycles"`
	Steps       []mdlStep `json:"steps"`
	opSeed      uint64
}

// crashHooks returns the 21 names of the catalog in spec §26.1 order.
func crashHooks() []string {
	var names []string
	for _, it := range failpoint.Catalog().Failpoints {
		names = append(names, it.Name)
	}
	return names
}

// ioErrorHooks returns the 8 names whose catalog entry lists IO_ERROR.
func ioErrorHooks() []string {
	var names []string
	for _, it := range failpoint.Catalog().Failpoints {
		if slices.Contains(it.Actions, failpoint.ActionIOError) {
			names = append(names, it.Name)
		}
	}
	return names
}

func isRecoveryHook(hook string) bool {
	return len(hook) > len("recovery.") && hook[:len("recovery.")] == "recovery."
}

// prefixCutOf classifies a cut.
func prefixCutOf(n int64) string {
	if n < walProtectedHeader {
		return prefixCutHeader
	}
	return prefixCutBody
}

// drawPrefix returns a seeded cut of the given class.
func drawPrefix(g interface{ Int64N(int64) int64 }, cut string) int64 {
	if cut == prefixCutHeader {
		return 1 + g.Int64N(walProtectedHeader-1)
	}
	return walProtectedHeader + g.Int64N(maxPrefixBodyOffset)
}

// validateMDLConfig rejects a configuration the plan cannot honor. The
// parameter bounds already hold; this checks the combinations.
func validateMDLConfig(cfg mdlConfig) error {
	switch {
	case cfg.Cycles < 1:
		return fmt.Errorf("cycles %d < 1", cfg.Cycles)
	case cfg.RecoveryRepeats < 2:
		return fmt.Errorf("recovery-repeats %d < 2: every recovery hook needs a repeated crash (spec §29.6)", cfg.RecoveryRepeats)
	case cfg.KeySpace < 4:
		return fmt.Errorf("key-space %d < 4", cfg.KeySpace)
	case cfg.StartState != startWALOnly && cfg.StartState != startMixed:
		return fmt.Errorf("start-state %q", cfg.StartState)
	}
	// prepareRotation reaches the threshold only if the key space can hold
	// it: one entry per key, each at most 32 + len(key) + maximum value
	// (CLAUDE.md §6); mdlKeySpace keys have at least one byte.
	if most := int64(cfg.KeySpace+len(edgeKeys)) * (32 + 1 + harness.MaxValueLength); cfg.MemtableMaxBytes > most {
		return fmt.Errorf("memtable-max-bytes %d > %d: %d ključeva ne može da dostigne prag (rotation.* koraci)",
			cfg.MemtableMaxBytes, most, cfg.KeySpace+len(edgeKeys))
	}
	// The afterHits confirmed mutations of a step start from an empty or
	// roomy active MemTable (prepareMutations) and must stay below the
	// threshold, or one of them sets rotationRequired and the next mutation
	// rotates and hands a flush to the worker while the step crashes (spec
	// §29.6: at most one operation in flight). Worst case: every one with
	// the longest key and the value cap.
	for h := int64(1); h <= int64(cfg.MaxAfterHits); h++ {
		worst := h * (32 + harness.MaxKeyLength + int64(mutationValueCap(cfg.MemtableMaxBytes, h)))
		if worst >= cfg.MemtableMaxBytes {
			return fmt.Errorf("max-after-hits %d uz memtable-max-bytes %d: %d potvrđenih mutacija može da dostigne prag (%d B)",
				cfg.MaxAfterHits, cfg.MemtableMaxBytes, h, worst)
		}
	}
	return nil
}

// mutationValueCap is the largest value of a mutation in a crash step
// with afterHits confirmed mutations before its target.
func mutationValueCap(threshold, afterHits int64) int {
	return int(max(0, threshold/(4*(afterHits+1))-48))
}

// buildMDLPlan returns the schedule for seed and cfg.
func buildMDLPlan(seed uint64, cfg mdlConfig) (mdlPlan, error) {
	if err := validateMDLConfig(cfg); err != nil {
		return mdlPlan{}, err
	}
	g := harness.NewRand(seed)
	newStep := func(hook string, mandatory bool) mdlStep {
		s := mdlStep{Kind: stepCrash, Hook: hook, Action: harness.ActionCrash, Mandatory: mandatory}
		s.Operation = crashRows[hook].operation(g)
		switch {
		case hook == failpoint.PrefixFailpoint:
			s.Mutation = "PUT"
		case s.Operation == opMutation:
			s.Mutation = "PUT"
			if g.IntN(100) < cfg.DeletePercent {
				s.Mutation = "DELETE"
			}
			s.AfterHits = int64(g.IntN(cfg.MaxAfterHits + 1))
		case s.Operation == opRestart:
			s.Repeats = 1
			if hook == "recovery.after-wal-tail-truncate" {
				s.TornTail = true
				s.PrefixCut = []string{prefixCutHeader, prefixCutBody}[g.IntN(2)]
				s.PrefixBytes = drawPrefix(g, s.PrefixCut)
			}
		}
		return s
	}

	var crash []mdlStep
	for _, hook := range crashHooks() {
		s := newStep(hook, true)
		switch {
		case hook == failpoint.PrefixFailpoint:
			// The parameter, when set, is the first cut; the second is a
			// seeded cut of the other class.
			first := cfg.PrefixBytes
			if first == 0 {
				first = drawPrefix(g, []string{prefixCutHeader, prefixCutBody}[g.IntN(2)])
			}
			s.PrefixBytes, s.PrefixCut = first, prefixCutOf(first)
			other := newStep(hook, true)
			other.PrefixCut = prefixCutBody
			if s.PrefixCut == prefixCutBody {
				other.PrefixCut = prefixCutHeader
			}
			other.PrefixBytes = drawPrefix(g, other.PrefixCut)
			crash = append(crash, s, other)
			continue
		case s.Operation == opRestart:
			s.Repeats = cfg.RecoveryRepeats
		}
		crash = append(crash, s)
	}
	count := 0
	for _, s := range crash {
		count += s.crashes()
	}
	hooks := crashHooks()
	for count < cfg.Cycles {
		s := newStep(hooks[g.IntN(len(hooks))], false)
		if s.Hook == failpoint.PrefixFailpoint {
			s.PrefixCut = []string{prefixCutHeader, prefixCutBody}[g.IntN(2)]
			s.PrefixBytes = drawPrefix(g, s.PrefixCut)
		}
		crash = append(crash, s)
		count += s.crashes()
	}
	g.Shuffle(len(crash), func(i, j int) { crash[i], crash[j] = crash[j], crash[i] })

	var io []mdlStep
	for _, hook := range ioErrorHooks() {
		s := mdlStep{Kind: stepIOError, Hook: hook, Action: harness.ActionIOError, Mandatory: true}
		s.Operation = ioRows[hook].operation(g)
		if s.Operation == opMutation {
			s.Mutation = "PUT"
		}
		if hook == failpoint.PrefixFailpoint {
			s.PrefixCut = []string{prefixCutHeader, prefixCutBody}[g.IntN(2)]
			s.PrefixBytes = drawPrefix(g, s.PrefixCut)
		}
		io = append(io, s)
	}
	g.Shuffle(len(io), func(i, j int) { io[i], io[j] = io[j], io[i] })

	steps := append(crash, io...)
	for _, k := range corruptionKinds {
		steps = append(steps, mdlStep{Kind: stepCorruption, Corruption: k, Mandatory: true})
	}
	for _, k := range guardKinds {
		steps = append(steps, mdlStep{Kind: stepGuard, Guard: k, Mandatory: true})
	}
	for i := range steps {
		steps[i].Step = i
	}
	opSeed := g.Uint64()
	return mdlPlan{
		Seed:        harness.FormatSeed(seed),
		OpSeed:      harness.FormatSeed(opSeed),
		Config:      cfg,
		CrashCycles: count,
		Steps:       steps,
		opSeed:      opSeed,
	}, nil
}

// planCoverage returns the coverage table the plan would fill if every
// step succeeded; a plan with a hole is a bug in buildMDLPlan.
func planCoverage(p mdlPlan) *coverage {
	cov := newCoverage(p.Config.Cycles)
	for _, s := range p.Steps {
		switch s.Kind {
		case stepCrash:
			if s.Operation == opRestart {
				for i := 1; i <= s.Repeats; i++ {
					cov.crash(s.Hook, s.Step, i)
				}
			} else {
				cov.crash(s.Hook, s.Step, 1)
			}
			if s.Hook == failpoint.PrefixFailpoint {
				cov.prefixCut(s.PrefixCut, s.Step)
			}
		case stepIOError:
			cov.ioError(s.Hook, s.Step)
		case stepCorruption:
			cov.corruption(s.Corruption, s.Step)
		case stepGuard:
			cov.guard(s.Guard, s.Step)
		}
	}
	return cov
}
