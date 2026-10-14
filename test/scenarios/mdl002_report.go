// Owner: Fića.
//
// mdl002_report.go is the campaign report of CP1-MDL-002 (spec §29.6,
// "Zahtev pokrivenosti/ponovljivosti"): one record per cycle or iteration
// with the seed, the cycle, the hook, the action and its activation, the
// matrix row, the classification of the request and response, the
// digests of the allowed candidates and the observed manifest, WAL and
// SSTable IDs; and the final coverage table in four parts: CRASH,
// IO_ERROR, corruption or missing authoritative source, startup guard.
//
// The coverage table is filled only from evidence the campaign observed
// (a CRASH exit with the token's activation line, a token status, an
// observed FAILED with its category, a passed guard subcase), never from
// the plan. Any requirement without evidence is a hole, and a hole fails
// the scenario: it is never a skip (CLAUDE.md §10-K6).

package scenarios

import (
	"fmt"
	"slices"
	"strings"
)

// Coverage parts (spec §29.6).
const (
	partCrash      = "CRASH"
	partIOError    = "IO_ERROR"
	partCorruption = "CORRUPTION_OR_MISSING_SOURCE"
	partGuard      = "STARTUP_GUARD"
)

// coverageItem is one row of the coverage table.
type coverageItem struct {
	Part        string `json:"part"`
	Item        string `json:"item"`
	Requirement string `json:"requirement"`
	// Need is the count the requirement asks for; Count what was seen.
	Need    int   `json:"need"`
	Count   int   `json:"count"`
	Steps   []int `json:"steps"`
	Covered bool  `json:"covered"`
}

// coverage collects evidence per item; requirements are fixed at creation.
type coverage struct {
	items  []*coverageItem
	index  map[string]*coverageItem
	cycles int // crash cycles with evidence
	need   int // required crash cycles
}

func covKey(part, item string) string { return part + "\x00" + item }

// newCoverage lists every requirement of spec §29.6 for a campaign of at
// least cycles crash cycles. The names come from the failpoint catalog,
// so a new mandatory name can never be left out of the table.
func newCoverage(cycles int) *coverage {
	c := &coverage{index: map[string]*coverageItem{}, need: cycles}
	add := func(part, item, req string, need int) {
		it := &coverageItem{Part: part, Item: item, Requirement: req, Need: need, Steps: []int{}}
		c.items = append(c.items, it)
		c.index[covKey(part, item)] = it
	}
	for _, h := range crashHooks() {
		add(partCrash, h, "CRASH u stanju u kom je granica dostižna", 1)
		if isRecoveryHook(h) {
			add(partCrash, h+"#repeated", "ponovljen pad na hook-u oporavka (bootstrap pravilo)", 1)
		}
	}
	add(partCrash, "wal.after-record-prefix#cut-"+prefixCutHeader, "presek unutar zaštićenog zaglavlja okvira", 1)
	add(partCrash, "wal.after-record-prefix#cut-"+prefixCutBody, "presek iza zaštićenog zaglavlja okvira", 1)
	for _, h := range ioErrorHooks() {
		add(partIOError, h, "obe kolone matrice IO_ERROR", 1)
	}
	for _, k := range corruptionKinds {
		add(partCorruption, k, "izričit FAILED sa kategorijom", 1)
	}
	for _, k := range guardKinds {
		add(partGuard, k, "podslučaj zaštite pokretanja", 1)
	}
	return c
}

func (c *coverage) hit(part, item string, step int) {
	it, ok := c.index[covKey(part, item)]
	if !ok {
		// Evidence for an item nobody required is recorded too, so the
		// table never hides what the campaign did.
		it = &coverageItem{Part: part, Item: item, Requirement: "nije obavezno", Steps: []int{}}
		c.items = append(c.items, it)
		c.index[covKey(part, item)] = it
	}
	it.Count++
	if !slices.Contains(it.Steps, step) {
		it.Steps = append(it.Steps, step)
	}
	it.Covered = it.Count >= it.Need
}

// crash records the n-th crash (from 1) in a row on hook in step.
func (c *coverage) crash(hook string, step, n int) {
	c.hit(partCrash, hook, step)
	c.cycles++
	if isRecoveryHook(hook) && n >= 2 {
		c.hit(partCrash, hook+"#repeated", step)
	}
}

func (c *coverage) prefixCut(cut string, step int) {
	c.hit(partCrash, "wal.after-record-prefix#cut-"+cut, step)
}

func (c *coverage) ioError(hook string, step int) { c.hit(partIOError, hook, step) }
func (c *coverage) corruption(k string, step int) { c.hit(partCorruption, k, step) }
func (c *coverage) guard(k string, step int)      { c.hit(partGuard, k, step) }

// table returns the rows: the four parts in order, items as created.
func (c *coverage) table() []coverageItem {
	out := make([]coverageItem, 0, len(c.items)+1)
	for _, part := range []string{partCrash, partIOError, partCorruption, partGuard} {
		for _, it := range c.items {
			if it.Part == part {
				out = append(out, *it)
			}
		}
		if part == partCrash {
			out = append(out, coverageItem{Part: partCrash, Item: "#cycles",
				Requirement: fmt.Sprintf("najmanje %d ciklusa pada i restarta", c.need),
				Need:        c.need, Count: c.cycles, Steps: []int{}, Covered: c.cycles >= c.need})
		}
	}
	return out
}

// holes lists every requirement without enough evidence.
func (c *coverage) holes() []string {
	var out []string
	for _, it := range c.table() {
		if it.Need > 0 && !it.Covered {
			out = append(out, fmt.Sprintf("%s %s: %d/%d", it.Part, it.Item, it.Count, it.Need))
		}
	}
	return out
}

// holesError is the failure of a campaign with holes.
func holesError(holes []string) error {
	return Fail("coverage", "tabela pokrivenosti ima %d rupa (rupa je pad testa, nikad preskakanje): %s",
		len(holes), strings.Join(holes, "; "))
}

// Results of a cycle record.
const (
	resultPassed = "PASSED"
	resultFailed = "FAILED"
)

// evidenceRecord is what proved that a hook was reached.
type evidenceRecord struct {
	Source      string  `json:"source"` // "log" after a CRASH, "status" for a live process
	Token       string  `json:"token"`
	Hook        string  `json:"hook"`
	Action      string  `json:"action"`
	State       string  `json:"state,omitempty"`
	Hit         int64   `json:"hit"`
	Trigger     int64   `json:"trigger"`
	PrefixBytes *int64  `json:"prefixBytes,omitempty"`
	FrameLength *int64  `json:"frameLength,omitempty"`
	ExitKind    string  `json:"exitKind,omitempty"`
	ExitCode    *int    `json:"exitCode,omitempty"`
	RequestID   *string `json:"requestId,omitempty"`
	// Cycle is the crash cycle (from 1) this evidence counts as; 0 for a
	// crash that only prepares a state (the torn tail of a recovery step).
	Cycle        int `json:"cycle,omitempty"`
	RepeatNumber int `json:"repeat,omitempty"`
}

// requestRecord is the classification of one client request.
type requestRecord struct {
	Index      int    `json:"index"`
	RequestID  string `json:"requestId,omitempty"`
	Op         string `json:"op"`
	Key        string `json:"key,omitempty"`
	ValueLen   *int   `json:"valueLen,omitempty"`
	FrameLen   int64  `json:"frameLength,omitempty"`
	Outcome    string `json:"outcome"`
	HTTPStatus int    `json:"httpStatus,omitempty"`
	Code       string `json:"code,omitempty"`
	// Fate is APPLIED, ABSENT or AMBIGUOUS (mutations; mdl002_model.go).
	Fate   string `json:"fate,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// observedIDs are the IDs and generations a cycle saw.
type observedIDs struct {
	ManifestGenerationBefore *int64   `json:"manifestGenerationBefore,omitempty"`
	ManifestGenerationOnDisk *int64   `json:"manifestGenerationOnDisk,omitempty"`
	ManifestGenerationAfter  *int64   `json:"manifestGenerationAfter,omitempty"`
	WALSegmentIDsOnDisk      []int64  `json:"walSegmentIdsOnDisk,omitempty"`
	SSTableIDsOnDisk         []int64  `json:"sstableIdsOnDisk,omitempty"`
	TempFilesOnDisk          []string `json:"tempFilesOnDisk,omitempty"`
	ActiveWALSegmentAfter    *int64   `json:"activeWalSegmentAfter,omitempty"`
	NextSequenceBefore       *int64   `json:"nextSequenceBefore,omitempty"`
	NextSequenceAfter        *int64   `json:"nextSequenceAfter,omitempty"`
	FatalCode                string   `json:"fatalCode,omitempty"`
}

// checkRecord is one physical, lifecycle or logical check.
type checkRecord struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
}

// cycleRecord is one entry of the campaign report.
type cycleRecord struct {
	Entry int    `json:"entry"`
	Step  int    `json:"step"`
	Kind  string `json:"kind"`
	// Cycle is the crash cycle number (from 1), 0 outside the crash cycles.
	Cycle      int              `json:"cycle,omitempty"`
	Hook       string           `json:"hook,omitempty"`
	Action     string           `json:"action,omitempty"`
	Operation  string           `json:"operation,omitempty"`
	AfterHits  int64            `json:"afterHits"`
	Row        string           `json:"row,omitempty"`
	Corruption string           `json:"corruption,omitempty"`
	Guard      string           `json:"guard,omitempty"`
	Evidence   []evidenceRecord `json:"evidence"`
	Confirmed  int              `json:"confirmedBeforeTarget"`
	Request    *requestRecord   `json:"request,omitempty"`
	// CandidatesBefore are the digests allowed before recovery (≤ 2);
	// CandidateAfter the one the exact reads kept.
	CandidatesBefore []string      `json:"candidatesBefore"`
	CandidateAfter   string        `json:"candidateAfter,omitempty"`
	IDs              observedIDs   `json:"observedIds"`
	Checks           []checkRecord `json:"checks"`
	Result           string        `json:"result"`
	Error            string        `json:"error,omitempty"`
}

// campaignReport is campaign.json.
type campaignReport struct {
	SchemaVersion int            `json:"schemaVersion"`
	CaseID        string         `json:"caseId"`
	Seed          string         `json:"seed"`
	Plan          mdlPlan        `json:"plan"`
	Cycles        []*cycleRecord `json:"cycles"`
	CrashCycles   int            `json:"crashCycles"`
	Coverage      []coverageItem `json:"coverage"`
	Holes         []string       `json:"holes"`
	Result        string         `json:"result"`
	Failure       string         `json:"failure,omitempty"`
}
