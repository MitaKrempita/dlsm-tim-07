// Owner: Boki.
//
// mdl001.go runs CP1-MDL-001, the seeded state-machine model test (spec
// §29.6; docs/tim/boki.md, task 9): the seeded plan, the sequential run
// with every read compared to the model at once, manual and automatic
// maintenance with evidence, and the failure report. The planned restarts
// with their physical oracle and the final offline inspectors are in
// mdl001_restart.go, the invalid-request phase in mdl001_invalid.go.
// The seven parts of spec §28:
//
//  1. Initial state: an empty volume, MEMTABLE_MAX_BYTES = memtable-max-bytes,
//     counters reset before the measured run; key-space keys drawn by
//     test/model.OpGen.
//  2. Operations: operations seeded client operations by mix from
//     model.OpGen, one at a time; at planned boundaries between two
//     operations manual flushes, manual compactions and restarts (SIGKILL,
//     a new process over the same directory, READY within 20 s). Then the
//     makeup, the deterministic invalid-request phase, the final reads,
//     and SIGKILL with inspect manifest, inspect wal and inspect sstable
//     for every table. The X-Request-Id of operation i is
//     CP1-MDL-001.<seed>.op-<i>, of bad request j CP1-MDL-001.<seed>.bad-<j>.
//  3. Failpoint or damage: none; a restart is SIGKILL between operations,
//     never during a client operation (maintenance may be running).
//  4. Client outcome: PUT and DELETE must get 200, GET 200 or 404 as the
//     model says, SCAN 200. Any other outcome (400, 500, 503, 504, a lost
//     connection, a client timeout) fails the run at that index; the K3
//     fate is only a diagnostic, the model never branches and no request
//     is repeated (spec §29.6 "Dozvoljeni ishodi": no ambiguity here).
//     Each bad request must get 400 VALUE_TOO_LARGE (the value one byte
//     over the maximum) or 400 INVALID_REQUEST (everything else).
//  5. Logical model: test/model.Model, changed only after a 200; every GET
//     and SCAN is compared when it returns; after every restart and at the
//     end every key and the scans by parts and over the whole range.
//     Maintenance, restarts and bad requests never change it.
//  6. Files and lifecycle: READY between restarts; at least
//     min-manual-flushes and min-compactions manual operations with result
//     PUBLISHED, and an automatic compaction observed in maintenance status
//     and published by compactionPublications. After every restart: the
//     stopped directory's manifest references only present, well-named
//     files and did not go back; nextSequence and the new ACTIVE WAL
//     segment are above every sequence and ID seen before, nextTableId
//     above every published table ID, and every table published after
//     the restart above every table ID seen before it, orphans and
//     temporary outputs included; orphan and temporary files are removed
//     and never referenced; the status
//     serves MANIFEST.json; maintenance back to NONE/IDLE. A bad request
//     changes neither nextSequence, the WAL counters and segment lengths,
//     the MemTables, the manifest nor any file. The final inspectors
//     report every authoritative file VALID.
//  7. Invariants: I3 (the largest sequence wins across both MemTables and
//     every table), I4 (orphans never become authoritative), I6 (repeated
//     recovery gives the same state), I8 (tombstones survive flush,
//     compaction and restart), I9 (READY only over a valid manifest and
//     WAL). Not proven: linearizability of concurrent operations (one
//     operation in flight), durability over an OS crash or a lying disk
//     (SIGKILL keeps the page cache, CLAUDE.md §10-K13), a crash inside a
//     mutation (MDL-002, WAL-*), any seed other than the one run.
//
// The plan and its rules are in DESIGN.md, "CP1-MDL-001".

package scenarios

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
	"dlsm/test/model"
)

const (
	mdl001ScanPart             = 64    // keys per part of the final scans
	mdl001RecentOps            = 100   // spec §29.6: the last 100 operations of a failure
	mdl001MaintenanceTimeoutMs = 10000 // X-Request-Timeout-Ms of a manual flush or compaction (PI §17.2 maximum)
	mdl001MakeupMaxValue       = 64    // largest value of a makeup PUT
	mdl001FailStatusWait       = 2 * time.Second
	mdl001Art                  = "mdl001.json"
	mdl001PlanArt              = "mdl001-plan.json"
	mdl001AutoArt              = "mdl001-auto-compaction-status.json"
)

// Reasons of a manual maintenance call in the report.
const (
	reasonScheduled = "scheduled" // a boundary of the plan
	reasonDebt      = "debt"      // retried from an earlier boundary
	reasonPrep      = "prep"      // the flush before a compaction with fewer than two tables
	reasonMakeup    = "makeup"    // after the last operation, to reach a minimum
)

// mdl001Params are the CP1-MDL-001 inputs the staff may change (spec §30;
// CLAUDE.md §10-K11). Defaults are the spec minimums (K14).
var mdl001Params = []ParamSpec{
	{Name: "operations", Kind: IntParam, Default: "10000", Min: 1, Max: 1_000_000,
		Help: "broj sekvencijalnih klijentskih operacija (§29.6 MDL-001: najmanje 10 000; §30 broj operacija)"},
	{Name: "key-space", Kind: IntParam, Default: "512", Min: model.MinKeySpace, Max: 10_000,
		Help: "broj različitih ključeva (§29.6: najmanje 512; §30 ključevi)"},
	{Name: "mix", Kind: StringParam, Default: "45/20/20/15",
		Help: "procenti PUT/DELETE/GET/SCAN, zbir 100 (§29.6 preporučena raspodela; §30)"},
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "16384", Min: 1024, Max: 1 << 30,
		Help: "MEMTABLE_MAX_BYTES (§29.6 manji prag; §30 MemTable prag; CLAUDE.md §10-K14)"},
	{Name: "min-manual-flushes", Kind: IntParam, Default: "20", Min: 0, Max: 10_000,
		Help: "najmanje ručnih flush-eva sa rezultatom PUBLISHED (§29.6: najmanje 20; §30 minimumi održavanja)"},
	{Name: "min-compactions", Kind: IntParam, Default: "5", Min: 0, Max: 10_000,
		Help: "najmanje ručnih compaction-a sa rezultatom PUBLISHED; NO_OP se ne broji (§29.6: najmanje 5)"},
	{Name: "restarts", Kind: IntParam, Default: "10", Min: 0, Max: 10_000,
		Help: "broj SIGKILL restarta između operacija (§29.6: najmanje 10; §30 mesta restarta)"},
	{Name: "max-value-bytes", Kind: IntParam, Default: "262144", Min: 1, Max: harness.MaxValueLength,
		Help: "najveća generisana vrednost (§30 prazne vrednosti i vrednosti maksimalne veličine)"},
	{Name: "request-timeout-ms", Kind: IntParam, Default: "5000", Min: 100, Max: 10_000,
		Help: "X-Request-Timeout-Ms svake javne operacije (PI §17.2); ne podiže se da bi kampanja prošla"},
	{Name: "value-shape", Kind: StringParam, Default: "10/15/40/30",
		Help: "procenti PUT vrednosti prazne/ponovljene/1-64 B/65-4096 B, zbir najviše 100; ostatak je preko 4 KiB, od toga svaka deseta tačno max-value-bytes (§29.6 raspodela veličina vrednosti; §30)"},
	{Name: "restart-at", Kind: StringParam, Default: "seed",
		Help: "mesta restarta: seed (iz seed-a) ili granice odvojene zarezom, granica b je između operacija b-1 i b, u 1..operations-1, najmanje restarts komada (§29.6 mesta restarta; §30)"},
}

// mdl001Config holds the resolved parameters.
type mdl001Config struct {
	Operations       int              `json:"operations"`
	KeySpace         int              `json:"keySpace"`
	Mix              model.Mix        `json:"mix"`
	MaxValueBytes    int              `json:"maxValueBytes"`
	MemtableMaxBytes int64            `json:"memtableMaxBytes"`
	MinFlushes       int              `json:"minManualFlushes"`
	MinCompactions   int              `json:"minCompactions"`
	Restarts         int              `json:"restarts"`
	RequestTimeoutMs int              `json:"requestTimeoutMs"`
	Values           model.ValueShape `json:"valueShape"`
	RestartAt        []int            `json:"restartAt"` // nil: the seed places the restarts
}

// mdl001ConfigFrom reads the resolved parameters.
func mdl001ConfigFrom(p Params) (mdl001Config, error) {
	mix, err := parseMix(p.String("mix"))
	if err != nil {
		return mdl001Config{}, err
	}
	values, err := parseValueShape(p.String("value-shape"))
	if err != nil {
		return mdl001Config{}, err
	}
	restartAt, err := parseRestartAt(p.String("restart-at"))
	if err != nil {
		return mdl001Config{}, err
	}
	return mdl001Config{
		Values:           values,
		RestartAt:        restartAt,
		Operations:       int(p.Int("operations")),
		KeySpace:         int(p.Int("key-space")),
		Mix:              mix,
		MaxValueBytes:    int(p.Int("max-value-bytes")),
		MemtableMaxBytes: p.Int("memtable-max-bytes"),
		MinFlushes:       int(p.Int("min-manual-flushes")),
		MinCompactions:   int(p.Int("min-compactions")),
		Restarts:         int(p.Int("restarts")),
		RequestTimeoutMs: int(p.Int("request-timeout-ms")),
	}, nil
}

// parseMix parses "P/D/G/S": four decimal percentages that sum to 100.
func parseMix(s string) (model.Mix, error) {
	n, sum, err := parsePercents("mix", s, "PUT/DELETE/GET/SCAN, npr. 45/20/20/15")
	if err != nil {
		return model.Mix{}, err
	}
	if sum != 100 {
		return model.Mix{}, fmt.Errorf("mix %q: zbir je %d, ne 100", s, sum)
	}
	return model.Mix{Put: n[0], Delete: n[1], Get: n[2], Scan: n[3]}, nil
}

// parseValueShape parses "E/R/S/M": the percentages of empty, repeated,
// 1..64-byte and 65..4096-byte values, summing to at most 100.
func parseValueShape(s string) (model.ValueShape, error) {
	n, sum, err := parsePercents("value-shape", s, "prazne/ponovljene/1-64 B/65-4096 B, npr. 10/15/40/30")
	if err != nil {
		return model.ValueShape{}, err
	}
	if sum > 100 {
		return model.ValueShape{}, fmt.Errorf("value-shape %q: zbir je %d, više od 100", s, sum)
	}
	return model.ValueShape{Empty: n[0], Repeat: n[1], Small: n[2], Medium: n[3]}, nil
}

// parsePercents parses four "/"-separated non-negative decimal integers.
func parsePercents(name, s, want string) (n [4]int, sum int, err error) {
	parts := strings.Split(s, "/")
	if len(parts) != 4 {
		return n, 0, fmt.Errorf("%s %q: očekivano %s", name, s, want)
	}
	for i, part := range parts {
		v, err := strconv.Atoi(part)
		if err != nil || v < 0 || part != strconv.Itoa(v) {
			return n, 0, fmt.Errorf("%s %q: %q nije nenegativan ceo procenat", name, s, part)
		}
		n[i], sum = v, sum+v
	}
	return n, sum, nil
}

// parseRestartAt parses "seed" (nil: the seed places the restarts) or
// comma-separated boundaries, returned sorted. Their range and number
// depend on operations and restarts and are checked with the plan.
func parseRestartAt(s string) ([]int, error) {
	if s == "seed" {
		return nil, nil
	}
	var out []int
	for _, part := range strings.Split(s, ",") {
		v, err := strconv.Atoi(part)
		if err != nil || v < 0 || part != strconv.Itoa(v) {
			return nil, fmt.Errorf("restart-at %q: %q nije granica (nenegativan ceo broj)", s, part)
		}
		out = append(out, v)
	}
	slices.Sort(out)
	return out, nil
}

// genConfig is the team's default generator with the scenario's mix, key
// space, largest value and value shape.
func (c mdl001Config) genConfig() model.GenConfig {
	g := model.DefaultGenConfig()
	g.Mix, g.KeySpace, g.MaxValueBytes, g.Values = c.Mix, c.KeySpace, c.MaxValueBytes, c.Values
	return g
}

// mdl001Schedule holds the planned boundaries. Boundary b lies between
// operation b-1 and operation b, so it is in 1..operations-1: maintenance
// and restarts never come before the first or after the last operation,
// and a restart never interrupts one (spec §29.6 "Dozvoljeni ishodi").
// Each list is sorted; at one boundary flushes go first, then
// compactions, then restarts.
type mdl001Schedule struct {
	Flushes     []int `json:"flushes"`
	Compactions []int `json:"compactions"`
	Restarts    []int `json:"restarts"`
}

// mdl001OpDesc describes one operation without its value bytes: the length
// and SHA-256 identify a value, as in the trace (spec §28.1, part 2).
// Index is -1 for a call that is not a generated operation.
type mdl001OpDesc struct {
	Index    int    `json:"index"`
	Kind     string `json:"kind"`
	Key      string `json:"key,omitempty"`
	ValueLen *int   `json:"valueLen,omitempty"`
	ValueSHA string `json:"valueSha256,omitempty"`
	Start    string `json:"start,omitempty"`
	End      string `json:"end,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}

func (d mdl001OpDesc) same(o mdl001OpDesc) bool {
	if (d.ValueLen == nil) != (o.ValueLen == nil) || d.ValueLen != nil && *d.ValueLen != *o.ValueLen {
		return false
	}
	d.ValueLen, o.ValueLen = nil, nil
	return d == o
}

func describeOp(op model.Op) mdl001OpDesc {
	d := mdl001OpDesc{Index: op.Index, Kind: op.Kind.String()}
	switch op.Kind {
	case model.OpPut:
		n := len(op.Value)
		d.Key, d.ValueLen, d.ValueSHA = op.Key, &n, sha256Hex(op.Value)
	case model.OpDelete, model.OpGet:
		d.Key = op.Key
	case model.OpScan:
		d.Start, d.End, d.Limit = op.Start, op.End, op.Limit
	}
	return d
}

func describePut(key string, value []byte) mdl001OpDesc {
	n := len(value)
	return mdl001OpDesc{Index: -1, Kind: "PUT", Key: key, ValueLen: &n, ValueSHA: sha256Hex(value)}
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// mdl001Plan is the whole schedule, fixed before the first step. Digest is
// SHA-256 over the JSON of every other field.
type mdl001Plan struct {
	Seed       string         `json:"seed"`
	MakeupSeed string         `json:"makeupSeed"`
	Config     mdl001Config   `json:"config"`
	Schedule   mdl001Schedule `json:"schedule"`
	Ops        []mdl001OpDesc `json:"operations"`
	Digest     string         `json:"digest"`
}

// mdl001Stream is the seeded stream of one run: the key space, the
// schedule, the makeup seed and then the operations, all drawn in this
// order from one harness.Gen. The plan drains one stream; the run draws
// its own and checks every operation against the plan.
type mdl001Stream struct {
	gen        *model.OpGen
	schedule   mdl001Schedule
	makeupSeed uint64
}

func newMDL001Stream(seed uint64, cfg mdl001Config) (*mdl001Stream, error) {
	if cfg.Operations < 1 {
		return nil, fmt.Errorf("operations %d < 1", cfg.Operations)
	}
	if cfg.Operations < 2 && cfg.MinFlushes+cfg.MinCompactions+cfg.Restarts > 0 {
		return nil, fmt.Errorf("operations %d: održavanje i restarti idu između dve operacije, potrebne su bar dve", cfg.Operations)
	}
	g := harness.NewGen(seed)
	og, err := model.NewOpGen(g, cfg.genConfig())
	if err != nil {
		return nil, err
	}
	r := g.Rand()
	s := &mdl001Stream{gen: og, schedule: mdl001Schedule{
		Flushes:     drawBoundaries(r, cfg.MinFlushes, cfg.Operations),
		Compactions: drawBoundaries(r, cfg.MinCompactions, cfg.Operations),
		Restarts:    drawBoundaries(r, cfg.Restarts, cfg.Operations),
	}}
	s.makeupSeed = r.Uint64()
	// restart-at replaces only the places: the seeded ones are still
	// drawn, so the operations and the rest of the schedule stay the seed's.
	if cfg.RestartAt != nil {
		if len(cfg.RestartAt) < cfg.Restarts {
			return nil, fmt.Errorf("restart-at %v: %d mesta, restarts traži najmanje %d", cfg.RestartAt, len(cfg.RestartAt), cfg.Restarts)
		}
		for _, b := range cfg.RestartAt {
			if b < 1 || b > cfg.Operations-1 {
				return nil, fmt.Errorf("restart-at %v: granica %d van 1..%d", cfg.RestartAt, b, cfg.Operations-1)
			}
		}
		s.schedule.Restarts = slices.Clone(cfg.RestartAt)
		slices.Sort(s.schedule.Restarts)
	}
	return s, nil
}

// drawBoundaries draws n sorted boundaries in 1..ops-1.
func drawBoundaries(r *rand.Rand, n, ops int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = 1 + r.IntN(ops-1)
	}
	slices.Sort(out)
	return out
}

func buildMDL001Plan(seed uint64, cfg mdl001Config) (mdl001Plan, error) {
	s, err := newMDL001Stream(seed, cfg)
	if err != nil {
		return mdl001Plan{}, err
	}
	p := mdl001Plan{Seed: harness.FormatSeed(seed), MakeupSeed: harness.FormatSeed(s.makeupSeed), Config: cfg,
		Schedule: s.schedule, Ops: make([]mdl001OpDesc, cfg.Operations)}
	for i := range p.Ops {
		p.Ops[i] = describeOp(s.gen.Next())
	}
	data, err := json.Marshal(p) // Digest is still empty
	if err != nil {
		return mdl001Plan{}, err
	}
	p.Digest = sha256Hex(data)
	return p, nil
}

// mdl001OpRequestID is the X-Request-Id of generated operation index: from
// the scenario ID, the seed and the index from 0 (CLAUDE.md §10-K7). The
// "op-" part keeps it apart from the harness's automatic IDs, so it does
// not move when the number of other calls depends on timing.
func mdl001OpRequestID(caseID string, seed uint64, index int) string {
	return caseID + "." + harness.FormatSeed(seed) + ".op-" + strconv.Itoa(index)
}

// checkMutationResult accepts only 200 for a valid PUT or DELETE.
func checkMutationResult(res *harness.Result) error {
	return res.Expect(http.StatusOK, "")
}

// checkGetResult compares a GET with the model: 200 with the exact bytes
// (an empty value as "") when the model has key, 404 NOT_FOUND otherwise.
func checkGetResult(res *harness.Result, m *model.Model, key string) error {
	want, ok := m.Get(key)
	if !ok {
		if err := res.Expect(http.StatusNotFound, "NOT_FOUND"); err != nil {
			return fmt.Errorf("model nema %q: %w", key, err)
		}
		return nil
	}
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return fmt.Errorf("model ima %q (%d B): %w", key, len(want), err)
	}
	if !res.Found || string(res.Value) != string(want) {
		return fmt.Errorf("GET %q vratio %d B (SHA-256 %s), model %d B (%s)", key, len(res.Value),
			short(sha256Hex(res.Value)), len(want), short(sha256Hex(want)))
	}
	if len(want) == 0 && (res.Envelope.Value == nil || *res.Envelope.Value != "") {
		return fmt.Errorf("GET %q: prazna vrednost nije \"value\":\"\"", key)
	}
	return nil
}

// checkScanResult compares a SCAN with model.Scan: the same live keys in
// the same order, the same bytes, at most limit of them.
func checkScanResult(res *harness.Result, m *model.Model, start, end string, limit int) error {
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	if len(res.Items) > limit {
		return fmt.Errorf("SCAN [%q,%q) vratio %d stavki preko limita %d", start, end, len(res.Items), limit)
	}
	want := m.Scan(start, end, limit)
	for i := 0; i < len(res.Items) || i < len(want); i++ {
		switch {
		case i >= len(want):
			return fmt.Errorf("SCAN [%q,%q) limit %d: višak stavke %d %q; model ima %d", start, end, limit, i, res.Items[i].Key, len(want))
		case i >= len(res.Items):
			return fmt.Errorf("SCAN [%q,%q) limit %d: nedostaje stavka %d %q; vraćeno %d", start, end, limit, i, want[i].Key, len(res.Items))
		case res.Items[i].Key != want[i].Key:
			return fmt.Errorf("SCAN [%q,%q): stavka %d je %q, model %q", start, end, i, res.Items[i].Key, want[i].Key)
		case string(res.Items[i].Value) != string(want[i].Value):
			return fmt.Errorf("SCAN [%q,%q): stavka %d %q ima %d B, model %d B", start, end, i, want[i].Key,
				len(res.Items[i].Value), len(want[i].Value))
		}
	}
	return nil
}

// mutationK3Note says what CLAUDE.md §10-K3 would conclude from a failed
// mutation's outcome. It is a diagnostic only: MDL-001 neither branches
// the model nor repeats the request.
func mutationK3Note(res *harness.Result) string {
	fate, reason, err := classifyMutation(clientObs{Outcome: res.Outcome, HTTPStatus: res.HTTPStatus, Code: res.Envelope.Code})
	if err != nil {
		return "K3: " + err.Error()
	}
	return fmt.Sprintf("K3: %s (%s); MDL-001 ne grana model i ne ponavlja zahtev", fate, reason)
}

// scanParts splits keys (sorted) into contiguous ranges of size keys; the
// last one ends at model.ScanCeiling, so together they cover every key.
func scanParts(keys []string, size int) [][2]string {
	var parts [][2]string
	for j := 0; j < len(keys); j += size {
		end := model.ScanCeiling
		if j+size < len(keys) {
			end = keys[j+size]
		}
		parts = append(parts, [2]string{keys[j], end})
	}
	return parts
}

// --- report ---

type mdl001Counters struct {
	Operations                 int `json:"operations"`
	Puts                       int `json:"puts"`
	Deletes                    int `json:"deletes"`
	Gets                       int `json:"gets"`
	Scans                      int `json:"scans"`
	ManualFlushesPublished     int `json:"manualFlushesPublished"`
	ManualFlushesNoOp          int `json:"manualFlushesNoOp"`
	PrepFlushes                int `json:"prepFlushes"`
	ManualCompactionsPublished int `json:"manualCompactionsPublished"`
	CompactionsDeferred        int `json:"compactionsDeferred"`
	MakeupRounds               int `json:"makeupRounds"`
	MakeupPuts                 int `json:"makeupPuts"`
	MaintenanceScans           int `json:"maintenanceScans"`
	Restarts                   int `json:"restarts"`
	InvalidRequests            int `json:"invalidRequests"`
	FinalGets                  int `json:"finalGets"`
	FinalScans                 int `json:"finalScans"`
}

// mdl001AutoEvidence is the proof of an automatic compaction: seen in the
// maintenance status outside any manual call (calls are sequential), and
// published per compactionPublications beyond the manual publications.
type mdl001AutoEvidence struct {
	Observed           bool                       `json:"observed"`
	SeenInStatus       bool                       `json:"seenInMaintenanceStatus"`
	SeenAt             string                     `json:"seenAt,omitempty"`
	Maintenance        *harness.MaintenanceStatus `json:"maintenance,omitempty"`
	Published          int64                      `json:"publishedByCounter"`
	PublishedAt        string                     `json:"publishedAt,omitempty"`
	ManifestGeneration *int64                     `json:"manifestGeneration,omitempty"`
	StatusArtifact     string                     `json:"statusArtifact,omitempty"`
}

type mdl001MaintenanceRecord struct {
	Boundary           int     `json:"boundary"` // operation it precedes; -1 after the last
	Kind               string  `json:"kind"`     // FLUSH or COMPACTION
	Reason             string  `json:"reason"`
	Result             string  `json:"result"` // PUBLISHED, NO_OP or DEFERRED
	ManifestGeneration *int64  `json:"manifestGeneration,omitempty"`
	TableIDs           []int64 `json:"tableIds,omitempty"` // published or input tables
	OutputTableID      *int64  `json:"outputTableId,omitempty"`
	SSTableCount       *int64  `json:"sstableCount,omitempty"` // of a deferred compaction
}

type mdl001ItemDesc struct {
	Key      string `json:"key"`
	ValueLen int    `json:"valueLen"`
	ValueSHA string `json:"valueSha256"`
}

type mdl001Expect struct {
	Present  *bool            `json:"present,omitempty"`
	ValueLen *int             `json:"valueLen,omitempty"`
	ValueSHA string           `json:"valueSha256,omitempty"`
	Items    []mdl001ItemDesc `json:"items,omitempty"`
}

type mdl001Actual struct {
	Outcome    string           `json:"outcome"`
	HTTPStatus int              `json:"httpStatus,omitempty"`
	Code       string           `json:"code,omitempty"`
	Err        string           `json:"transportError,omitempty"`
	CheckErr   string           `json:"envelopeError,omitempty"`
	Found      bool             `json:"found"`
	ValueLen   *int             `json:"valueLen,omitempty"`
	ValueSHA   string           `json:"valueSha256,omitempty"`
	Items      []mdl001ItemDesc `json:"items,omitempty"`
}

// mdl001Failure is everything spec §29.6 asks of a failure: the index
// from 0, the last 100 operations, the model digest, the actual response
// and the manifest generation; plus the status before and right after.
type mdl001Failure struct {
	Phase              string                 `json:"phase"`
	Error              string                 `json:"error"`
	OperationIndex     *int                   `json:"operationIndex"`
	Operation          *mdl001OpDesc          `json:"operation,omitempty"`
	RequestID          string                 `json:"requestId,omitempty"`
	Expected           *mdl001Expect          `json:"expected,omitempty"`
	Actual             *mdl001Actual          `json:"actual,omitempty"`
	K3                 string                 `json:"k3,omitempty"`
	ModelDigest        string                 `json:"modelDigest"`
	LiveKeys           int                    `json:"liveKeys"`
	ManifestGeneration *int64                 `json:"manifestGeneration"`
	StatusBefore       *harness.StorageStatus `json:"statusBefore"`
	StatusBeforeReadAt string                 `json:"statusBeforeReadAt,omitempty"`
	StatusAfter        *harness.StorageStatus `json:"statusAfter"`
	StatusAfterError   string                 `json:"statusAfterError,omitempty"`
	LastOperations     []mdl001OpRecord       `json:"lastOperations"`
}

// mdl001OpRecord is one entry of the last operations: the call, its
// outcome and the maintenance done since the previous call.
type mdl001OpRecord struct {
	mdl001OpDesc
	RequestID  string   `json:"requestId"`
	Outcome    string   `json:"outcome"`
	HTTPStatus int      `json:"httpStatus,omitempty"`
	Code       string   `json:"code,omitempty"`
	Returned   string   `json:"returned,omitempty"`
	Before     []string `json:"maintenanceBefore,omitempty"`
}

type mdl001Report struct {
	SchemaVersion    int                       `json:"schemaVersion"`
	CaseID           string                    `json:"caseId"`
	Seed             string                    `json:"seed"`
	MakeupSeed       string                    `json:"makeupSeed"`
	PlanDigest       string                    `json:"planDigest"`
	Config           mdl001Config              `json:"config"`
	Schedule         mdl001Schedule            `json:"schedule"`
	ResetEpoch       int64                     `json:"resetEpoch"`
	Counters         mdl001Counters            `json:"counters"`
	AutoCompaction   mdl001AutoEvidence        `json:"autoCompaction"`
	Maintenance      []mdl001MaintenanceRecord `json:"maintenance"`
	Restarts         []mdl001RestartRecord     `json:"restarts"`
	Invalid          *mdl001InvalidPhase       `json:"invalidRequests"`
	Inspect          []mdl001InspectRecord     `json:"finalInspect"`
	Seen             mdl001Seen                `json:"seen"`
	FinalModelDigest string                    `json:"finalModelDigest,omitempty"`
	DurationMs       int64                     `json:"durationMs"`
	PhaseMs          map[string]int64          `json:"phaseMs"`
	Result           string                    `json:"result"`
	Error            string                    `json:"error,omitempty"`
	Failure          *mdl001Failure            `json:"failure"`
}

// --- run ---

type mdl001Run struct {
	ctx    context.Context
	env    *Env
	c      *harness.Case
	cfg    mdl001Config
	plan   mdl001Plan
	stream *mdl001Stream
	keys   []string
	m      *model.Model
	makeup *harness.Gen
	rep    *mdl001Report
	began  time.Time

	sub  *harness.Subcase
	node *harness.ChildProcess
	cl   *harness.Client

	epoch             int64          // resetEpoch of the measured interval of the current process
	manualCompactions int64          // PUBLISHED manual compactions since epoch, for the automatic count
	autoBase          int64          // automatic compactions counted by earlier processes
	seen              mdl001Seen     // largest sequence and IDs seen so far
	knownTables       map[int64]bool // every published table ID seen so far
	tableFloor        int64          // largest table ID seen before the last restart (newTablesAbove)
	phaseTime         map[string]time.Duration
	flushDebt         int
	compactDebt       int
	where             string // the position for evidence, e.g. "granica 812"
	recent            []mdl001OpRecord
	before            []string // maintenance since the last call
	lastStatus        *harness.StorageStatus
	lastStatusAt      string
	statusErr         error
}

// runMDL001 is the body of CP1-MDL-001.
func runMDL001(ctx context.Context, env *Env) (err error) {
	env.Phase("plan")
	cfg, err := mdl001ConfigFrom(env.Params)
	if err != nil {
		return Fail("plan", "%v", err)
	}
	plan, err := buildMDL001Plan(env.Seed, cfg)
	if err != nil {
		return Fail("plan", "%v", err)
	}
	stream, err := newMDL001Stream(env.Seed, cfg)
	if err != nil {
		return Fail("plan", "%v", err)
	}
	r := &mdl001Run{ctx: ctx, env: env, c: env.Case, cfg: cfg, plan: plan, stream: stream, keys: stream.gen.Keys(),
		m: model.New(), makeup: harness.NewGen(stream.makeupSeed), began: time.Now(), knownTables: map[int64]bool{},
		rep: &mdl001Report{SchemaVersion: 1, CaseID: env.Case.ID(), Seed: plan.Seed, MakeupSeed: plan.MakeupSeed,
			PlanDigest: plan.Digest, Config: cfg, Schedule: plan.Schedule,
			Maintenance: []mdl001MaintenanceRecord{}, Restarts: []mdl001RestartRecord{},
			Inspect: []mdl001InspectRecord{}, PhaseMs: map[string]int64{}}}
	defer func() { err = r.finish(err) }()
	env.RecordID("planDigest", plan.Digest)
	data, err := json.MarshalIndent(plan, "", " ")
	if err == nil {
		_, err = r.c.SaveArtifact(mdl001PlanArt, append(data, '\n'))
	}
	if err != nil {
		return Fail("plan", "%s: %v", mdl001PlanArt, err)
	}
	return r.execute()
}

// finish writes mdl001.json however the run ended.
func (r *mdl001Run) finish(runErr error) error {
	r.rep.DurationMs = time.Since(r.began).Milliseconds()
	r.rep.Seen = r.seen
	for name, d := range r.phaseTime {
		r.rep.PhaseMs[name] = d.Milliseconds()
	}
	r.rep.Result = resultPassed
	if runErr != nil {
		r.rep.Result, r.rep.Error = resultFailed, runErr.Error()
	}
	data, err := json.MarshalIndent(r.rep, "", "  ")
	if err == nil {
		_, err = r.c.SaveArtifact(mdl001Art, append(data, '\n'))
	}
	if err != nil {
		// A failed run keeps its own phase (the runner finds it with
		// errors.As); the lost report is said beside it.
		runErr = errors.Join(runErr, Fail("report", "%s: %v", mdl001Art, err))
	}
	return runErr
}

func (r *mdl001Run) execute() error {
	r.env.Phase("setup")
	sub, err := r.c.Subcase("campaign")
	if err != nil {
		return Fail("setup", "%v", err)
	}
	node, err := r.c.NewNode(sub, "standalone", "")
	if err != nil {
		return Fail("setup", "%v", err)
	}
	r.sub, r.node, r.cl = sub, node, r.c.NewClient(sub, node)

	r.env.Phase("start")
	r.where = "start"
	t0 := time.Now()
	if err := r.startReady(); err != nil {
		return Fail("start", "dlsm serve ne dostiže READY na praznom volumenu: %v", err)
	}
	reset, _, err := r.cl.ResetStats(r.ctx)
	if err != nil {
		return Fail("start", "reset brojača: %v", err)
	}
	r.epoch, r.rep.ResetEpoch = reset.ResetEpoch, reset.ResetEpoch
	r.env.RecordID("resetEpoch", strconv.FormatInt(r.epoch, 10))
	if _, err := r.readStatus("posle reseta brojača"); err != nil {
		return Fail("start", "status: %v", err)
	}
	r.spent("start", t0)

	r.env.Phase("operations")
	sch := r.plan.Schedule
	var fi, ci, ri int
	for i := 0; i < r.cfg.Operations; i++ {
		if err := r.ctx.Err(); err != nil {
			return r.fail("operations", nil, "kampanja prekinuta pre operacije %d: %v", i, err)
		}
		var nf, nc, nr int
		for ; fi < len(sch.Flushes) && sch.Flushes[fi] == i; fi++ {
			nf++
		}
		for ; ci < len(sch.Compactions) && sch.Compactions[ci] == i; ci++ {
			nc++
		}
		for ; ri < len(sch.Restarts) && sch.Restarts[ri] == i; ri++ {
			nr++
		}
		if nf+nc+nr+r.flushDebt+r.compactDebt > 0 {
			if err := r.boundary(i, nf, nc, nr); err != nil {
				return err
			}
		}
		op := r.stream.gen.Next()
		d := describeOp(op)
		if !d.same(r.plan.Ops[i]) {
			index := i
			return r.fail("plan", &mdl001Failure{OperationIndex: &index, Operation: &d},
				"operacija %d (%+v) nije jednaka planu (%+v): tok nije deterministički", i, d, r.plan.Ops[i])
		}
		t := time.Now()
		if err := r.runOp(op, d); err != nil {
			return err
		}
		r.spent("operations", t)
	}
	r.env.OraclePassed(fmt.Sprintf("MDL-001: svih %d operacija, svako čitanje jednako modelu", r.cfg.Operations))
	if len(r.rep.Restarts) != len(sch.Restarts) {
		return r.fail("coverage", nil, "izvršeno %d od %d planiranih restarta", len(r.rep.Restarts), len(sch.Restarts))
	}
	for _, step := range []struct {
		name string
		run  func() error
	}{
		{"makeup", r.makeupPhase},
		{"invalid-requests", r.invalidPhase},
		{"final-oracle", r.finalOracle},
		{"final-inspect", r.finalInspect},
	} {
		t := time.Now()
		if err := step.run(); err != nil {
			return err
		}
		r.spent(step.name, t)
	}
	return nil
}

// spent adds the time since t to the report's time of part name, so a run
// over its budget shows where the time went.
func (r *mdl001Run) spent(name string, t time.Time) {
	if r.phaseTime == nil {
		r.phaseTime = map[string]time.Duration{}
	}
	r.phaseTime[name] += time.Since(t)
}

func (r *mdl001Run) startReady() error {
	ctx, cancel := context.WithTimeout(r.ctx, mdlReadyWait)
	defer cancel()
	opts := harness.StartOptions{TestMode: true, MemtableMaxBytes: r.cfg.MemtableMaxBytes}
	if err := harness.Restart(ctx, r.node, opts); err != nil {
		return err
	}
	if err := harness.WaitReady(ctx, r.cl, r.node); err != nil {
		return fmt.Errorf("%w%s%s", err, stderrTail(r.node), stdoutTail(r.node))
	}
	return nil
}

// runOp sends one generated operation and compares it with the model.
func (r *mdl001Run) runOp(op model.Op, d mdl001OpDesc) error {
	var req harness.Request
	switch op.Kind {
	case model.OpPut:
		req = harness.PutRequest(op.Key, op.Value)
		r.rep.Counters.Puts++
	case model.OpDelete:
		req = harness.DeleteRequest(op.Key)
		r.rep.Counters.Deletes++
	case model.OpGet:
		req = harness.GetRequest(op.Key)
		r.rep.Counters.Gets++
	case model.OpScan:
		req = harness.ScanRequest(op.Start, op.End, op.Limit)
		r.rep.Counters.Scans++
	}
	id := mdl001OpRequestID(r.c.ID(), r.env.Seed, op.Index)
	r.env.RecordOperation(int64(op.Index))
	res := r.call(d, req.WithRequestID(id))
	r.rep.Counters.Operations++
	var err error
	switch op.Kind {
	case model.OpPut:
		if err = checkMutationResult(res); err == nil {
			r.m.Put(op.Key, op.Value)
		}
	case model.OpDelete:
		if err = checkMutationResult(res); err == nil {
			r.m.Delete(op.Key)
		}
	case model.OpGet:
		err = checkGetResult(res, r.m, op.Key)
	case model.OpScan:
		err = checkScanResult(res, r.m, op.Start, op.End, op.Limit)
	}
	if err != nil {
		return r.failCall(fmt.Sprintf("operations/op-%05d", op.Index), d, res, err)
	}
	return nil
}

// call sends one public request with the scenario's deadline and records
// it among the last operations.
func (r *mdl001Run) call(d mdl001OpDesc, req harness.Request) *harness.Result {
	res := r.cl.Call(r.ctx, req.WithTimeoutMs(r.cfg.RequestTimeoutMs))
	rec := mdl001OpRecord{mdl001OpDesc: d, RequestID: res.RequestID, Outcome: string(res.Outcome),
		HTTPStatus: res.HTTPStatus, Code: res.Envelope.Code, Before: r.before}
	switch {
	case d.Kind == "GET" && res.Found:
		rec.Returned = fmt.Sprintf("%d B", len(res.Value))
	case d.Kind == "SCAN" && res.HTTPStatus == http.StatusOK:
		rec.Returned = fmt.Sprintf("%d stavki", len(res.Items))
	}
	r.before = nil
	r.pushRecent(rec)
	return res
}

func (r *mdl001Run) pushRecent(rec mdl001OpRecord) {
	if len(r.recent) == mdl001RecentOps {
		r.recent = slices.Delete(r.recent, 0, 1)
	}
	r.recent = append(r.recent, rec)
}

// boundary runs the maintenance planned before operation i (and the debt
// of earlier boundaries), then the restarts planned there.
func (r *mdl001Run) boundary(i, nf, nc, nr int) error {
	r.where = fmt.Sprintf("granica %d", i)
	r.env.Phase(fmt.Sprintf("boundary-%05d", i))
	t := time.Now()
	debt := r.flushDebt
	r.flushDebt = 0
	for k, n := 0, debt+nf; k < n; k++ {
		published, err := r.manualFlush(i, reasonOf(k, debt))
		if err != nil {
			return err
		}
		if !published { // NO_OP: the rest would be NO_OP too, until a mutation
			r.flushDebt = n - k
			break
		}
	}
	r.spent("flushes", t)
	t = time.Now()
	debt = r.compactDebt
	r.compactDebt = 0
	for k, n := 0, debt+nc; k < n; k++ {
		published, err := r.manualCompaction(i, reasonOf(k, debt))
		if err != nil {
			return err
		}
		if !published {
			r.compactDebt = n - k
			break
		}
	}
	r.spent("compactions", t)
	for k := 0; k < nr; k++ {
		t = time.Now()
		if err := r.restart(i); err != nil {
			return err
		}
		r.spent("restarts", t)
	}
	_ = r.env.RecordModel(r.modelSummary(i))
	r.env.OraclePassed(fmt.Sprintf("MDL-001: operacije 0..%d i održavanje na granici %d jednaki modelu", i-1, i))
	r.env.Phase("operations")
	return nil
}

func reasonOf(k, debt int) string {
	if k < debt {
		return reasonDebt
	}
	return reasonScheduled
}

// manualFlush runs one manual flush; only PUBLISHED counts.
func (r *mdl001Run) manualFlush(boundary int, reason string) (bool, error) {
	_, raw, _ := r.cl.Flush(r.ctx, mdl001MaintenanceTimeoutMs)
	out, err := decodeFlush(raw)
	if err != nil {
		return false, r.fail(r.phaseNow(), nil, "ručni flush (%s, %s): %v", reason, r.where, err)
	}
	g := out.ManifestGeneration
	r.rep.Maintenance = append(r.rep.Maintenance, mdl001MaintenanceRecord{Boundary: boundary, Kind: "FLUSH", Reason: reason,
		Result: out.Result, ManifestGeneration: &g, TableIDs: out.PublishedTableIDs})
	if err := r.tables(out.PublishedTableIDs...); err != nil {
		return false, r.fail(r.phaseNow(), nil, "ručni flush (%s, %s): %v", reason, r.where, err)
	}
	r.env.RecordID("manifestGeneration", strconv.FormatInt(g, 10))
	r.before = append(r.before, "FLUSH "+out.Result)
	if out.Result != "PUBLISHED" {
		r.rep.Counters.ManualFlushesNoOp++
		return false, nil
	}
	r.rep.Counters.ManualFlushesPublished++
	if reason == reasonPrep {
		r.rep.Counters.PrepFlushes++
	}
	// The engine queues an automatic compaction under engineLock before the
	// flush answers (spec §20.1), so the status read right away shows it,
	// unless the worker already finished it.
	if _, err := r.readStatus("odmah posle ručnog flush-a"); err != nil {
		return false, r.fail(r.phaseNow(), nil, "status posle ručnog flush-a (%s): %v", r.where, err)
	}
	return true, r.maintenanceScan("flush")
}

// tables takes published table IDs: the largest one seen, and the guard
// that a table new to the run is above the last restart's floor.
func (r *mdl001Run) tables(ids ...int64) error {
	r.seen.addTables(ids...)
	return newTablesAbove(r.knownTables, r.tableFloor, ids)
}

// manualCompaction runs one manual compaction over an idle node with at
// least two tables (a flush first when the active MemTable has entries).
// With fewer it is deferred to the next boundary; NO_OP with two or more
// tables is a failure of the engine.
func (r *mdl001Run) manualCompaction(boundary int, reason string) (bool, error) {
	st, err := r.waitIdle("pre ručnog compaction-a")
	if err != nil {
		return false, r.fail(r.phaseNow(), nil, "mirovanje pre ručnog compaction-a (%s): %v", r.where, err)
	}
	if st.Manifest.SSTableCount < 2 && st.ActiveMemtable.EntryCount > 0 {
		if _, err := r.manualFlush(boundary, reasonPrep); err != nil {
			return false, err
		}
		if st, err = r.waitIdle("pre ručnog compaction-a, posle flush-a"); err != nil {
			return false, r.fail(r.phaseNow(), nil, "mirovanje posle flush-a pre compaction-a (%s): %v", r.where, err)
		}
	}
	tables := st.Manifest.SSTableCount
	if tables < 2 {
		r.rep.Counters.CompactionsDeferred++
		r.rep.Maintenance = append(r.rep.Maintenance, mdl001MaintenanceRecord{Boundary: boundary, Kind: "COMPACTION",
			Reason: reason, Result: "DEFERRED", SSTableCount: &tables})
		r.before = append(r.before, "COMPACTION DEFERRED")
		return false, nil
	}
	_, raw, _ := r.cl.Compact(r.ctx, mdl001MaintenanceTimeoutMs)
	out, err := decodeCompact(raw)
	if err != nil {
		return false, r.fail(r.phaseNow(), nil, "ručni compaction (%s, %s): %v", reason, r.where, err)
	}
	g := out.ManifestGeneration
	r.rep.Maintenance = append(r.rep.Maintenance, mdl001MaintenanceRecord{Boundary: boundary, Kind: "COMPACTION", Reason: reason,
		Result: out.Result, ManifestGeneration: &g, TableIDs: out.InputTableIDs, OutputTableID: out.OutputTableID})
	ids := slices.Clone(out.InputTableIDs)
	if out.OutputTableID != nil {
		ids = append(ids, *out.OutputTableID)
	}
	if err := r.tables(ids...); err != nil {
		return false, r.fail(r.phaseNow(), nil, "ručni compaction (%s, %s): %v", reason, r.where, err)
	}
	r.env.RecordID("manifestGeneration", strconv.FormatInt(g, 10))
	r.before = append(r.before, "COMPACTION "+out.Result)
	if out.Result != "PUBLISHED" {
		return false, r.fail(r.phaseNow(), nil, "ručni compaction vratio %s nad %d objavljenih tabela u mirovanju (%s)", out.Result, tables, r.where)
	}
	r.manualCompactions++
	r.rep.Counters.ManualCompactionsPublished++
	return true, r.maintenanceScan("compaction")
}

// maintenanceScan checks that a published maintenance did not change the
// logical state: one SCAN over the whole range.
func (r *mdl001Run) maintenanceScan(what string) error {
	r.rep.Counters.MaintenanceScans++
	d := mdl001OpDesc{Index: -1, Kind: "SCAN", Start: r.keys[0], End: model.ScanCeiling, Limit: model.MaxScanLimit}
	res := r.call(d, harness.ScanRequest(d.Start, d.End, d.Limit))
	if err := checkScanResult(res, r.m, d.Start, d.End, d.Limit); err != nil {
		return r.failCall(r.phaseNow(), d, res, fmt.Errorf("SCAN celog opsega posle ručnog %s (%s): %w", what, r.where, err))
	}
	return nil
}

// readStatus reads the storage status once.
func (r *mdl001Run) readStatus(where string) (*harness.StorageStatus, error) {
	st, _, err := r.cl.StorageStatus(r.ctx)
	if err != nil {
		return nil, err
	}
	r.observe(st, r.where+": "+where)
	return st, r.statusErr
}

// waitIdle waits for READY with no maintenance running or due
// (maintenanceIdle, mdl002.go), observing every status it reads.
func (r *mdl001Run) waitIdle(what string) (*harness.StorageStatus, error) {
	ctx, cancel := context.WithTimeout(r.ctx, mdlStatusWait)
	defer cancel()
	where := r.where + ": " + what
	st, err := harness.WaitStatus(ctx, r.cl, r.node, "maintenance-idle", func(st *harness.StorageStatus) (bool, string) {
		r.observe(st, where)
		return maintenanceIdle(st)
	})
	if err != nil {
		return nil, err
	}
	return st, r.statusErr
}

// observe keeps the last status and the IDs it shows, checks that the
// counters are those of the measured interval and collects the automatic
// compaction evidence.
func (r *mdl001Run) observe(st *harness.StorageStatus, where string) {
	r.lastStatus, r.lastStatusAt = st, where
	r.seen.addStatus(st)
	ids := make([]int64, 0, len(st.SSTables))
	for _, t := range st.SSTables {
		ids = append(ids, t.TableID)
	}
	if m := st.Maintenance; m != nil {
		ids = append(ids, m.InputTableIDs...)
	}
	if err := newTablesAbove(r.knownTables, r.tableFloor, ids); err != nil && r.statusErr == nil {
		r.statusErr = fmt.Errorf("%v (%s)", err, where)
	}
	if st.Manifest != nil {
		r.env.RecordID("manifestGeneration", strconv.FormatInt(st.Manifest.ManifestGeneration, 10))
	}
	if st.Stats == nil || st.Stats.ResetEpoch != r.epoch {
		if r.statusErr == nil {
			r.statusErr = fmt.Errorf("status bez brojača merenog intervala (resetEpoch %d) na %s", r.epoch, where)
		}
		return
	}
	a := &r.rep.AutoCompaction
	if m := st.Maintenance; m != nil && !a.SeenInStatus && (m.Operation == "COMPACTION" || m.AutoCompactionQueued) {
		mm := *m
		mm.InputTableIDs = slices.Clone(m.InputTableIDs)
		a.SeenInStatus, a.SeenAt, a.Maintenance = true, where, &mm
	}
	auto := r.autoBase + st.Stats.CompactionPublications - r.manualCompactions
	if st.Stats.CompactionPublications < r.manualCompactions && r.statusErr == nil {
		r.statusErr = fmt.Errorf("compactionPublications %d manji od %d objavljenih ručnih compaction-a (%s)",
			st.Stats.CompactionPublications, r.manualCompactions, where)
	}
	if auto > a.Published {
		a.Published = auto
		if a.PublishedAt == "" {
			a.PublishedAt = where
			if st.Manifest != nil {
				g := st.Manifest.ManifestGeneration
				a.ManifestGeneration = &g
			}
			// The status is the evidence: without its artifact the run fails.
			data, err := json.MarshalIndent(st, "", "  ")
			if err == nil {
				a.StatusArtifact, err = r.c.SaveArtifact(mdl001AutoArt, append(data, '\n'))
			}
			if err != nil && r.statusErr == nil {
				r.statusErr = fmt.Errorf("%s: %v", mdl001AutoArt, err)
			}
		}
	}
	a.Observed = a.SeenInStatus && a.Published > 0
}

// makeupPhase reaches the minimums the boundaries did not (a NO_OP flush,
// a deferred compaction) and an observed automatic compaction, by a fixed
// rule: one makeup PUT from the makeup seed, then the missing compaction,
// or a flush (four flushed tables queue an automatic compaction, §20.1).
// It never draws from the operation generator, so operation indices stay.
func (r *mdl001Run) makeupPhase() error {
	r.env.Phase("makeup")
	r.where = "posle poslednje operacije"
	if _, err := r.waitIdle("pre dopune"); err != nil {
		return r.fail("makeup", nil, "mirovanje posle poslednje operacije: %v", err)
	}
	c := &r.rep.Counters
	need := func() bool {
		return c.ManualFlushesPublished < r.cfg.MinFlushes || c.ManualCompactionsPublished < r.cfg.MinCompactions ||
			!r.rep.AutoCompaction.Observed
	}
	limit := r.cfg.MinFlushes + r.cfg.MinCompactions + 16
	for round := 0; need(); round++ {
		if round == limit {
			a := r.rep.AutoCompaction
			return r.fail("coverage", nil, "posle %d krugova dopune: ručnih flush-eva %d/%d, ručnih compaction-a %d/%d, automatski compaction opažen u statusu %v, objavljen po brojaču %d",
				limit, c.ManualFlushesPublished, r.cfg.MinFlushes, c.ManualCompactionsPublished, r.cfg.MinCompactions, a.SeenInStatus, a.Published)
		}
		c.MakeupRounds++
		r.where = fmt.Sprintf("dopuna %d", round)
		if err := r.makeupPut(); err != nil {
			return err
		}
		if c.ManualCompactionsPublished < r.cfg.MinCompactions {
			if _, err := r.manualCompaction(-1, reasonMakeup); err != nil {
				return err
			}
			continue
		}
		if _, err := r.manualFlush(-1, reasonMakeup); err != nil {
			return err
		}
		if _, err := r.waitIdle("posle flush-a dopune"); err != nil {
			return r.fail("makeup", nil, "mirovanje posle flush-a dopune: %v", err)
		}
	}
	return nil
}

// makeupPut puts one makeup value (1..64 bytes) and reads it back.
func (r *mdl001Run) makeupPut() error {
	g := r.makeup.Rand()
	key := r.keys[g.IntN(len(r.keys))]
	value := r.makeup.Value(1 + g.IntN(mdl001MakeupMaxValue))
	d := describePut(key, value)
	res := r.call(d, harness.PutRequest(key, value))
	if err := checkMutationResult(res); err != nil {
		return r.failCall("makeup", d, res, err)
	}
	r.m.Put(key, value)
	r.rep.Counters.MakeupPuts++
	gd := mdl001OpDesc{Index: -1, Kind: "GET", Key: key}
	get := r.call(gd, harness.GetRequest(key))
	if err := checkGetResult(get, r.m, key); err != nil {
		return r.failCall("makeup", gd, get, err)
	}
	return nil
}

// finalOracle reads every key, the scans by parts and over the whole
// range, and checks the coverage and the idle maintenance.
func (r *mdl001Run) finalOracle() error {
	r.env.Phase("final-oracle")
	r.where = "završni oracle"
	st, err := r.waitIdle("završno mirovanje")
	if err != nil {
		return r.fail("final-oracle", nil, "održavanje se ne vraća u mirovanje: %v", err)
	}
	if st.Maintenance.Phase != "IDLE" {
		return r.fail("final-oracle", nil, "maintenance.phase %s u mirovanju, očekivano IDLE", st.Maintenance.Phase)
	}
	gets, scans, err := r.readAll("final-oracle")
	r.rep.Counters.FinalGets, r.rep.Counters.FinalScans = gets, scans
	if err != nil {
		return err
	}
	if st, err = r.readStatus("posle završnih čitanja"); err != nil {
		return r.fail("final-oracle", nil, "status: %v", err)
	}
	c, a := r.rep.Counters, r.rep.AutoCompaction
	switch {
	case st.Lifecycle != harness.LifecycleReady:
		return r.fail("final-oracle", nil, "lifecycle %s, očekivano READY", st.Lifecycle)
	case c.ManualFlushesPublished < r.cfg.MinFlushes || c.ManualCompactionsPublished < r.cfg.MinCompactions:
		return r.fail("coverage", nil, "ručnih flush-eva %d/%d, ručnih compaction-a %d/%d", c.ManualFlushesPublished, r.cfg.MinFlushes,
			c.ManualCompactionsPublished, r.cfg.MinCompactions)
	case !a.Observed:
		return r.fail("coverage", nil, "automatski compaction nije opažen (status %v, brojač %d)", a.SeenInStatus, a.Published)
	}
	r.rep.FinalModelDigest = r.m.Digest()
	_ = r.env.RecordModel(r.modelSummary(r.cfg.Operations))
	r.env.OraclePassed("MDL-001: završni GET svih ključeva, SCAN po delovima i celog opsega, pokrivenost održavanja")
	return nil
}

// --- failure ---

func (r *mdl001Run) phaseNow() string { return r.env.Progress().Phase }

func (r *mdl001Run) liveKeys() int {
	if len(r.keys) == 0 {
		return 0
	}
	return len(r.m.Scan(r.keys[0], model.ScanCeiling, math.MaxInt))
}

func (r *mdl001Run) modelSummary(afterOps int) map[string]any {
	return map[string]any{"digest": r.m.Digest(), "liveKeys": r.liveKeys(), "afterOperations": afterOps}
}

// failCall records a failed client call: what the model expected and what
// came back, then fails like fail.
func (r *mdl001Run) failCall(phase string, d mdl001OpDesc, res *harness.Result, cause error) error {
	f := &mdl001Failure{Operation: &d, RequestID: res.RequestID, Actual: actualOf(res)}
	if d.Index >= 0 {
		i := d.Index
		f.OperationIndex = &i
	}
	switch d.Kind {
	case "GET":
		v, ok := r.m.Get(d.Key)
		f.Expected = &mdl001Expect{Present: &ok}
		if ok {
			n := len(v)
			f.Expected.ValueLen, f.Expected.ValueSHA = &n, sha256Hex(v)
		}
	case "SCAN":
		f.Expected = &mdl001Expect{Items: []mdl001ItemDesc{}}
		for _, it := range r.m.Scan(d.Start, d.End, d.Limit) {
			f.Expected.Items = append(f.Expected.Items, mdl001ItemDesc{Key: it.Key, ValueLen: len(it.Value), ValueSHA: sha256Hex(it.Value)})
		}
	case "PUT", "DELETE":
		f.K3 = mutationK3Note(res)
	}
	return r.fail(phase, f, "%s %s: %v", d.Kind, res.RequestID, cause)
}

func actualOf(res *harness.Result) *mdl001Actual {
	a := &mdl001Actual{Outcome: string(res.Outcome), HTTPStatus: res.HTTPStatus, Code: res.Envelope.Code, Err: res.Err, Found: res.Found}
	if res.CheckErr != nil {
		a.CheckErr = res.CheckErr.Error()
	}
	if res.Found {
		n := len(res.Value)
		a.ValueLen, a.ValueSHA = &n, sha256Hex(res.Value)
	}
	for _, it := range res.Items {
		a.Items = append(a.Items, mdl001ItemDesc{Key: it.Key, ValueLen: len(it.Value), ValueSHA: sha256Hex(it.Value)})
	}
	return a
}

// fail fills the failure block of mdl001.json and the Env record (spec
// §29.6 "Zahtev ponovljivosti") and returns the failure of phase.
func (r *mdl001Run) fail(phase string, f *mdl001Failure, format string, args ...any) error {
	err := Fail(phase, format, args...)
	if f == nil {
		f = &mdl001Failure{}
	}
	f.Phase, f.Error = phase, err.Error()
	f.ModelDigest, f.LiveKeys = r.m.Digest(), r.liveKeys()
	f.StatusBefore, f.StatusBeforeReadAt = r.lastStatus, r.lastStatusAt
	if r.cl != nil {
		// The run's context may be over (budget); the status still helps.
		ctx, cancel := context.WithTimeout(context.Background(), mdl001FailStatusWait)
		st, _, serr := r.cl.StorageStatus(ctx)
		cancel()
		if serr != nil {
			f.StatusAfterError = serr.Error()
		}
		f.StatusAfter = st
	}
	for _, st := range []*harness.StorageStatus{f.StatusAfter, f.StatusBefore} {
		if st != nil && st.Manifest != nil {
			g := st.Manifest.ManifestGeneration
			f.ManifestGeneration = &g
			r.env.RecordID("manifestGeneration", strconv.FormatInt(g, 10))
			break
		}
	}
	f.LastOperations = slices.Clone(r.recent)
	if f.LastOperations == nil {
		f.LastOperations = []mdl001OpRecord{}
	}
	r.rep.Failure = f
	summary := map[string]any{"digest": f.ModelDigest, "liveKeys": f.LiveKeys}
	if f.OperationIndex != nil {
		summary["operationIndex"] = *f.OperationIndex
	}
	_ = r.env.RecordModel(summary)
	return err
}
