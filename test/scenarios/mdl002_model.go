// Owner: Fića.
//
// mdl002_model.go is the logical oracle of CP1-MDL-002: a set of at most
// two complete candidate models and the classification of each mutation's
// outcome before the model is updated (spec §9.3, §28.3 table, §29.6
// "Pravilo ažuriranja modela"; CLAUDE.md §10-K3).
//
// It is independent of the storage engine: no import of internal/{engine,
// wal,memtable,sstable,manifest,record} and no shared merge or decoding
// (CLAUDE.md §0.9, spec §28.3). A candidate is a map from key to value
// bytes; a DELETE removes the key, an empty value stays present.
//
// Update rule:
//   - APPLIED (200, or a hook that proves the WAL force): the mutation is
//     applied to every candidate, so every confirmed operation is in all
//     of them;
//   - ABSENT (rejected before any append, or a hook before the complete
//     frame): no candidate changes;
//   - AMBIGUOUS (complete frame possibly written, force not proven): each
//     candidate branches into "without" and "with"; equal results merge.
//     At most one mutation is in flight, so more than two candidates is a
//     bug of the campaign, never a wider oracle (spec §28.3).
//
// After a healthy recovery the campaign reads every key of its key space
// and one full scan; the observed state equals at most one candidate
// (exact reads eliminate the rest) and must equal at least one.

package scenarios

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"dlsm/test/harness"
)

// Fates of a mutation (spec §9.3).
const (
	fateApplied   = "APPLIED"
	fateAbsent    = "ABSENT"
	fateAmbiguous = "AMBIGUOUS"
)

// maxCandidates is the bound of spec §28.3 with one mutation in flight.
const maxCandidates = 2

// mutation is one PUT or DELETE.
type mutation struct {
	Kind  string // "PUT" or "DELETE"
	Key   string
	Value []byte // nil for DELETE; non-nil (maybe empty) for PUT
}

// clientObs is what the client and the failpoint evidence say about one
// mutation.
type clientObs struct {
	Outcome    harness.Outcome
	HTTPStatus int
	Code       string
	// Hook is the failpoint on which the flow of this very mutation
	// provably stopped: a CRASH exit with the token's activation line, an
	// IO_ERROR whose token status shows the trigger, or a crash while
	// paused. "" when no hook stopped it; a hook released from PAUSE is
	// not evidence, the response is (CLAUDE.md §10-K3).
	Hook string
}

// mutationHookFate is the fate a stopping hook proves for the mutation in
// flight (spec §9.3; §29.6 CRASH matrix; CLAUDE.md §10-K3). The two
// rotation hooks are reached by the next mutation before it is given a
// sequence (team default, CLAUDE.md §11, "Ko izvršava rotaciju zbog
// praga"; proposal, awaiting Paja), so that mutation has no frame.
var mutationHookFate = map[string]string{
	"wal.before-append":                         fateAbsent,
	"wal.after-record-prefix":                   fateAbsent,
	"wal.after-append.before-sync":              fateAmbiguous,
	"wal.after-sync.before-memtable":            fateApplied,
	"memtable.after-apply.before-response":      fateApplied,
	"rotation.after-new-wal-sync.before-switch": fateAbsent,
	"rotation.after-switch.before-flush":        fateAbsent,
}

// classifyMutation returns the fate of a mutation and the reason, or an
// error when the observation contradicts itself (e.g. 200 after a crash
// before the force), which is a failure of the scenario.
func classifyMutation(o clientObs) (string, string, error) {
	if o.Hook != "" {
		fate, ok := mutationHookFate[o.Hook]
		if !ok {
			return "", "", fmt.Errorf("hook %s does not decide a mutation", o.Hook)
		}
		if o.Outcome == harness.OutcomeResponse {
			switch {
			case o.HTTPStatus == http.StatusOK && fate != fateApplied:
				return "", "", fmt.Errorf("200 posle zaustavljanja na %s, pre dokazanog Sync", o.Hook)
			case o.HTTPStatus != http.StatusOK && o.HTTPStatus != http.StatusInternalServerError:
				return "", "", fmt.Errorf("HTTP %d %s posle zaustavljanja na %s", o.HTTPStatus, o.Code, o.Hook)
			}
		}
		return fate, "hook " + o.Hook + " (tok je na njemu stao)", nil
	}
	switch o.Outcome {
	case harness.OutcomeNotSent:
		return fateAbsent, "zahtev nije poslat", nil
	case harness.OutcomeTimeout, harness.OutcomeNoResponse:
		return fateAmbiguous, "bez odgovora i bez dokaza hook-a (" + string(o.Outcome) + ")", nil
	}
	switch o.HTTPStatus {
	case http.StatusOK:
		return fateApplied, "200", nil
	case http.StatusBadRequest, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		// Rejected before a sequence: the deadline is checked only before
		// it is assigned (CLAUDE.md §10-B9).
		return fateAbsent, fmt.Sprintf("HTTP %d %s: odbijeno pre dodele sequence", o.HTTPStatus, o.Code), nil
	case http.StatusInternalServerError:
		return fateAmbiguous, "500 bez dokaza hook-a", nil
	}
	return "", "", fmt.Errorf("HTTP %d %s is not a mutation outcome", o.HTTPStatus, o.Code)
}

// kvState is one complete candidate model.
type kvState map[string][]byte

func (s kvState) clone() kvState {
	out := make(kvState, len(s))
	for k, v := range s {
		out[k] = bytes.Clone(v)
		if v != nil && out[k] == nil {
			out[k] = []byte{}
		}
	}
	return out
}

func (s kvState) apply(m mutation) {
	switch m.Kind {
	case "PUT":
		v := bytes.Clone(m.Value)
		if v == nil {
			v = []byte{} // an empty value stays present, never nil (CLAUDE.md §10-B15)
		}
		s[m.Key] = v
	case "DELETE":
		delete(s, m.Key)
	default:
		panic("scenarios: unknown mutation kind " + m.Kind)
	}
}

// digest is SHA-256 over the sorted entries: key length (2 bytes), key,
// value length (4 bytes), value. It identifies a candidate in the report.
func (s kvState) digest() string {
	h := sha256.New()
	var n [4]byte
	for _, k := range slices.Sorted(maps.Keys(s)) {
		binary.BigEndian.PutUint16(n[:2], uint16(len(k)))
		h.Write(n[:2])
		h.Write([]byte(k))
		binary.BigEndian.PutUint32(n[:], uint32(len(s[k])))
		h.Write(n[:])
		h.Write(s[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// candidates is the set of allowed complete models.
type candidates struct {
	states []kvState
}

func newCandidates() *candidates { return &candidates{states: []kvState{{}}} }

// update applies m with the given fate.
func (c *candidates) update(m mutation, fate string) error {
	switch fate {
	case fateAbsent:
		return nil
	case fateApplied:
		for _, s := range c.states {
			s.apply(m)
		}
		return nil
	case fateAmbiguous:
		var next []kvState
		seen := map[string]bool{}
		for _, s := range c.states {
			with := s.clone()
			with.apply(m)
			for _, cand := range []kvState{s, with} {
				d := cand.digest()
				if !seen[d] {
					seen[d] = true
					next = append(next, cand)
				}
			}
		}
		if len(next) > maxCandidates {
			return fmt.Errorf("%d kandidata posle dvosmislene mutacije %s %q: najviše jedna mutacija sme biti u toku (spec §28.3)",
				len(next), m.Kind, m.Key)
		}
		c.states = next
		return nil
	}
	return fmt.Errorf("unknown fate %q", fate)
}

// digests returns the candidate digests in order.
func (c *candidates) digests() []string {
	out := make([]string, 0, len(c.states))
	for _, s := range c.states {
		out = append(out, s.digest())
	}
	return out
}

// single returns the only candidate; more than one is a campaign bug at
// the points where it is called (between a recovery and the next
// ambiguous mutation).
func (c *candidates) single() (kvState, error) {
	if len(c.states) != 1 {
		return nil, fmt.Errorf("%d candidates where exactly one is expected", len(c.states))
	}
	return c.states[0], nil
}

// resolve keeps the candidates equal to observed. The observation is a
// complete read of the key space, so at most one candidate can match;
// none means a lost confirmed operation, a resurrected value, a partial
// value or an impossible mix.
func (c *candidates) resolve(observed kvState) (string, error) {
	want := observed.digest()
	for _, s := range c.states {
		if s.digest() == want {
			c.states = []kvState{s}
			return want, nil
		}
	}
	return "", fmt.Errorf("opaženo stanje (%s) ne odgovara nijednom od %d kandidata: %s",
		short(want), len(c.states), describeDiff(c.states, observed))
}

// short abbreviates a digest for messages.
func short(d string) string {
	if len(d) > 16 {
		return d[:16]
	}
	return d
}

// describeDiff names the first few keys where observed differs from the
// first candidate (lengths only: values are never written to reports).
func describeDiff(states []kvState, observed kvState) string {
	if len(states) == 0 {
		return "no candidate"
	}
	var parts []string
	for i, s := range states {
		keys := map[string]bool{}
		for k := range s {
			keys[k] = true
		}
		for k := range observed {
			keys[k] = true
		}
		var diffs []string
		for _, k := range slices.Sorted(maps.Keys(keys)) {
			v, inS := s[k]
			o, inO := observed[k]
			switch {
			case inS && !inO:
				diffs = append(diffs, fmt.Sprintf("%q nedostaje (model %d B)", k, len(v)))
			case !inS && inO:
				diffs = append(diffs, fmt.Sprintf("%q višak (%d B)", k, len(o)))
			case inS && inO && !bytes.Equal(v, o):
				diffs = append(diffs, fmt.Sprintf("%q druga vrednost (model %d B, opaženo %d B)", k, len(v), len(o)))
			}
			if len(diffs) == 3 {
				diffs = append(diffs, "…")
				break
			}
		}
		parts = append(parts, fmt.Sprintf("kandidat %d (%s): %s", i, short(s.digest()), strings.Join(diffs, ", ")))
	}
	return strings.Join(parts, "; ")
}

// modelSummary is the last accepted model in the report (no values).
type modelSummary struct {
	Candidates []candidateSummary `json:"candidates"`
}

type candidateSummary struct {
	Digest string `json:"digest"`
	Keys   int    `json:"keys"`
}

func (c *candidates) summary() modelSummary {
	out := modelSummary{Candidates: []candidateSummary{}}
	for _, s := range c.states {
		out.Candidates = append(out.Candidates, candidateSummary{Digest: s.digest(), Keys: len(s)})
	}
	return out
}
