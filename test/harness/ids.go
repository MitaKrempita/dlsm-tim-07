// Owner: Fića.
//
// ids.go derives X-Request-Id values from the scenario ID, the seed and an
// operation index that starts at 0 and runs through the whole scenario,
// across subcases and restarts: "<case id>.<seed>.<index>", e.g.
// "CP1-WAL-005.12345.0" (CLAUDE.md §10-K7). The same seed gives the same
// IDs, so the trace, a failpoint requestId filter and the report line up
// when a run is repeated (spec §29).
//
// Only public-port calls consume an index. Admin calls and polling do not,
// because the number of polls depends on timing and would shift every later
// ID. Every ID is used at most once per run; a fixed ID chosen by a scenario
// (e.g. "CP1-API-005-scan") is accepted only while it is unused.

package harness

import (
	"fmt"
	"strconv"
	"sync"
)

// MaxRequestIDLength is the X-Request-Id limit from spec File 01 §17.2.
const MaxRequestIDLength = 64

// maxIndexDigits bounds the index part so every generated ID fits.
const maxIndexDigits = 10

// ValidRequestID reports whether s is a valid X-Request-Id: 1–64
// characters from [A-Za-z0-9._:-] (spec File 01 §17.2).
func ValidRequestID(s string) bool {
	if len(s) == 0 || len(s) > MaxRequestIDLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// RequestIDs hands out the deterministic request IDs of one scenario run.
type RequestIDs struct {
	mu       sync.Mutex
	prefix   string
	next     int
	reserved map[string]int
	used     map[string]bool
}

// NewRequestIDs returns the generator for caseID and seed. It fails if the
// prefix cannot produce valid IDs for every index the harness may use.
func NewRequestIDs(caseID string, seed uint64) (*RequestIDs, error) {
	prefix := caseID + "." + strconv.FormatUint(seed, 10) + "."
	if caseID == "" || !ValidRequestID(prefix+"0") || len(prefix)+maxIndexDigits > MaxRequestIDLength {
		return nil, fmt.Errorf("harness: case id %q with seed %d cannot form request ids", caseID, seed)
	}
	return &RequestIDs{prefix: prefix, reserved: map[string]int{}, used: map[string]bool{}}, nil
}

// Reserve takes the next index and returns its ID without marking it used.
// A scenario reserves an ID to put it into a failpoint filter before the
// request is sent, then sends the request with that ID.
func (g *RequestIDs) Reserve() (string, int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reserveLocked()
}

func (g *RequestIDs) reserveLocked() (string, int) {
	index := g.next
	g.next++
	id := g.prefix + strconv.Itoa(index)
	g.reserved[id] = index
	return id, index
}

// next reserves and claims the next ID.
func (g *RequestIDs) nextID() (string, int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	id, index := g.reserveLocked()
	if g.used[id] {
		return id, index, fmt.Errorf("harness: request id %q was already used", id)
	}
	g.used[id] = true
	return id, index, nil
}

// claim marks a scenario-chosen or reserved ID as used. It returns the
// operation index for a reserved ID and -1 for a fixed one.
func (g *RequestIDs) claim(id string) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.used[id] {
		return -1, fmt.Errorf("harness: request id %q was already used", id)
	}
	g.used[id] = true
	if index, ok := g.reserved[id]; ok {
		return index, nil
	}
	return -1, nil
}
