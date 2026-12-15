// Owner: Fića.
//
// registry.go holds the armed rules, counts arrivals and performs the
// actions (File 01 §21.1, spec §26.4).
//
// The registry has its own mutex and never takes engineLock or
// maintenanceLock, so the admin API keeps answering while an operation is
// paused inside a critical section (CLAUDE.md §10-H3). A PAUSE only marks
// the activation and takes its channel under the mutex, then waits with
// the mutex released; otherwise every other hook and release would stop
// behind it (FLS-007). With no rule armed, Hit returns after one atomic
// load and takes no lock.
//
// Token states: ARMED until the first activation; TRIGGERED while a paused
// operation waits, or after a CRASH or IO_ERROR activation; RELEASED once
// every pause of the token was released or timed out; EXHAUSTED when
// maxTriggers is used up and nothing waits (it wins over RELEASED);
// UNKNOWN for a token that was never armed or was deleted.

package failpoint

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dlsm/internal/protocol"
)

// CrashExitCode is the exit status of a CRASH. It is distinct from Go's
// runtime exits (2) and from ordinary failures (1), so a harness can tell
// a failpoint crash apart (DESIGN.md).
const CrashExitCode = 99

// State is the lifecycle of a token as seen by GET on that token.
type State string

// Token states (File 01 §21.1).
const (
	StateArmed     State = "ARMED"
	StateTriggered State = "TRIGGERED"
	StateReleased  State = "RELEASED"
	StateExhausted State = "EXHAUSTED"
	StateUnknown   State = "UNKNOWN"
)

// ErrUnknownToken is returned by Release for a token with no rule.
var ErrUnknownToken = errors.New("failpoint: unknown token")

// ErrTestModeDisabled is returned when rules are armed outside TEST_MODE.
var ErrTestModeDisabled = errors.New("failpoint: TEST_MODE is not enabled")

// errCrashReturned is returned only when an injected exit function
// returns (tests); os.Exit never does.
var errCrashReturned = errors.New("failpoint: crash exit function returned")

// InjectedError is the failure returned by IO_ERROR or RETURN_ERROR.
type InjectedError struct {
	Failpoint string
	Token     string
	ErrorCode string
}

func (e *InjectedError) Error() string {
	return fmt.Sprintf("failpoint %s (token %s): %s", e.Failpoint, e.Token, e.ErrorCode)
}

// PauseTimeoutError is returned when a pause at a hook with an IO_ERROR
// mapping outlives pauseTimeoutMs. At other hooks a timeout returns nil
// and the operation continues as after release (CLAUDE.md §11).
type PauseTimeoutError struct {
	Failpoint string
	Token     string
}

func (e *PauseTimeoutError) Error() string {
	return fmt.Sprintf("failpoint %s (token %s): pause timed out", e.Failpoint, e.Token)
}

// Options configure a Registry.
type Options struct {
	// TestMode enables failpoints (TEST_MODE=true). Without it Hit has no
	// effect and Put is refused.
	TestMode bool
	// NodeID selects the cluster catalog and matches nodeId filters.
	// The standalone profile leaves it empty.
	NodeID string
	// Logger receives one event per activation, release and timeout. The
	// message is the stable event name (e.g. "failpoint.triggered"); no
	// "event" attribute is added, since the cmd/dlsm handler renames the
	// message key to event. Nil discards.
	Logger *slog.Logger
	// Exit ends the process for CRASH. Nil means os.Exit.
	Exit func(code int)
	// DefaultPartitionID is the partition of an arrival whose context
	// carries none. dlsm serve in the standalone profile sets 0, so a
	// partitionId 0 filter also matches flush, compaction, recovery and
	// bootstrap hooks. Nil keeps such arrivals without a partition; CP2
	// attaches the partition per replica with WithPartitionID.
	DefaultPartitionID *int
}

// Registry holds the armed rules of one process.
type Registry struct {
	testMode bool
	nodeID   string
	log      *slog.Logger
	exit     func(int)

	defaultPartition    int
	hasDefaultPartition bool

	// armed is the number of armed rules, read without mu by the fast path.
	armed atomic.Int64

	mu     sync.Mutex
	tokens map[string]*rule
	byName map[string][]*rule // sorted by token
}

// rule is one armed token and its counters. Fields are guarded by
// Registry.mu.
type rule struct {
	token string
	spec  Rule

	hits     int64 // arrivals that passed the filters
	reserved int64 // trigger slots used: activations plus pending prefix decisions
	pending  int64 // prefix decisions not yet activated (prefix.go)
	triggers int64 // activations
	resolved int64 // pauses ended by release, delete or timeout
	timeouts int64 // pauses ended by timeout
	waiting  []*pause

	prefixBytes int // last activation of wal.after-record-prefix; 0 = none
	frameLength int
	skipped     int64 // frames with prefixBytes outside 1..frameLength-1 (prefix.go)

	lastJournalRecord *JournalRecord
	lastRoute         *RouteSnapshot
	deleted           bool
}

// pause is one paused operation. done is closed exactly once, under mu,
// by release or delete; a timeout removes the pause without closing it.
type pause struct {
	done     chan struct{}
	resolved bool
}

// New returns an empty registry.
func New(o Options) *Registry {
	log := o.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	exit := o.Exit
	if exit == nil {
		exit = os.Exit
	}
	r := &Registry{
		testMode: o.TestMode,
		nodeID:   o.NodeID,
		log:      log,
		exit:     exit,
		tokens:   make(map[string]*rule),
		byName:   make(map[string][]*rule),
	}
	if o.DefaultPartitionID != nil {
		r.defaultPartition, r.hasDefaultPartition = *o.DefaultPartitionID, true
	}
	return r
}

// partitionID returns the partition of an arrival: the one attached to
// ctx, else the registry default, if any.
func (r *Registry) partitionID(ctx context.Context) (int, bool) {
	if p, ok := PartitionID(ctx); ok {
		return p, true
	}
	return r.defaultPartition, r.hasDefaultPartition
}

// TestMode reports whether the registry accepts rules.
func (r *Registry) TestMode() bool { return r.testMode }

// Catalog reports the hooks supported by this profile.
func (r *Registry) Catalog() CatalogResponse {
	if r.nodeID != "" {
		return catalogResponse(clusterCatalog)
	}
	return Catalog()
}

// Put arms rule under token and returns its status. An existing rule with
// the same token is deleted first (its pauses are released) and the new
// one starts with zero counters.
func (r *Registry) Put(token string, spec Rule) (TokenStatus, error) {
	if !r.testMode {
		return TokenStatus{}, ErrTestModeDisabled
	}
	if err := ValidateToken(token); err != nil {
		return TokenStatus{}, err
	}
	if err := spec.validate(r.prefixLimit()); err != nil {
		return TokenStatus{}, err
	}
	if r.nodeID == "" {
		if !slices.ContainsFunc(catalog, func(e catalogEntry) bool { return e.name == spec.Name }) {
			return TokenStatus{}, invalid("name", "cluster hook in standalone profile")
		}
		if spec.Filters.NodeID != nil || spec.Filters.RecordType != nil || spec.Filters.OperationID != nil {
			return TokenStatus{}, invalid("filters", "cluster filter in standalone profile")
		}
	} else if p := spec.Filters.PartitionID; p != nil && *p >= protocol.PartitionCount {
		return TokenStatus{}, invalid("filters.partitionId", "out of range 0..15")
	}
	r.mu.Lock()
	r.deleteLocked(token)
	rl := &rule{token: token, spec: spec.clone()}
	r.tokens[token] = rl
	list := append(r.byName[spec.Name], rl)
	slices.SortFunc(list, func(a, b *rule) int { return strings.Compare(a.token, b.token) })
	r.byName[spec.Name] = list
	r.armed.Add(1)
	st := rl.status()
	r.mu.Unlock()
	r.log.Info("failpoint.armed", "failpoint", spec.Name,
		"action", string(spec.Action), "token", token)
	return st, nil
}

// Get returns the status of token; UNKNOWN when it has no rule.
func (r *Registry) Get(token string) TokenStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	rl, ok := r.tokens[token]
	if !ok {
		return unknownStatus(token)
	}
	return rl.status()
}

// Release resumes the oldest operation paused by token, if any, and
// returns the status after it. With nothing paused it changes nothing; a
// release is never banked for a later pause.
func (r *Registry) Release(token string) (TokenStatus, error) {
	r.mu.Lock()
	rl, ok := r.tokens[token]
	if !ok {
		r.mu.Unlock()
		return unknownStatus(token), ErrUnknownToken
	}
	released := false
	if len(rl.waiting) > 0 {
		p := rl.waiting[0]
		rl.waiting = rl.waiting[1:]
		rl.resolvePauseLocked(p)
		released = true
	}
	st := rl.status()
	r.mu.Unlock()
	if released {
		r.log.Info("failpoint.released", "failpoint", rl.spec.Name,
			"action", string(rl.spec.Action), "token", token)
	}
	return st, nil
}

// Delete disarms token and resumes all of its paused operations. It
// reports whether the token had a rule.
func (r *Registry) Delete(token string) bool {
	r.mu.Lock()
	rl := r.deleteLocked(token)
	r.mu.Unlock()
	if rl != nil {
		r.log.Info("failpoint.deleted", "failpoint", rl.spec.Name,
			"action", string(rl.spec.Action), "token", token)
	}
	return rl != nil
}

// DeleteAll disarms every rule and resumes every paused operation
// (DELETE /admin/v1/failpoints; also the first step of shutdown).
func (r *Registry) DeleteAll() {
	r.mu.Lock()
	n := len(r.tokens)
	for token := range r.tokens {
		r.deleteLocked(token)
	}
	r.mu.Unlock()
	if n > 0 {
		r.log.Info("failpoint.deleted-all", "count", n)
	}
}

// deleteLocked removes token's rule, if any, and resumes its pauses.
func (r *Registry) deleteLocked(token string) *rule {
	rl, ok := r.tokens[token]
	if !ok {
		return nil
	}
	delete(r.tokens, token)
	list := slices.DeleteFunc(r.byName[rl.spec.Name], func(x *rule) bool { return x == rl })
	if len(list) == 0 {
		delete(r.byName, rl.spec.Name)
	} else {
		r.byName[rl.spec.Name] = list
	}
	for _, p := range rl.waiting {
		rl.resolvePauseLocked(p)
	}
	rl.waiting = nil
	rl.deleted = true
	r.armed.Add(-1)
	return rl
}

// resolvePauseLocked ends p by release or delete.
func (rl *rule) resolvePauseLocked(p *pause) {
	if p.resolved {
		return
	}
	p.resolved = true
	rl.resolved++
	close(p.done)
}

// Hit is called by the hook at failpoint name. It counts the arrival for
// every armed rule of name whose filters match ctx and performs the
// action of at most one of them: the first in token order whose afterHits
// are passed and whose maxTriggers are not used up. It returns nil unless
// the action is IO_ERROR or RETURN_ERROR, or a pause timed out at a hook with an IO_ERROR
// mapping. CRASH does not return.
//
// For wal.after-record-prefix the arrival was already counted by
// RecordPrefix; Hit only performs the decision carried in ctx.
func (r *Registry) Hit(ctx context.Context, name string) error {
	if r == nil || !r.testMode || r.armed.Load() == 0 {
		return nil
	}
	if name == PrefixFailpoint {
		return r.hitPrefix(ctx)
	}
	r.mu.Lock()
	rl, hit := r.matchLocked(ctx, name, nil)
	if rl == nil {
		r.mu.Unlock()
		return nil
	}
	rl.reserved++
	rl.lastRoute = nil
	if route, ok := ctx.Value(routeKey{}).(RouteSnapshot); ok && name == RoutingBeforeForward {
		rl.lastRoute = &route
	}
	rl.lastJournalRecord = nil
	if record, ok := ctx.Value(journalKey{}).(JournalRecord); ok {
		rl.lastJournalRecord = &record
	}
	a := rl.activateLocked(hit)
	r.mu.Unlock()
	return r.perform(ctx, a)
}

// matchLocked counts the arrival at name and returns the rule it
// triggers, if any, with that rule's arrival number. A rule for which
// skip (when not nil) reports true is treated like one whose filters do
// not match: the arrival is neither counted nor able to trigger it.
func (r *Registry) matchLocked(ctx context.Context, name string, skip func(*rule) bool) (*rule, int64) {
	var chosen *rule
	var hit int64
	for _, rl := range r.byName[name] {
		if !rl.spec.Filters.match(ctx, r) || (skip != nil && skip(rl)) {
			continue
		}
		rl.hits++
		if chosen == nil && rl.hits > rl.spec.AfterHits && rl.reserved < rl.spec.MaxTriggers {
			chosen, hit = rl, rl.hits
		}
	}
	return chosen, hit
}

// activation is what perform needs once mu is released.
type activation struct {
	rl          *rule
	hit         int64
	trigger     int64
	pause       *pause
	prefixBytes int
	frameLength int
}

// activateLocked records one activation of rl; the trigger slot is
// already reserved.
func (rl *rule) activateLocked(hit int64) activation {
	rl.triggers++
	a := activation{rl: rl, hit: hit, trigger: rl.triggers,
		prefixBytes: rl.prefixBytes, frameLength: rl.frameLength}
	if rl.spec.Action == ActionPause {
		a.pause = &pause{done: make(chan struct{})}
		rl.waiting = append(rl.waiting, a.pause)
	}
	return a
}

// perform logs the activation and carries out its action without mu.
func (r *Registry) perform(ctx context.Context, a activation) error {
	spec, token := a.rl.spec, a.rl.token
	attrs := []any{"failpoint", spec.Name,
		"action", string(spec.Action), "token", token, "hit", a.hit, "trigger", a.trigger}
	if spec.Name == PrefixFailpoint {
		attrs = append(attrs, "prefixBytes", a.prefixBytes, "frameLength", a.frameLength)
	}
	if spec.Action == ActionIOError || spec.Action == ActionReturnError {
		attrs = append(attrs, "errorCode", spec.ErrorCode)
	}
	if id, ok := ctx.Value(operationIDKey{}).(protocol.OperationID); ok {
		attrs = append(attrs, "operationId", id.String())
	}
	if kind, ok := ctx.Value(recordTypeKey{}).(string); ok {
		attrs = append(attrs, "recordType", kind)
	}
	if id, ok := RequestID(ctx); ok {
		attrs = append(attrs, "requestId", id)
	}
	if p, ok := r.partitionID(ctx); ok {
		attrs = append(attrs, "partitionId", p)
	}

	switch spec.Action {
	case ActionCrash:
		r.log.Warn("failpoint.triggered", attrs...)
		r.exit(CrashExitCode)
		return errCrashReturned
	case ActionIOError, ActionReturnError:
		r.log.Warn("failpoint.triggered", attrs...)
		return &InjectedError{Failpoint: spec.Name, Token: token, ErrorCode: spec.ErrorCode}
	case ActionPause:
		r.log.Info("failpoint.triggered", attrs...)
		return r.wait(a)
	}
	return nil
}

// wait blocks until a.pause is released, deleted or times out.
func (r *Registry) wait(a activation) error {
	t := time.NewTimer(time.Duration(a.rl.spec.PauseTimeoutMs) * time.Millisecond)
	defer t.Stop()
	select {
	case <-a.pause.done:
		return nil
	case <-t.C:
	}
	r.mu.Lock()
	timedOut := !a.pause.resolved
	if timedOut {
		rl := a.rl
		rl.waiting = slices.DeleteFunc(rl.waiting, func(p *pause) bool { return p == a.pause })
		a.pause.resolved = true
		rl.resolved++
		rl.timeouts++
	}
	r.mu.Unlock()
	if !timedOut {
		return nil // released concurrently with the timer
	}
	spec := a.rl.spec
	r.log.Warn("failpoint.pause-timeout", "failpoint", spec.Name,
		"action", string(spec.Action), "token", a.rl.token, "pauseTimeoutMs", spec.PauseTimeoutMs)
	if e, _ := lookup(spec.Name); e.extra == ActionIOError {
		return &PauseTimeoutError{Failpoint: spec.Name, Token: a.rl.token}
	}
	return nil
}

// TokenStatus is the body of GET /admin/v1/failpoints/{token} (and of PUT,
// release and DELETE answers). For UNKNOWN only protocolVersion, token and
// state are present. The shape is a team choice (DESIGN.md); spec §26.4
// requires the trigger count and the chosen action, §26.1 the chosen
// prefixBytes and actual frameLength.
type TokenStatus struct {
	ProtocolVersion int    `json:"protocolVersion"`
	Token           string `json:"token"`
	State           State  `json:"state"`
	*Rule
	*Counters
}

// Counters are the observable counters of an armed token.
type Counters struct {
	LastRoute         *RouteSnapshot `json:"lastRoute,omitempty"`
	LastJournalRecord *JournalRecord `json:"lastJournalRecord,omitempty"`
	// Hits counts arrivals that passed the filters, before and after
	// afterHits.
	Hits int64 `json:"hits"`
	// TriggerCount counts activations.
	TriggerCount int64 `json:"triggerCount"`
	// PausedOperations is the number of operations waiting for release.
	PausedOperations int `json:"pausedOperations"`
	// PauseTimeouts counts pauses that ended by pauseTimeoutMs.
	PauseTimeouts int64 `json:"pauseTimeouts"`
	// PrefixBytes and FrameLength describe the last activation of
	// wal.after-record-prefix: the prefix written (always exactly
	// parameters.prefixBytes) and the frame length. Absent before the
	// first activation and for other names.
	PrefixBytes *int `json:"prefixBytes,omitempty"`
	FrameLength *int `json:"frameLength,omitempty"`
	// SkippedFrames counts frames at wal.after-record-prefix that passed
	// the filters but were too short for parameters.prefixBytes
	// (frameLength <= prefixBytes); they are not counted in Hits and do
	// not trigger. Present only for wal.after-record-prefix.
	SkippedFrames *int64 `json:"skippedFrames,omitempty"`
}

func unknownStatus(token string) TokenStatus {
	return TokenStatus{ProtocolVersion: 1, Token: token, State: StateUnknown}
}

// status builds the token status under mu.
func (rl *rule) status() TokenStatus {
	spec := rl.spec.clone()
	c := &Counters{
		LastRoute:         cloneOptional(rl.lastRoute),
		LastJournalRecord: cloneOptional(rl.lastJournalRecord),
		Hits:              rl.hits,
		TriggerCount:      rl.triggers,
		PausedOperations:  len(rl.waiting),
		PauseTimeouts:     rl.timeouts,
	}
	if rl.prefixBytes > 0 {
		pb, fl := rl.prefixBytes, rl.frameLength
		c.PrefixBytes, c.FrameLength = &pb, &fl
	}
	if spec.Name == PrefixFailpoint {
		sk := rl.skipped
		c.SkippedFrames = &sk
	}
	return TokenStatus{ProtocolVersion: 1, Token: rl.token, State: rl.state(), Rule: &spec, Counters: c}
}

// state derives the token state from the counters.
func (rl *rule) state() State {
	switch {
	case len(rl.waiting) > 0:
		return StateTriggered
	case rl.reserved >= rl.spec.MaxTriggers && rl.pending == 0:
		return StateExhausted
	case rl.triggers == 0:
		return StateArmed
	case rl.spec.Action == ActionPause && rl.resolved == rl.triggers:
		return StateReleased
	default:
		return StateTriggered
	}
}
