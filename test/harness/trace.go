// Owner: Fića.
//
// trace.go keeps the operation trace of one scenario: every HTTP call
// (invoked, written to the socket, completed or lost), failpoint evidence,
// process starts, kills and exits, waits and offline file edits, in the
// order the harness observed them (spec §29, "Zajednička pravila"; spec
// File 01 §25.3). The trace is written to <artifacts>/<case id>/trace.json
// for passed and failed cases alike.
//
// Events carry a wall-clock "at" for diagnostics only; ordering is the
// event number "n" (CLAUDE.md §10-A16).

package harness

import (
	"fmt"
	"strconv"
	"sync"
	"time"
)

// TraceSchemaVersion is the version of the trace.json layout.
const TraceSchemaVersion = 1

// Event kinds.
const (
	EventHTTPInvoke       = "http.invoke"
	EventHTTPSent         = "http.sent"
	EventHTTPComplete     = "http.complete"
	EventFailpointArm     = "failpoint.arm"
	EventFailpointEvident = "failpoint.evidence"
	EventNetworkArm       = "network.arm"
	EventNetworkEvident   = "network.evidence"
	EventProcessStart     = "process.start"
	EventProcessKill      = "process.kill"
	EventProcessExit      = "process.exit"
	EventWait             = "wait"
	EventFileEdit         = "file.edit"
	EventDirClone         = "dir.clone"
	EventNote             = "note"
)

// Trace is the ordered operation log of one scenario. It is safe for use
// by several goroutines (asynchronous calls complete on their own).
type Trace struct {
	// writeMu serializes WriteFile; it is taken before mu, never after.
	writeMu sync.Mutex
	mu      sync.Mutex
	caseID  string
	seed    uint64
	runID   string
	events  []Event
	calls   int
}

// TraceFile is the JSON document written to trace.json.
type TraceFile struct {
	SchemaVersion int     `json:"schemaVersion"`
	CaseID        string  `json:"caseId"`
	Seed          string  `json:"seed"`
	RunID         string  `json:"runId"`
	Events        []Event `json:"events"`
}

// Event is one trace entry. Exactly one of the detail pointers is set,
// according to Kind (none for a note).
type Event struct {
	N         int             `json:"n"`
	At        string          `json:"at"`
	Kind      string          `json:"kind"`
	Subcase   string          `json:"subcase,omitempty"`
	Note      string          `json:"note,omitempty"`
	HTTP      *HTTPEvent      `json:"http,omitempty"`
	Failpoint *FailpointEvent `json:"failpoint,omitempty"`
	Network   *NetworkEvent   `json:"network,omitempty"`
	Process   *ProcessEvent   `json:"process,omitempty"`
	Wait      *WaitEvent      `json:"wait,omitempty"`
	File      *FileEdit       `json:"file,omitempty"`
	Clone     *CloneEvent     `json:"clone,omitempty"`
}

// HTTPEvent describes one phase of one call. Call links the invoke, sent
// and complete events of the same request. Values are never written, only
// their length and SHA-256 (spec §28.1, part 2).
type HTTPEvent struct {
	NodeID          string        `json:"nodeId,omitempty"`
	Peer            *PeerEvidence `json:"peer,omitempty"`
	PartitionID     *int64        `json:"partitionId,omitempty"`
	Epoch           *int64        `json:"epoch,omitempty"`
	Call            int           `json:"call"`
	Index           *int          `json:"index,omitempty"`
	RequestID       string        `json:"requestId,omitempty"`
	Port            string        `json:"port"`
	Op              string        `json:"op"`
	Method          string        `json:"method"`
	Path            string        `json:"path"`
	Key             string        `json:"key,omitempty"`
	ValueLen        *int          `json:"valueLen,omitempty"`
	ValueSHA256     string        `json:"valueSha256,omitempty"`
	TimeoutMs       int           `json:"timeoutMs,omitempty"`
	Outcome         string        `json:"outcome,omitempty"`
	HTTPStatus      int           `json:"httpStatus,omitempty"`
	Code            string        `json:"code,omitempty"`
	ResponseID      string        `json:"responseRequestId,omitempty"`
	RespValueLen    *int          `json:"responseValueLen,omitempty"`
	RespValueSHA256 string        `json:"responseValueSha256,omitempty"`
	ItemCount       *int          `json:"itemCount,omitempty"`
	Error           string        `json:"error,omitempty"`
	CheckError      string        `json:"checkError,omitempty"`
	DurationMs      int64         `json:"durationMs,omitempty"`
}

// FailpointEvent records an armed rule or the observed token state that
// proves a hook was reached.
type FailpointEvent struct {
	NodeID string         `json:"nodeId,omitempty"`
	Token  string         `json:"token"`
	Rule   *FailpointRule `json:"rule,omitempty"`
	State  *TokenStatus   `json:"state,omitempty"`
	// Source says where State came from: EvidenceStatus (the token API)
	// or EvidenceLog (the activation line of a crashed process, crash.go).
	Source string `json:"source,omitempty"`
	// Exit is the CRASH exit that, with the log line, proves the hook.
	Exit *Exit `json:"exit,omitempty"`
}

// Evidence sources.
const (
	EvidenceStatus = "status"
	EvidenceLog    = "log"
)

// WaitEvent records the end of one bounded wait.
type WaitEvent struct {
	NodeID    string `json:"nodeId,omitempty"`
	What      string `json:"what"`
	Target    string `json:"target,omitempty"`
	Result    string `json:"result"`
	Polls     int    `json:"polls"`
	ElapsedMs int64  `json:"elapsedMs"`
	Detail    string `json:"detail,omitempty"`
}

// CloneEvent records a copy of a stopped data directory.
type CloneEvent struct {
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Files       int    `json:"files"`
	Bytes       int64  `json:"bytes"`
}

// NewTrace returns an empty trace for one scenario run.
func NewTrace(caseID string, seed uint64, runID string) *Trace {
	return &Trace{caseID: caseID, seed: seed, runID: runID}
}

// Note appends a free-form marker, e.g. a phase boundary or the last
// oracle that passed, so a failure report can point into the trace.
func (t *Trace) Note(subcase, text string) {
	t.add(Event{Kind: EventNote, Subcase: subcase, Note: text})
}

func (t *Trace) add(e Event) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e.N = len(t.events)
	e.At = time.Now().UTC().Format(time.RFC3339Nano)
	t.events = append(t.events, e)
}

func (t *Trace) nextCall() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := t.calls
	t.calls++
	return n
}

// Events returns a copy of the events recorded so far.
func (t *Trace) Events() []Event {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]Event(nil), t.events...)
}

// WriteFile writes the trace as JSON to path through WriteJSONFile, so a
// reader never sees half a trace. Writes of one trace are serialized from
// the snapshot to the rename: two cleanups of the same case (the scenario's
// and the runner's after the budget) never collide, and the file ends with
// the snapshot of the write that ran last, never an older one.
func (t *Trace) WriteFile(path string) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()

	t.mu.Lock()
	doc := TraceFile{
		SchemaVersion: TraceSchemaVersion,
		CaseID:        t.caseID,
		Seed:          strconv.FormatUint(t.seed, 10),
		RunID:         t.runID,
		Events:        append(make([]Event, 0, len(t.events)), t.events...),
	}
	t.mu.Unlock()

	if err := WriteJSONFile(path, doc); err != nil {
		return fmt.Errorf("harness: trace: %w", err)
	}
	return nil
}
