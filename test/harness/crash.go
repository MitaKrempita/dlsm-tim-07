// Owner: Fića.
//
// crash.go proves that a process stopped on a CRASH failpoint (spec §26.4:
// wait for evidence that the failpoint was reached, never for a guessed
// moment). After a CRASH the admin API is gone with the process, so the
// token status cannot be read. The evidence is then two facts the harness
// observes itself:
//
//   - the exit: status failpoint.CrashExitCode (99) and no signal, which
//     only the registry's CRASH produces (Exit.Crashed);
//   - the registry's "failpoint.triggered" line for that token in the
//     stdout log of that start, written before os.Exit (DESIGN.md,
//     "internal/failpoint", "Logovi registra").
//
// The log line carries the hook, the action, the hit and trigger numbers
// and, for wal.after-record-prefix, prefixBytes and frameLength (spec
// §26.1), so a CRASH cycle records the same evidence a token status gives.

package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

// TriggerEvent is the stable event name of a failpoint activation in the
// dlsm log (internal/failpoint, Registry.perform).
const TriggerEvent = "failpoint.triggered"

// maxLogLine bounds one JSON log line the harness reads.
const maxLogLine = 1 << 20

// TriggerLog is one "failpoint.triggered" line of a dlsm stdout log.
type TriggerLog struct {
	Event       string  `json:"event"`
	Failpoint   string  `json:"failpoint"`
	Action      string  `json:"action"`
	Token       string  `json:"token"`
	Hit         int64   `json:"hit"`
	Trigger     int64   `json:"trigger"`
	PrefixBytes *int64  `json:"prefixBytes,omitempty"`
	FrameLength *int64  `json:"frameLength,omitempty"`
	RequestID   *string `json:"requestId,omitempty"`
	PartitionID *int64  `json:"partitionId,omitempty"`
}

// ErrNoTrigger is returned when a log has no activation of the token.
var ErrNoTrigger = errors.New("harness: no failpoint.triggered line for the token")

// FindTrigger returns the last "failpoint.triggered" line of token in the
// JSON Lines log at path. Lines that are not JSON objects are skipped: the
// log is diagnostic and may hold other output.
func FindTrigger(path, token string) (TriggerLog, error) {
	f, err := os.Open(path)
	if err != nil {
		return TriggerLog{}, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), maxLogLine)
	var found *TriggerLog
	for sc.Scan() {
		var t TriggerLog
		if json.Unmarshal(sc.Bytes(), &t) != nil {
			continue
		}
		if t.Event == TriggerEvent && t.Token == token {
			found = &t
		}
	}
	if err := sc.Err(); err != nil {
		return TriggerLog{}, fmt.Errorf("harness: read %s: %w", filepath.Base(path), err)
	}
	if found == nil {
		return TriggerLog{}, fmt.Errorf("%w %s in %s", ErrNoTrigger, token, filepath.Base(path))
	}
	return *found, nil
}

// LogEvents returns the "event" field of every JSON object line of the
// log at path, in order; other lines are skipped.
func LogEvents(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), maxLogLine)
	var events []string
	for sc.Scan() {
		var line struct {
			Event *string `json:"event"`
		}
		if json.Unmarshal(sc.Bytes(), &line) == nil && line.Event != nil {
			events = append(events, *line.Event)
		}
	}
	return events, sc.Err()
}

// StdoutPath returns the stdout log of start number start (from 1).
func (p *ChildProcess) StdoutPath(start int) string {
	return filepath.Join(p.cfg.LogDir, p.cfg.Name+"-"+strconv.Itoa(start)+".stdout.log")
}

// StderrPath returns the stderr log of start number start (from 1).
func (p *ChildProcess) StderrPath(start int) string {
	return filepath.Join(p.cfg.LogDir, p.cfg.Name+"-"+strconv.Itoa(start)+".stderr.log")
}

// WaitCrash waits (bounded by ctx or DefaultWaitTimeout) for p's current
// process to end and requires a CRASH failpoint exit whose stdout log has
// the activation of token with action CRASH. It records the evidence in
// the trace as failpoint.evidence with source "log". Any other exit is an
// *UnexpectedExitError; a crash without the token's line is an error too,
// because only that line ties the exit to this hook and this token.
func WaitCrash(ctx context.Context, c *Client, p *ChildProcess, token string) (Exit, TriggerLog, error) {
	exit, err := WaitExit(ctx, p)
	if err != nil {
		return exit, TriggerLog{}, err
	}
	t, err := CrashEvidence(c, p, exit, token)
	return exit, t, err
}

// CrashEvidence checks that exit (of p) is a CRASH failpoint exit and that
// the stdout log of that start has the CRASH activation of token, and
// records the evidence in the trace. It serves a wait that already has the
// exit, e.g. WaitExitNeverReady for a bootstrap rule on a recovery hook.
func CrashEvidence(c *Client, p *ChildProcess, exit Exit, token string) (TriggerLog, error) {
	if !exit.Crashed() {
		return TriggerLog{}, &UnexpectedExitError{Exit: exit, Want: ExitKindCrash}
	}
	t, err := FindTrigger(p.StdoutPath(exit.Start), token)
	if err != nil {
		return TriggerLog{}, err
	}
	if t.Action != ActionCrash {
		return t, fmt.Errorf("harness: token %s triggered %s, not %s", token, t.Action, ActionCrash)
	}
	st := TokenStatus{Token: token, State: TokenTriggered, Name: t.Failpoint, Action: t.Action,
		Hits: t.Hit, TriggerCount: t.Trigger, PrefixBytes: t.PrefixBytes, FrameLength: t.FrameLength}
	c.trace.add(Event{Kind: EventFailpointEvident, Subcase: c.subcase,
		Failpoint: &FailpointEvent{Token: token, State: &st, Source: EvidenceLog, Exit: &exit}})
	return t, nil
}
