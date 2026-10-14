// Owner: Fića.
//
// runtime.go is the single interface behind which an instance is started,
// crashed and restarted (docs/tim/fica.md, item 6). Scenarios, waits and
// the client depend only on it, so the child-process runtime used in
// student-tests can later be joined by one that dbctl drives through a
// fresh Compose project per scenario (draft CP2 §31.2), without changing
// scenario code.
//
// A crash is always SIGKILL or a CRASH failpoint, never an orderly stop
// (CLAUDE.md §10-K2). A restart is a new process over the same data
// directory.

package harness

import (
	"context"
	"errors"
	"fmt"

	"dlsm/internal/failpoint"
)

// StartOptions is the full environment of one start. Every controlled
// variable is set or removed explicitly at every start and never inherited
// from the runner (CLAUDE.md §10-G10).
type StartOptions struct {
	// NodeID is --node-id; empty means "standalone".
	NodeID string
	// TestMode sets TEST_MODE=true; false removes the variable.
	TestMode bool
	// MemtableMaxBytes > 0 sets MEMTABLE_MAX_BYTES; 0 removes it.
	MemtableMaxBytes int64
	// BootstrapRules, when not empty, are encoded into
	// DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64; otherwise the variable is removed.
	BootstrapRules []FailpointRule
	// BootstrapRaw, when set, is the variable's exact value (also "" or an
	// invalid value) and overrides BootstrapRules; for startup-guard tests.
	BootstrapRaw *string
}

// Exit describes how one started process ended.
type Exit struct {
	Start  int    `json:"start"`
	PID    int    `json:"pid"`
	Code   int    `json:"code"` // -1 when ended by a signal
	Signal string `json:"signal,omitempty"`
	// Killed is true when the harness sent SIGKILL and the process ended
	// by that signal. A process that exited on its own (e.g. a CRASH
	// failpoint) is never Killed, even if Kill ran before it was reaped.
	Killed bool `json:"killedByHarness"`
	// KillAfterExit is true when the harness sent SIGKILL, but the process
	// had already exited on its own: the process.kill event in the trace
	// then did not end it.
	KillAfterExit bool `json:"killSentAfterExit,omitempty"`
	// Kind classifies the end (ExitKind*); reap sets it, ExitKindOf
	// computes it for any Exit.
	Kind string `json:"kind"`
}

// Exit kinds. A CRASH failpoint is the only way a dlsm process exits with
// failpoint.CrashExitCode (99, DESIGN.md "internal/failpoint"), so that
// status, not a signal and not the harness's SIGKILL, is the crash
// evidence a scenario needs before it may treat a hook as reached
// (CLAUDE.md §10-J2, K3).
const (
	// ExitKindCrash: exit status failpoint.CrashExitCode, not by a signal.
	ExitKindCrash = "CRASH_FAILPOINT"
	// ExitKindKilled: the SIGKILL the harness sent ended the process.
	ExitKindKilled = "KILLED_BY_HARNESS"
	// ExitKindSignal: another signal, or a SIGKILL the harness did not send.
	ExitKindSignal = "SIGNAL"
	// ExitKindStatus: any other exit status, 0 included (e.g. a second
	// process that failed on LOCK, a test-configuration error).
	ExitKindStatus = "EXIT_STATUS"
)

// Crashed reports whether the process ended through a CRASH failpoint:
// exit status failpoint.CrashExitCode and no signal. A process that
// crashed and then received the harness's SIGKILL before it was reaped
// (KillAfterExit) still crashed.
func (e Exit) Crashed() bool {
	return e.Signal == "" && e.Code == failpoint.CrashExitCode
}

// ExitKindOf classifies e from its fields.
func ExitKindOf(e Exit) string {
	switch {
	case e.Crashed():
		return ExitKindCrash
	case e.Signal != "" && e.Killed:
		return ExitKindKilled
	case e.Signal != "":
		return ExitKindSignal
	default:
		return ExitKindStatus
	}
}

func (e Exit) String() string {
	if e.Signal != "" {
		return fmt.Sprintf("start %d pid %d ended by signal %s (%s)", e.Start, e.PID, e.Signal, ExitKindOf(e))
	}
	return fmt.Sprintf("start %d pid %d exited with code %d (%s)", e.Start, e.PID, e.Code, ExitKindOf(e))
}

// UnexpectedExitError is returned by a wait that needed one kind of exit
// (e.g. a CRASH failpoint) and saw another.
type UnexpectedExitError struct {
	Exit Exit
	Want string
}

func (e *UnexpectedExitError) Error() string {
	return fmt.Sprintf("harness: want an exit of kind %s, got %s", e.Want, e.Exit)
}

// Runtime starts, crashes and restarts one dlsm instance.
type Runtime interface {
	Endpoints
	// Start launches a new process; it fails if one is running, if ctx
	// has ended or if the owning case was cleaned up.
	Start(ctx context.Context, opts StartOptions) error
	// Kill sends SIGKILL to the running process; no-op if none runs.
	Kill() error
	// WaitExit blocks until the current process has ended or ctx ends.
	WaitExit(ctx context.Context) (Exit, error)
	// Done is closed when the current process has ended (already closed
	// if none was started).
	Done() <-chan struct{}
	// Running reports whether the current process is alive.
	Running() bool
	// DataDir is the instance's data directory.
	DataDir() string
}

// ExitedError is returned by a wait whose process ended first.
type ExitedError struct {
	Exit Exit
}

func (e *ExitedError) Error() string {
	return "harness: process ended before the condition: " + e.Exit.String()
}

// ErrNotStarted is returned when a process was never started.
var ErrNotStarted = errors.New("harness: process was not started")

// Restart kills the running process (if any), waits for it to end and
// starts a new one over the same data directory. An ended ctx starts
// nothing: a scenario woken by the runner's cleanup must not leave a new
// process behind (CLAUDE.md §10-K9).
func Restart(ctx context.Context, rt Runtime, opts StartOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if rt.Running() {
		if err := rt.Kill(); err != nil {
			return err
		}
		if _, err := WaitExit(ctx, rt); err != nil {
			return err
		}
	}
	return rt.Start(ctx, opts)
}
