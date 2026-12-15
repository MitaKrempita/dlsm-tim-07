// Owner: Fića.
//
// wait.go turns "eventually" into bounded polling of a documented
// condition (spec §29, "Zajednička pravila"; spec File 01 §25.5). A ticker
// paces the polls and the context deadline bounds them; time.Sleep is never
// the condition. Every wait also watches the process: if it ends first, the
// wait returns an *ExitedError at once instead of running to its deadline.
// Polls are not traced one by one; the trace gets one "wait" event with the
// result and the number of polls, plus the evidence the wait returns.

package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

const (
	// DefaultPollInterval paces every wait.
	DefaultPollInterval = 20 * time.Millisecond
	// DefaultWaitTimeout bounds a wait whose context has no deadline, or
	// only the scenario budget (WithBudget): the standalone readiness
	// budget of spec File 01 §26.1.
	DefaultWaitTimeout = 20 * time.Second
	// pollCallTimeout bounds one poll request.
	pollCallTimeout = 2 * time.Second
)

// Lifecycle values reported by the storage status (spec §22).
const (
	LifecycleRecovering = "RECOVERING"
	LifecycleReady      = "READY"
	LifecycleFailed     = "FAILED"
)

// budgetKey marks the deadline of a scenario budget (WithBudget).
type budgetKey struct{}

// WithBudget returns the context of one scenario run, ended after d. Its
// deadline bounds the whole scenario, not one wait: a wait under it alone
// still ends after its own default (DefaultWaitTimeout), so a condition
// that never comes fails as a wait timeout with the last state seen, not
// as the scenario budget running out. A deadline the caller sets for one
// wait (context.WithTimeout under this context) is kept as before.
func WithBudget(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, d)
	deadline, _ := ctx.Deadline()
	return context.WithValue(ctx, budgetKey{}, deadline), cancel
}

// withDefaultTimeout bounds ctx by d unless ctx has a deadline of its own.
// The scenario budget's deadline is not its own (WithBudget): a caller
// timeout that reaches past the budget looks the same and gets d too.
func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		if budget, isBudget := ctx.Value(budgetKey{}).(time.Time); !isBudget || !deadline.Equal(budget) {
			return context.WithCancel(ctx)
		}
	}
	return context.WithTimeout(ctx, d)
}

// poll calls check until it reports done, returns an error, ctx ends or
// rt's process ends. rt may be nil when no process is watched.
func poll(ctx context.Context, c *Client, rt Runtime, what, target string, check func(context.Context) (bool, string, error)) error {
	ctx, cancel := withDefaultTimeout(ctx, DefaultWaitTimeout)
	defer cancel()
	var exited <-chan struct{}
	if rt != nil {
		exited = rt.Done()
	}
	ticker := time.NewTicker(DefaultPollInterval)
	defer ticker.Stop()
	began := time.Now()
	polls := 0
	detail := ""
	finish := func(result string, err error) error {
		ev := &WaitEvent{NodeID: c.clusterNodeID(), What: what, Target: target, Result: result, Polls: polls,
			ElapsedMs: time.Since(began).Milliseconds(), Detail: detail}
		if err != nil && detail == "" {
			ev.Detail = err.Error()
		}
		c.trace.add(Event{Kind: EventWait, Subcase: c.subcase, Wait: ev})
		return err
	}
	for {
		polls++
		pollCtx, pollCancel := context.WithTimeout(ctx, pollCallTimeout)
		done, last, err := check(pollCtx)
		pollCancel()
		// A poll cut short by the wait's own deadline says nothing about
		// the server; keep the last state actually observed.
		if last != "" && ctx.Err() == nil {
			detail = last
		}
		if err != nil {
			return finish("error", err)
		}
		if done {
			return finish("ok", nil)
		}
		select {
		case <-ctx.Done():
			return finish("timeout", fmt.Errorf("harness: wait %s %s: %w (last: %s)", what, target, ctx.Err(), detail))
		case <-exited:
			exit, err := rt.WaitExit(context.Background()) // already ended: returns at once
			if errors.Is(err, ErrNotStarted) {
				return finish("exited", err)
			}
			return finish("exited", &ExitedError{Exit: exit})
		case <-ticker.C:
		}
	}
}

// WaitReady polls GET /health/ready until it returns 200.
func WaitReady(ctx context.Context, c *Client, rt Runtime) error {
	return poll(ctx, c, rt, "ready", "", func(ctx context.Context) (bool, string, error) {
		res := c.readyQuiet(ctx)
		if res.Outcome != OutcomeResponse {
			return false, string(res.Outcome), nil
		}
		return res.HTTPStatus == http.StatusOK, fmt.Sprintf("HTTP %d", res.HTTPStatus), nil
	})
}

// WaitFailed polls until the process is alive, /health/ready answers 503
// and the storage status reports lifecycle FAILED. It returns as soon as
// that state appears, with the status (lastFatalError included), and never
// treats a missing READY as FAILED: an empty or recovering database is not
// a failed one (spec §21.4, §22).
func WaitFailed(ctx context.Context, c *Client, rt Runtime) (*StorageStatus, error) {
	var last *StorageStatus
	err := poll(ctx, c, rt, "failed", "", func(ctx context.Context) (bool, string, error) {
		ready := c.readyQuiet(ctx)
		if ready.Outcome != OutcomeResponse {
			return false, string(ready.Outcome), nil
		}
		if ready.HTTPStatus != http.StatusServiceUnavailable {
			return false, fmt.Sprintf("ready HTTP %d", ready.HTTPStatus), nil
		}
		st, res, err := c.storageStatus(ctx, true)
		if err != nil {
			return false, fmt.Sprintf("status: %v", errOutcome(res, err)), nil
		}
		last = st
		return st.Lifecycle == LifecycleFailed, "lifecycle " + st.Lifecycle, nil
	})
	if err != nil {
		return last, err
	}
	if rt != nil && !rt.Running() {
		return last, errors.New("harness: lifecycle FAILED observed, but the process has ended")
	}
	c.trace.Note(c.subcase, fmt.Sprintf("FAILED observed: lastFatalError=%s", fatalSummary(last)))
	return last, nil
}

func fatalSummary(st *StorageStatus) string {
	if st == nil || st.LastFatalError == nil {
		return "null"
	}
	return st.LastFatalError.Code + ": " + st.LastFatalError.Message
}

func errOutcome(res *Result, err error) string {
	if res == nil {
		return err.Error()
	}
	if res.Outcome != OutcomeResponse {
		return string(res.Outcome)
	}
	return fmt.Sprintf("HTTP %d", res.HTTPStatus)
}

// WaitToken polls GET /admin/v1/failpoints/{token} until the state proves
// the hook was reached (TRIGGERED, RELEASED or EXHAUSTED) and records that
// state in the trace as failpoint evidence. UNKNOWN fails at once: the
// token was never armed or was deleted. rt may be nil.
func WaitToken(ctx context.Context, c *Client, rt Runtime, token string) (TokenStatus, error) {
	var last TokenStatus
	err := poll(ctx, c, rt, "failpoint", token, func(ctx context.Context) (bool, string, error) {
		st, res, err := c.failpointStatus(ctx, token, true)
		if err != nil {
			if res == nil {
				return false, "", err // invalid token: no request was made
			}
			return false, errOutcome(res, err), nil
		}
		last = st
		if st.State == TokenUnknown {
			return false, st.State, fmt.Errorf("harness: failpoint token %s is UNKNOWN", token)
		}
		return st.Reached(), st.State, nil
	})
	if err != nil {
		return last, err
	}
	evidence := last
	c.trace.add(Event{Kind: EventFailpointEvident, Subcase: c.subcase,
		Failpoint: &FailpointEvent{NodeID: c.clusterNodeID(), Token: token, State: &evidence, Source: EvidenceStatus}})
	return last, nil
}

// WaitStatus polls the storage status until cond accepts it and returns
// that status. cond also returns a short description of what it saw, kept
// as the wait's last state in the trace. what names the wait in the trace
// (e.g. "maintenance-idle"). A status call that fails does not end the
// wait (the node may be busy); the process ending does.
func WaitStatus(ctx context.Context, c *Client, rt Runtime, what string, cond func(*StorageStatus) (bool, string)) (*StorageStatus, error) {
	var last *StorageStatus
	err := poll(ctx, c, rt, what, "", func(ctx context.Context) (bool, string, error) {
		st, res, err := c.storageStatus(ctx, true)
		if err != nil {
			return false, fmt.Sprintf("status: %v", errOutcome(res, err)), nil
		}
		last = st
		ok, seen := cond(st)
		return ok, seen, nil
	})
	return last, err
}

// WaitExitNeverReady waits for rt's process to end while polling
// /health/ready, and fails at once if it ever answers 200: a start that
// is interrupted during recovery must never report readiness (spec §22;
// §29.6, MDL-002 rows of the recovery.* hooks). It returns the exit; the
// caller checks its kind.
func WaitExitNeverReady(ctx context.Context, c *Client, rt Runtime) (Exit, error) {
	err := poll(ctx, c, rt, "exit-never-ready", "", func(ctx context.Context) (bool, string, error) {
		res := c.readyQuiet(ctx)
		if res.Outcome != OutcomeResponse {
			return false, string(res.Outcome), nil
		}
		if res.HTTPStatus == http.StatusOK {
			return false, "ready HTTP 200", errors.New("harness: /health/ready answered 200 before the interrupted start ended")
		}
		return false, fmt.Sprintf("ready HTTP %d", res.HTTPStatus), nil
	})
	var exited *ExitedError
	if errors.As(err, &exited) {
		return exited.Exit, nil
	}
	if err == nil {
		err = errors.New("harness: wait ended without an exit")
	}
	return Exit{}, err
}

// WaitExit waits for rt's process to end, bounded by ctx or
// DefaultWaitTimeout, and returns its exit status.
func WaitExit(ctx context.Context, rt Runtime) (Exit, error) {
	ctx, cancel := withDefaultTimeout(ctx, DefaultWaitTimeout)
	defer cancel()
	return rt.WaitExit(ctx)
}
