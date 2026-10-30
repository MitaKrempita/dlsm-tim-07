package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// stubRuntime is a Runtime whose process "ends" when exit is closed.
type stubRuntime struct {
	endpoints
	exit chan struct{}
}

func (s *stubRuntime) Start(context.Context, StartOptions) error { return nil }
func (s *stubRuntime) Kill() error                               { return nil }
func (s *stubRuntime) WaitExit(ctx context.Context) (Exit, error) {
	select {
	case <-s.exit:
		return Exit{Start: 1, PID: 42, Code: 9}, nil
	case <-ctx.Done():
		return Exit{}, ctx.Err()
	}
}
func (s *stubRuntime) Done() <-chan struct{} { return s.exit }
func (s *stubRuntime) Running() bool {
	select {
	case <-s.exit:
		return false
	default:
		return true
	}
}
func (s *stubRuntime) DataDir() string { return "" }

func newAdmin(t *testing.T, h http.HandlerFunc) (*Client, *stubRuntime, *Trace) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	tr := NewTrace("CP1-WAL-005", 1, "r")
	ids, _ := NewRequestIDs("CP1-WAL-005", 1)
	rt := &stubRuntime{endpoints: endpoints{srv.URL}, exit: make(chan struct{})}
	return NewClient(rt, tr, ids, "main"), rt, tr
}

func jsonReply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	fmt.Fprint(w, body)
}

func TestWaitTokenReturnsEvidence(t *testing.T) {
	var polls atomic.Int32
	cl, rt, tr := newAdmin(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/v1/failpoints/put-42" {
			jsonReply(w, 400, `{"status":"ERROR","code":"INVALID_REQUEST"}`)
			return
		}
		state := TokenArmed
		if polls.Add(1) >= 3 {
			state = TokenTriggered
		}
		jsonReply(w, 200, fmt.Sprintf(`{"token":"put-42","state":%q,"name":"wal.after-sync.before-memtable","action":"PAUSE","hits":1,"triggerCount":1}`, state))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := WaitToken(ctx, cl, rt, "put-42")
	if err != nil {
		t.Fatal(err)
	}
	if st.State != TokenTriggered || st.Name != "wal.after-sync.before-memtable" || polls.Load() != 3 {
		t.Fatalf("status %+v after %d polls", st, polls.Load())
	}
	var evidence, waits int
	for _, e := range tr.Events() {
		switch e.Kind {
		case EventFailpointEvident:
			evidence++
			if e.Failpoint.State.State != TokenTriggered {
				t.Fatalf("evidence %+v", e.Failpoint.State)
			}
		case EventWait:
			waits++
			if e.Wait.Polls != 3 || e.Wait.Result != "ok" {
				t.Fatalf("wait event %+v", e.Wait)
			}
		case EventHTTPInvoke:
			t.Fatalf("polls must not be traced one by one: %+v", e.HTTP)
		}
	}
	if evidence != 1 || waits != 1 {
		t.Fatalf("evidence %d waits %d", evidence, waits)
	}
}

func TestWaitTokenUnknownFailsAtOnce(t *testing.T) {
	cl, rt, _ := newAdmin(t, func(w http.ResponseWriter, r *http.Request) {
		jsonReply(w, 200, `{"token":"x","state":"UNKNOWN"}`)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := WaitToken(ctx, cl, rt, "x"); err == nil || !strings.Contains(err.Error(), "UNKNOWN") {
		t.Fatalf("err = %v", err)
	}
	for _, tok := range []string{"..", "catalog"} {
		// Refused before any request: the stub would answer UNKNOWN.
		if _, err := WaitToken(ctx, cl, rt, tok); err == nil || !strings.Contains(err.Error(), "invalid failpoint token") {
			t.Fatalf("token %s: err = %v", tok, err)
		}
	}
}

func TestWaitFailedEndsWhenStateAppears(t *testing.T) {
	var polls atomic.Int32
	cl, rt, _ := newAdmin(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health/ready":
			jsonReply(w, 503, `{"lifecycle":"RECOVERING"}`)
		case "/admin/v1/storage/status":
			lifecycle := LifecycleRecovering
			fatal := "null"
			if polls.Add(1) >= 3 {
				lifecycle = LifecycleFailed
				fatal = `{"code":"MANIFEST_INVALID","message":"lsm/MANIFEST.json: field sstables missing"}`
			}
			jsonReply(w, 200, fmt.Sprintf(`{"lifecycle":%q,"lastFatalError":%s}`, lifecycle, fatal))
		}
	})
	// A deadline far beyond the expected polls: the wait must end on the
	// state, not on the deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	began := time.Now()
	st, err := WaitFailed(ctx, cl, rt)
	if err != nil {
		t.Fatal(err)
	}
	if st.LastFatalError == nil || st.LastFatalError.Code != "MANIFEST_INVALID" {
		t.Fatalf("status %+v", st)
	}
	if time.Since(began) > 10*time.Second {
		t.Fatal("WaitFailed waited for the deadline")
	}
}

func TestWaitFailedIgnoresReady(t *testing.T) {
	// READY is not FAILED; the wait must time out, not succeed.
	cl, rt, _ := newAdmin(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health/ready":
			jsonReply(w, 200, `{"lifecycle":"READY"}`)
		default:
			jsonReply(w, 200, `{"lifecycle":"READY","lastFatalError":null}`)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := WaitFailed(ctx, cl, rt); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline", err)
	}
}

func TestWaitReadyStopsOnProcessExit(t *testing.T) {
	cl, rt, _ := newAdmin(t, func(w http.ResponseWriter, r *http.Request) {
		jsonReply(w, 503, `{"lifecycle":"RECOVERING"}`)
	})
	close(rt.exit)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := WaitReady(ctx, cl, rt)
	var exited *ExitedError
	if !errors.As(err, &exited) || exited.Exit.Code != 9 {
		t.Fatalf("err = %v", err)
	}
}

// TestWaitBoundUnderBudget: the scenario budget alone does not become the
// bound of one wait; a deadline set for the wait does.
func TestWaitBoundUnderBudget(t *testing.T) {
	const d = 150 * time.Millisecond
	budget, cancel := WithBudget(context.Background(), time.Hour)
	defer cancel()
	cases := []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		max  time.Duration // the wait's deadline is at most this far away
		min  time.Duration // and at least this far
	}{
		{"no deadline", func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, d, 0},
		{"budget only", func() (context.Context, context.CancelFunc) { return context.WithCancel(budget) }, d, 0},
		{"own deadline under the budget", func() (context.Context, context.CancelFunc) { return context.WithTimeout(budget, time.Minute) }, time.Minute, d},
		{"own deadline without budget", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Minute)
		}, time.Minute, d},
	}
	for _, tc := range cases {
		parent, cancelParent := tc.ctx()
		ctx, cancelWait := withDefaultTimeout(parent, d)
		deadline, ok := ctx.Deadline()
		left := time.Until(deadline)
		cancelWait()
		cancelParent()
		if !ok || left > tc.max || left < tc.min {
			t.Errorf("%s: deadline in %v (set %v), want %v..%v", tc.name, left, ok, tc.min, tc.max)
		}
	}
}

func TestWaitReadyBoundedByDeadline(t *testing.T) {
	cl, rt, tr := newAdmin(t, func(w http.ResponseWriter, r *http.Request) {
		jsonReply(w, 503, `{"lifecycle":"RECOVERING"}`)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if err := WaitReady(ctx, cl, rt); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	evs := tr.Events()
	last := evs[len(evs)-1]
	if last.Kind != EventWait || last.Wait.Result != "timeout" || last.Wait.Detail != "HTTP 503" {
		t.Fatalf("last event %+v %+v", last, last.Wait)
	}
}
