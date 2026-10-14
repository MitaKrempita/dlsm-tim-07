package failpoint_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
)

// Compile-time check: failpoint.Hit is installed with fsio.SetHook.
var _ fsio.Hook = failpoint.Hit

func newReg(t *testing.T) *failpoint.Registry {
	t.Helper()
	return failpoint.New(failpoint.Options{
		TestMode: true,
		Exit:     func(code int) { t.Fatalf("unexpected exit %d", code) },
	})
}

func mustRule(t *testing.T, body string) failpoint.Rule {
	t.Helper()
	r, err := failpoint.ParseRule([]byte(body))
	if err != nil {
		t.Fatalf("ParseRule(%s): %v", body, err)
	}
	return r
}

func put(t *testing.T, r *failpoint.Registry, token, body string) {
	t.Helper()
	if _, err := r.Put(token, mustRule(t, body)); err != nil {
		t.Fatalf("Put(%s): %v", token, err)
	}
}

// waitState polls the token status until it reaches want or a bounded
// deadline passes. The sleep only paces the polling; the condition is the
// observed state (CLAUDE.md §10-K1).
func waitState(t *testing.T, r *failpoint.Registry, token string, want failpoint.State) failpoint.TokenStatus {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st := r.Get(token)
		if st.State == want {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("token %s: state %s, want %s", token, st.State, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// recvErr waits for one result from a goroutine, bounded.
func recvErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("paused operation did not resume")
		return nil
	}
}

func TestDefaultHitWithoutRegistryHasNoEffect(t *testing.T) {
	failpoint.SetDefault(nil)
	if err := failpoint.Hit(context.Background(), "wal.before-append"); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := failpoint.RecordPrefix(context.Background(), 40); ok {
		t.Fatal("RecordPrefix triggered without a registry")
	}
}

func TestDefaultRegistryThroughFsioHook(t *testing.T) {
	r := newReg(t)
	put(t, r, "io", `{"name":"wal.after-append.before-sync","action":"IO_ERROR"}`)
	failpoint.SetDefault(r)
	t.Cleanup(func() { failpoint.SetDefault(nil) })
	var h fsio.Hook = failpoint.Hit
	err := h(context.Background(), "wal.after-append.before-sync")
	var inj *failpoint.InjectedError
	if !errors.As(err, &inj) || inj.Token != "io" || inj.ErrorCode != failpoint.DefaultErrorCode {
		t.Fatalf("err = %v", err)
	}
}

func TestAfterHitsAndMaxTriggers(t *testing.T) {
	r := newReg(t)
	put(t, r, "t1", `{"name":"wal.before-append","action":"IO_ERROR","afterHits":2,"maxTriggers":1}`)
	ctx := context.Background()
	for i := 1; i <= 2; i++ {
		if err := r.Hit(ctx, "wal.before-append"); err != nil {
			t.Fatalf("arrival %d: %v", i, err)
		}
		if st := r.Get("t1"); st.State != failpoint.StateArmed {
			t.Fatalf("arrival %d: state %s", i, st.State)
		}
	}
	if err := r.Hit(ctx, "wal.before-append"); err == nil {
		t.Fatal("third arrival did not trigger")
	}
	if err := r.Hit(ctx, "wal.before-append"); err != nil {
		t.Fatalf("fourth arrival: %v", err)
	}
	st := r.Get("t1")
	if st.State != failpoint.StateExhausted || st.Hits != 4 || st.TriggerCount != 1 {
		t.Fatalf("status %+v %+v", st.State, st.Counters)
	}
}

func TestMaxTriggersTwo(t *testing.T) {
	r := newReg(t)
	put(t, r, "t", `{"name":"sstable.after-write.before-sync","action":"IO_ERROR","afterHits":1,"maxTriggers":2}`)
	ctx := context.Background()
	got := []bool{}
	for range 5 {
		got = append(got, r.Hit(ctx, "sstable.after-write.before-sync") != nil)
	}
	want := []bool{false, true, true, false, false}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("triggers %v, want %v", got, want)
		}
	}
	if st := r.Get("t"); st.State != failpoint.StateExhausted || st.TriggerCount != 2 {
		t.Fatalf("state %s triggers %d", st.State, st.TriggerCount)
	}
}

func TestPauseDoesNotBlockRegistry(t *testing.T) {
	r := newReg(t)
	put(t, r, "p", `{"name":"flush.after-sstable-finalize.before-manifest","action":"PAUSE"}`)
	put(t, r, "io", `{"name":"wal.before-append","action":"IO_ERROR"}`)
	put(t, r, "other", `{"name":"wal.after-sync.before-memtable","action":"PAUSE","afterHits":100}`)

	done := make(chan error, 1)
	go func() { done <- r.Hit(context.Background(), "flush.after-sstable-finalize.before-manifest") }()
	st := waitState(t, r, "p", failpoint.StateTriggered)
	if st.PausedOperations != 1 || st.TriggerCount != 1 {
		t.Fatalf("paused status %+v", st.Counters)
	}

	// While the flush hook is paused, other hooks and the API keep working.
	if err := r.Hit(context.Background(), "wal.before-append"); err == nil {
		t.Fatal("IO_ERROR at another hook did not fire during a pause")
	}
	if err := r.Hit(context.Background(), "wal.after-sync.before-memtable"); err != nil {
		t.Fatal(err)
	}
	if err := r.Hit(context.Background(), "scan.after-snapshot.before-merge"); err != nil {
		t.Fatal(err)
	}
	if got := r.Get("other").Hits; got != 1 {
		t.Fatalf("other hits %d", got)
	}
	select {
	case err := <-done:
		t.Fatalf("pause ended early: %v", err)
	default:
	}

	if _, err := r.Release("p"); err != nil {
		t.Fatal(err)
	}
	if err := recvErr(t, done); err != nil {
		t.Fatalf("released operation got %v", err)
	}
	if st := r.Get("p"); st.State != failpoint.StateExhausted || st.PausedOperations != 0 {
		t.Fatalf("after release: %s %+v", st.State, st.Counters)
	}
}

func TestReleaseResumesOneOperationAtATime(t *testing.T) {
	r := newReg(t)
	put(t, r, "p", `{"name":"scan.after-snapshot.before-merge","action":"PAUSE","maxTriggers":3}`)
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- r.Hit(context.Background(), "scan.after-snapshot.before-merge") }()
	}
	deadline := time.Now().Add(5 * time.Second)
	for r.Get("p").PausedOperations != 2 {
		if time.Now().After(deadline) {
			t.Fatal("two pauses not observed")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := r.Release("p"); err != nil {
		t.Fatal(err)
	}
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
	if st := r.Get("p"); st.State != failpoint.StateTriggered || st.PausedOperations != 1 {
		t.Fatalf("after one release: %s %+v", st.State, st.Counters)
	}
	if _, err := r.Release("p"); err != nil {
		t.Fatal(err)
	}
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
	// One trigger left, nothing waits: RELEASED.
	if st := r.Get("p"); st.State != failpoint.StateReleased {
		t.Fatalf("state %s", st.State)
	}
	// Release with nothing paused changes nothing and is not banked.
	if st, err := r.Release("p"); err != nil || st.State != failpoint.StateReleased {
		t.Fatalf("idle release: %s %v", st.State, err)
	}
}

func TestPauseTimeoutWithoutIOErrorContinues(t *testing.T) {
	r := newReg(t)
	put(t, r, "p", `{"name":"wal.after-sync.before-memtable","action":"PAUSE","pauseTimeoutMs":1,"maxTriggers":2}`)
	if err := r.Hit(context.Background(), "wal.after-sync.before-memtable"); err != nil {
		t.Fatalf("timeout at a hook without IO_ERROR must return nil, got %v", err)
	}
	st := r.Get("p")
	if st.State != failpoint.StateReleased || st.PauseTimeouts != 1 || st.PausedOperations != 0 {
		t.Fatalf("after timeout: %s %+v", st.State, st.Counters)
	}
}

func TestPauseTimeoutWithIOErrorFails(t *testing.T) {
	r := newReg(t)
	put(t, r, "p", `{"name":"manifest.after-temp-sync.before-rename","action":"PAUSE","pauseTimeoutMs":1}`)
	err := r.Hit(context.Background(), "manifest.after-temp-sync.before-rename")
	var pt *failpoint.PauseTimeoutError
	if !errors.As(err, &pt) || pt.Token != "p" {
		t.Fatalf("err = %v", err)
	}
	if st := r.Get("p"); st.State != failpoint.StateExhausted || st.PauseTimeouts != 1 {
		t.Fatalf("state %s %+v", st.State, st.Counters)
	}
}

func TestDeleteAndDeleteAllResumePauses(t *testing.T) {
	r := newReg(t)
	put(t, r, "a", `{"name":"rotation.after-switch.before-flush","action":"PAUSE"}`)
	put(t, r, "b", `{"name":"compaction.after-selection.before-output","action":"PAUSE"}`)
	da, db := make(chan error, 1), make(chan error, 1)
	go func() { da <- r.Hit(context.Background(), "rotation.after-switch.before-flush") }()
	go func() { db <- r.Hit(context.Background(), "compaction.after-selection.before-output") }()
	waitState(t, r, "a", failpoint.StateTriggered)
	waitState(t, r, "b", failpoint.StateTriggered)

	if !r.Delete("a") {
		t.Fatal("Delete(a) = false")
	}
	if err := recvErr(t, da); err != nil {
		t.Fatal(err)
	}
	if st := r.Get("a"); st.State != failpoint.StateUnknown {
		t.Fatalf("deleted token state %s", st.State)
	}
	if r.Delete("a") {
		t.Fatal("second Delete(a) = true")
	}

	r.DeleteAll()
	if err := recvErr(t, db); err != nil {
		t.Fatal(err)
	}
	if st := r.Get("b"); st.State != failpoint.StateUnknown {
		t.Fatalf("state %s", st.State)
	}
	// With no rules the hook has no effect.
	if err := r.Hit(context.Background(), "compaction.after-selection.before-output"); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseUnknownToken(t *testing.T) {
	r := newReg(t)
	st, err := r.Release("nope")
	if !errors.Is(err, failpoint.ErrUnknownToken) || st.State != failpoint.StateUnknown {
		t.Fatalf("%s %v", st.State, err)
	}
}

func TestPutReplacesToken(t *testing.T) {
	r := newReg(t)
	put(t, r, "t", `{"name":"wal.before-append","action":"IO_ERROR"}`)
	if err := r.Hit(context.Background(), "wal.before-append"); err == nil {
		t.Fatal("no trigger")
	}
	put(t, r, "t", `{"name":"wal.after-append.before-sync","action":"IO_ERROR","afterHits":1}`)
	st := r.Get("t")
	if st.State != failpoint.StateArmed || st.Hits != 0 || st.Name != "wal.after-append.before-sync" {
		t.Fatalf("replaced status %s %+v", st.State, st.Counters)
	}
	if err := r.Hit(context.Background(), "wal.before-append"); err != nil {
		t.Fatal("old rule still armed")
	}
}

func TestFilters(t *testing.T) {
	r := newReg(t)
	put(t, r, "rid", `{"name":"wal.before-append","action":"IO_ERROR","filters":{"requestId":"put-001"},"afterHits":1}`)
	put(t, r, "part", `{"name":"wal.after-append.before-sync","action":"IO_ERROR","filters":{"partitionId":0}}`)
	bg := context.Background()
	ctxA := failpoint.WithRequestID(bg, "put-000")
	ctxB := failpoint.WithRequestID(bg, "put-001")

	// afterHits counts only arrivals that pass the filters.
	for _, ctx := range []context.Context{bg, ctxA, ctxB, ctxA} {
		if err := r.Hit(ctx, "wal.before-append"); err != nil {
			t.Fatal("non-matching or first matching arrival triggered")
		}
	}
	if err := r.Hit(ctxB, "wal.before-append"); err == nil {
		t.Fatal("second matching arrival did not trigger")
	}
	if st := r.Get("rid"); st.Hits != 2 {
		t.Fatalf("rid hits %d, want 2", st.Hits)
	}

	// partitionId 0 is a real filter: a context without a partition does
	// not match it.
	if err := r.Hit(bg, "wal.after-append.before-sync"); err != nil {
		t.Fatal("partition filter matched a context without a partition")
	}
	if err := r.Hit(failpoint.WithPartitionID(bg, 7), "wal.after-append.before-sync"); err != nil {
		t.Fatal("partition filter matched partition 7")
	}
	if err := r.Hit(failpoint.WithPartitionID(bg, 0), "wal.after-append.before-sync"); err == nil {
		t.Fatal("partition filter did not match partition 0")
	}
}

// TestDefaultPartition: an arrival without a partition in ctx (flush,
// compaction, recovery and bootstrap hooks) takes the registry default,
// so a partitionId 0 filter fires in the standalone profile.
func TestDefaultPartition(t *testing.T) {
	const name = "sstable.after-write.before-sync"
	const rule = `{"name":"sstable.after-write.before-sync","action":"IO_ERROR","filters":{"partitionId":0}}`
	bg := context.Background()
	zero := 0

	r := failpoint.New(failpoint.Options{TestMode: true, DefaultPartitionID: &zero,
		Exit: func(code int) { t.Fatalf("unexpected exit %d", code) }})
	put(t, r, "def", rule)
	if err := r.Hit(failpoint.WithPartitionID(bg, 5), name); err != nil {
		t.Fatal("partition 0 filter matched partition 5 with default 0")
	}
	if err := r.Hit(bg, name); err == nil {
		t.Fatal("partition 0 filter did not match an arrival without a partition and default 0")
	}
	if st := r.Get("def"); st.Hits != 1 || st.State != failpoint.StateExhausted {
		t.Fatalf("default 0: state %s hits %d, want EXHAUSTED and 1", st.State, st.Hits)
	}

	r = newReg(t) // DefaultPartitionID nil
	put(t, r, "nodef", rule)
	if err := r.Hit(bg, name); err != nil {
		t.Fatal("partition 0 filter matched an arrival without a partition and no default")
	}
	if st := r.Get("nodef"); st.Hits != 0 || st.State != failpoint.StateArmed {
		t.Fatalf("no default: state %s hits %d, want ARMED and 0", st.State, st.Hits)
	}
}

func TestOneActivationPerArrival(t *testing.T) {
	r := newReg(t)
	put(t, r, "b", `{"name":"wal.before-append","action":"IO_ERROR","errorCode":"FROM_B"}`)
	put(t, r, "a", `{"name":"wal.before-append","action":"IO_ERROR","errorCode":"FROM_A"}`)
	ctx := context.Background()
	var inj *failpoint.InjectedError
	if err := r.Hit(ctx, "wal.before-append"); !errors.As(err, &inj) || inj.Token != "a" {
		t.Fatalf("first arrival: %v", err)
	}
	if err := r.Hit(ctx, "wal.before-append"); !errors.As(err, &inj) || inj.Token != "b" {
		t.Fatalf("second arrival: %v", err)
	}
	if r.Get("a").Hits != 2 || r.Get("b").Hits != 2 {
		t.Fatal("every matching rule counts the arrival")
	}
}

func TestCrashLogsThenExits(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	logger := slog.New(slog.NewJSONHandler(&lockedWriter{w: &buf, mu: &mu}, nil))
	exited := -1
	var logAtExit string
	r := failpoint.New(failpoint.Options{TestMode: true, Logger: logger, Exit: func(code int) {
		mu.Lock()
		logAtExit = buf.String()
		mu.Unlock()
		exited = code
	}})
	put(t, r, "c", `{"name":"recovery.after-manifest-load","action":"CRASH"}`)
	err := r.Hit(failpoint.WithRequestID(context.Background(), "r1"), "recovery.after-manifest-load")
	if exited != failpoint.CrashExitCode {
		t.Fatalf("exit code %d", exited)
	}
	if err == nil {
		t.Fatal("Hit returned nil after a returning exit function")
	}
	for _, want := range []string{`"msg":"failpoint.triggered"`, `"failpoint":"recovery.after-manifest-load"`,
		`"action":"CRASH"`, `"token":"c"`, `"requestId":"r1"`} {
		if !strings.Contains(logAtExit, want) {
			t.Fatalf("log before exit lacks %s: %s", want, logAtExit)
		}
	}
}

// TestLogMessageIsStableEventName covers every registry log line: the
// message is the stable event name from DESIGN.md and no record carries an
// "event" attribute, because the cmd/dlsm handler renames msg to event
// (CLAUDE.md §10-I15) and a second "event" key would duplicate it.
func TestLogMessageIsStableEventName(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	logger := slog.New(slog.NewJSONHandler(&lockedWriter{w: &buf, mu: &mu}, nil))
	r := failpoint.New(failpoint.Options{TestMode: true, Logger: logger, Exit: func(int) {}})
	ctx := context.Background()

	put(t, r, "io", `{"name":"wal.before-append","action":"IO_ERROR"}`)
	_ = r.Hit(ctx, "wal.before-append")
	put(t, r, "p", `{"name":"rotation.after-switch.before-flush","action":"PAUSE"}`)
	done := make(chan error, 1)
	go func() { done <- r.Hit(ctx, "rotation.after-switch.before-flush") }()
	waitState(t, r, "p", failpoint.StateTriggered)
	if _, err := r.Release("p"); err != nil {
		t.Fatal(err)
	}
	<-done
	put(t, r, "to", `{"name":"wal.after-sync.before-memtable","action":"PAUSE","pauseTimeoutMs":1}`)
	_ = r.Hit(ctx, "wal.after-sync.before-memtable")
	put(t, r, "c", `{"name":"recovery.after-manifest-load","action":"CRASH"}`)
	_ = r.Hit(ctx, "recovery.after-manifest-load")
	put(t, r, "skip", `{"name":"wal.after-record-prefix","action":"IO_ERROR","parameters":{"prefixBytes":50}}`)
	if _, _, ok := r.RecordPrefix(ctx, 40); ok {
		t.Fatal("prefixBytes 50 triggered on a 40-byte frame")
	}
	r.Delete("io")
	r.DeleteAll()

	allowed := map[string]bool{"failpoint.armed": true, "failpoint.triggered": true,
		"failpoint.prefix-skipped": true, "failpoint.released": true,
		"failpoint.pause-timeout": true, "failpoint.deleted": true, "failpoint.deleted-all": true}
	seen := map[string]bool{}
	mu.Lock()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	mu.Unlock()
	for _, line := range lines {
		var rec map[string]json.RawMessage
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line is not JSON: %s", line)
		}
		if _, ok := rec["event"]; ok {
			t.Errorf("log line has an event attribute: %s", line)
		}
		var msg string
		_ = json.Unmarshal(rec["msg"], &msg)
		if !allowed[msg] {
			t.Errorf("message %q is not a stable event name: %s", msg, line)
		}
		seen[msg] = true
	}
	for name := range allowed {
		if !seen[name] {
			t.Errorf("no log line with event %s", name)
		}
	}
}

type lockedWriter struct {
	w  *bytes.Buffer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func TestWithoutTestModeNoEffect(t *testing.T) {
	r := failpoint.New(failpoint.Options{Exit: func(int) { t.Fatal("exit") }})
	if _, err := r.Put("t", mustRule(t, `{"name":"wal.before-append","action":"CRASH"}`)); !errors.Is(err, failpoint.ErrTestModeDisabled) {
		t.Fatalf("Put without TEST_MODE: %v", err)
	}
	for _, e := range failpoint.Catalog().Failpoints {
		if err := r.Hit(context.Background(), e.Name); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, ok := r.RecordPrefix(context.Background(), 40); ok {
		t.Fatal("RecordPrefix triggered without TEST_MODE")
	}
	if st := r.Get("t"); st.State != failpoint.StateUnknown {
		t.Fatalf("state %s", st.State)
	}
}

func TestRecordPrefix(t *testing.T) {
	r := newReg(t)
	put(t, r, "pre", `{"name":"wal.after-record-prefix","action":"IO_ERROR","afterHits":1,"parameters":{"prefixBytes":17}}`)
	ctx := context.Background()

	// A plain Hit at the prefix hook neither counts nor fires.
	if err := r.Hit(ctx, failpoint.PrefixFailpoint); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := r.RecordPrefix(ctx, 40); ok {
		t.Fatal("first frame triggered despite afterHits=1")
	}
	pctx, n, ok := r.RecordPrefix(ctx, 40)
	if !ok || n != 17 {
		t.Fatalf("second frame: ok=%v n=%d", ok, n)
	}
	if st := r.Get("pre"); st.State != failpoint.StateArmed || st.TriggerCount != 0 || st.Hits != 2 {
		t.Fatalf("before the continuation: %s %+v", st.State, st.Counters)
	}
	// The continuation's hook performs the decision without counting.
	if err := r.Hit(pctx, failpoint.PrefixFailpoint); err == nil {
		t.Fatal("IO_ERROR not returned on the continuation")
	}
	if err := r.Hit(pctx, failpoint.PrefixFailpoint); err != nil {
		t.Fatal("decision performed twice")
	}
	st := r.Get("pre")
	if st.State != failpoint.StateExhausted || st.Hits != 2 || st.TriggerCount != 1 ||
		st.PrefixBytes == nil || *st.PrefixBytes != 17 || *st.FrameLength != 40 {
		t.Fatalf("after: %s %+v", st.State, st.Counters)
	}
}

// TestRecordPrefixExactBytes checks the edges of prefixBytes for a 40-byte
// frame: 1 and frameLength-1 trigger with exactly the configured prefix;
// frameLength and more do not trigger and do not count as an arrival.
func TestRecordPrefixExactBytes(t *testing.T) {
	const frameLength = 40
	for _, tc := range []struct {
		prefixBytes int
		trigger     bool
	}{
		{1, true},
		{frameLength - 1, true},
		{frameLength, false},
		{frameLength + 1, false},
		{4000, false},
	} {
		var buf bytes.Buffer
		var mu sync.Mutex
		logger := slog.New(slog.NewJSONHandler(&lockedWriter{w: &buf, mu: &mu}, nil))
		r := failpoint.New(failpoint.Options{TestMode: true, Logger: logger,
			Exit: func(code int) { t.Fatalf("unexpected exit %d", code) }})
		put(t, r, "pre", fmt.Sprintf(`{"name":"wal.after-record-prefix","action":"IO_ERROR","parameters":{"prefixBytes":%d}}`, tc.prefixBytes))
		ctx := failpoint.WithRequestID(context.Background(), "r1")
		pctx, n, ok := r.RecordPrefix(ctx, frameLength)
		if ok != tc.trigger {
			t.Fatalf("prefixBytes=%d: ok=%v, want %v", tc.prefixBytes, ok, tc.trigger)
		}
		if !tc.trigger {
			st := r.Get("pre")
			if n != 0 || st.State != failpoint.StateArmed || st.Hits != 0 || st.TriggerCount != 0 ||
				st.SkippedFrames == nil || *st.SkippedFrames != 1 || st.PrefixBytes != nil {
				t.Fatalf("prefixBytes=%d skipped: n=%d %s %+v", tc.prefixBytes, n, st.State, st.Counters)
			}
			if err := r.Hit(pctx, failpoint.PrefixFailpoint); err != nil {
				t.Fatalf("prefixBytes=%d: skipped frame fired: %v", tc.prefixBytes, err)
			}
			mu.Lock()
			logs := buf.String()
			mu.Unlock()
			for _, want := range []string{`"msg":"failpoint.prefix-skipped"`, `"token":"pre"`,
				fmt.Sprintf(`"prefixBytes":%d`, tc.prefixBytes), `"frameLength":40`, `"requestId":"r1"`} {
				if !strings.Contains(logs, want) {
					t.Fatalf("prefixBytes=%d: log lacks %s: %s", tc.prefixBytes, want, logs)
				}
			}
			continue
		}
		if n != tc.prefixBytes {
			t.Fatalf("prefixBytes=%d: n=%d, want exactly the configured value", tc.prefixBytes, n)
		}
		if err := r.Hit(pctx, failpoint.PrefixFailpoint); err == nil {
			t.Fatalf("prefixBytes=%d: IO_ERROR not returned", tc.prefixBytes)
		}
		st := r.Get("pre")
		if st.Hits != 1 || st.TriggerCount != 1 || *st.PrefixBytes != tc.prefixBytes ||
			*st.FrameLength != frameLength || st.SkippedFrames == nil || *st.SkippedFrames != 0 {
			t.Fatalf("prefixBytes=%d: %s %+v", tc.prefixBytes, st.State, st.Counters)
		}
	}
}

// TestRecordPrefixSkipIsNotAnArrival checks that a frame too short for
// prefixBytes does not advance afterHits, like a filter that does not
// match.
func TestRecordPrefixSkipIsNotAnArrival(t *testing.T) {
	r := newReg(t)
	put(t, r, "pre", `{"name":"wal.after-record-prefix","action":"PAUSE","afterHits":1,"parameters":{"prefixBytes":40}}`)
	ctx := context.Background()
	for _, frameLength := range []int{31, 40} {
		if _, _, ok := r.RecordPrefix(ctx, frameLength); ok {
			t.Fatalf("frame of %d B triggered with prefixBytes=40", frameLength)
		}
	}
	if _, _, ok := r.RecordPrefix(ctx, 41); ok {
		t.Fatal("first eligible frame triggered despite afterHits=1")
	}
	pctx, n, ok := r.RecordPrefix(ctx, 41)
	if !ok || n != 40 {
		t.Fatalf("second eligible frame: ok=%v n=%d", ok, n)
	}
	done := make(chan error, 1)
	go func() { done <- r.Hit(pctx, failpoint.PrefixFailpoint) }()
	st := waitState(t, r, "pre", failpoint.StateTriggered)
	if st.Hits != 2 || *st.SkippedFrames != 2 || *st.PrefixBytes != 40 || *st.FrameLength != 41 {
		t.Fatalf("status %+v", st.Counters)
	}
	r.Release("pre")
	if err := recvErr(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestRecordPrefixDroppedAfterDelete(t *testing.T) {
	r := newReg(t)
	put(t, r, "pre", `{"name":"wal.after-record-prefix","action":"IO_ERROR","parameters":{"prefixBytes":5}}`)
	pctx, _, ok := r.RecordPrefix(context.Background(), 40)
	if !ok {
		t.Fatal("no trigger")
	}
	r.DeleteAll()
	if err := r.Hit(pctx, failpoint.PrefixFailpoint); err != nil {
		t.Fatalf("deleted decision still fired: %v", err)
	}
}

func TestTokenStatusJSON(t *testing.T) {
	r := newReg(t)
	b, err := json.Marshal(r.Get("x"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(b), `{"protocolVersion":1,"token":"x","state":"UNKNOWN"}`; got != want {
		t.Fatalf("UNKNOWN json %s, want %s", got, want)
	}
	st, err := r.Put("t", mustRule(t, `{"name":"wal.before-append","action":"PAUSE","filters":{"partitionId":0}}`))
	if err != nil {
		t.Fatal(err)
	}
	b, _ = json.Marshal(st)
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"protocolVersion", "token", "state", "name", "action", "afterHits", "maxTriggers",
		"filters", "errorCode", "pauseTimeoutMs", "parameters", "hits", "triggerCount", "pausedOperations", "pauseTimeouts"} {
		if _, ok := m[k]; !ok {
			t.Fatalf("status json lacks %q: %s", k, b)
		}
	}
	if f := m["filters"].(map[string]any); f["partitionId"] != float64(0) {
		t.Fatalf("partitionId 0 filter lost: %s", b)
	}
	if _, ok := m["prefixBytes"]; ok {
		t.Fatalf("prefixBytes before any activation: %s", b)
	}
}
