// Owner: Fića.

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/httpapi"
)

func TestParseServeFlags(t *testing.T) {
	ok := []string{"--node-id=standalone", "--data-dir=/var/lib/dlsm", "--config=/etc/dlsm/cluster.json"}
	f, err := parseServeFlags(ok, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if f.NodeID != "standalone" || f.DataDir != "/var/lib/dlsm" || f.ConfigPath != "/etc/dlsm/cluster.json" {
		t.Fatalf("flags %+v", f)
	}
	for name, args := range map[string][]string{
		"no node id":   ok[1:],
		"no data dir":  {ok[0], ok[2]},
		"no config":    ok[:2],
		"empty":        {"--node-id=", ok[1], ok[2]},
		"positional":   append(append([]string{}, ok...), "extra"),
		"unknown flag": append(append([]string{}, ok...), "--port=1"),
	} {
		if _, err := parseServeFlags(args, io.Discard); err == nil {
			t.Errorf("%s: accepted %q", name, args)
		}
	}
}

func TestParseTestMode(t *testing.T) {
	for _, tc := range []struct {
		value string
		set   bool
		want  bool
		bad   bool
	}{
		{"", false, false, false},
		{"", true, false, false},
		{"false", true, false, false},
		{"true", true, true, false},
		{"TRUE", true, false, true},
		{"1", true, false, true},
		{" true", true, false, true},
	} {
		got, err := parseTestMode(tc.value, tc.set)
		if (err != nil) != tc.bad || got != tc.want {
			t.Errorf("parseTestMode(%q, %v) = %v, %v", tc.value, tc.set, got, err)
		}
	}
}

func TestParseMemtableMaxBytes(t *testing.T) {
	if n, err := parseMemtableMaxBytes("", false); err != nil || n != 1048576 {
		t.Fatalf("unset: %d, %v; want 1048576", n, err)
	}
	for value, want := range map[string]int64{"1": 1, "4096": 4096, "007": 7, "9223372036854775807": 1<<63 - 1} {
		if n, err := parseMemtableMaxBytes(value, true); err != nil || n != want {
			t.Errorf("%q: %d, %v; want %d", value, n, err, want)
		}
	}
	for _, value := range []string{"", "0", "000", "-1", "+5", " 5", "5 ", "1e6", "0x10", "1.5", "abc", "9223372036854775808"} {
		if n, err := parseMemtableMaxBytes(value, true); err == nil {
			t.Errorf("%q accepted as %d", value, n)
		}
	}
}

// lockedBuffer is a bytes.Buffer safe for the logger and the test.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// events decodes the log lines; every line must be one JSON object with
// the fields of PI §20.3.
func (b *lockedBuffer) events(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	sc := bufio.NewScanner(strings.NewReader(b.String()))
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("log line is not one JSON object: %q", sc.Text())
		}
		for _, k := range []string{"timestamp", "level", "event", "nodeId"} {
			if _, ok := m[k]; !ok {
				t.Fatalf("log line without %s: %q", k, sc.Text())
			}
		}
		out = append(out, m)
	}
	return out
}

// event returns the first log event named name, or nil.
func (b *lockedBuffer) event(t *testing.T, name string) map[string]any {
	t.Helper()
	for _, e := range b.events(t) {
		if e["event"] == name {
			return e
		}
	}
	return nil
}

// fakeEngine is an open engine for serve tests.
type fakeEngine struct {
	lifecycle string
	closes    atomic.Int64
	onClose   func()
}

func (f *fakeEngine) Lifecycle() string { return f.lifecycle }
func (f *fakeEngine) Status() httpapi.StatusSnapshot {
	st := httpapi.NewPendingEngine("fake").Status()
	st.Storage.Lifecycle, st.Storage.EngineMode = f.lifecycle, httpapi.EngineModeServing
	return st
}
func (f *fakeEngine) Get(context.Context, []byte) ([]byte, bool, error) {
	return []byte{0, 1, 2}, true, nil
}
func (f *fakeEngine) Put(context.Context, []byte, []byte) error { return nil }
func (f *fakeEngine) Delete(context.Context, []byte) error      { return nil }
func (f *fakeEngine) Scan(context.Context, []byte, []byte, int, func(key, value []byte)) error {
	return nil
}
func (f *fakeEngine) Flush(context.Context) (httpapi.FlushResult, error) {
	return httpapi.FlushResult{}, nil
}
func (f *fakeEngine) Compact(context.Context) (httpapi.CompactResult, error) {
	return httpapi.CompactResult{}, nil
}
func (f *fakeEngine) Close() error {
	if f.onClose != nil {
		f.onClose()
	}
	f.closes.Add(1)
	return nil
}

// running is one in-process serve.
type running struct {
	t       *testing.T
	cancel  context.CancelFunc
	done    chan int
	stdout  *lockedBuffer
	stderr  *lockedBuffer
	public  string // http://127.0.0.1:N
	admin   string
	listens atomic.Int64
}

// startServe runs serve in a goroutine with env and factory. Listeners
// are on 127.0.0.1:0, whatever the config asks for, so tests never fight
// over ports. waitListen tells whether to wait for both listeners.
func startServe(t *testing.T, env map[string]string, factory EngineFactory, waitListen bool) *running {
	t.Helper()
	t.Cleanup(func() {
		failpoint.SetDefault(nil)
		fsio.SetHook(nil)
	})
	config := writeConfig(t, `{"standalone":{"publicPort":18080,"adminPort":18082}}`)
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{t: t, cancel: cancel, done: make(chan int, 1), stdout: &lockedBuffer{}, stderr: &lockedBuffer{}}
	addrs := make(chan [2]string, 2)
	deps := serveDeps{
		lookupEnv: func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		},
		openEngine: factory,
		listen: func(network, address string) (net.Listener, error) {
			r.listens.Add(1)
			ln, err := net.Listen(network, "127.0.0.1:0")
			if err == nil {
				addrs <- [2]string{address, "http://" + ln.Addr().String()}
			}
			return ln, err
		},
		shutdownTimeout: 5 * time.Second,
	}
	args := []string{"--node-id=node-a", "--data-dir=" + filepath.Join(t.TempDir(), "data"), "--config=" + config}
	go func() { r.done <- serve(ctx, args, r.stdout, r.stderr, deps) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(10 * time.Second):
			t.Error("serve did not stop")
		}
	})
	if !waitListen {
		return r
	}
	for range 2 {
		select {
		case a := <-addrs:
			switch a[0] {
			case ":18080":
				r.public = a[1]
			case ":18082":
				r.admin = a[1]
			default:
				t.Fatalf("listen on %q, want :18080 or :18082 from the config", a[0])
			}
		case code := <-r.done:
			t.Fatalf("serve exited with %d before listening; stdout %s", code, r.stdout.String())
		case <-time.After(10 * time.Second):
			t.Fatal("serve did not listen")
		}
	}
	return r
}

// exit waits for serve to return.
func (r *running) exit() int {
	r.t.Helper()
	select {
	case code := <-r.done:
		r.done <- code // for the cleanup
		return code
	case <-time.After(10 * time.Second):
		r.t.Fatal("serve did not return")
		return -1
	}
}

// call sends one request (a PUT carries a small valid value) and
// returns the status and decoded body.
func call(t *testing.T, method, url, requestID string) (int, map[string]any) {
	t.Helper()
	var body io.Reader
	if method == http.MethodPut {
		body = strings.NewReader(`{"value":"AAEC"}`)
	}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	if requestID != "" {
		req.Header.Set("X-Request-Id", requestID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("%s %s: body is not JSON: %v", method, url, err)
	}
	return resp.StatusCode, out
}

// pollUntil checks cond every 10 ms until it holds, bounded by 10 s.
func pollUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !cond() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestServeWithoutEngineStaysRecoveringAndStopsCleanly(t *testing.T) {
	unavailable := func(context.Context, EngineConfig) (Engine, error) { return nil, errEngineUnavailable }
	r := startServe(t, map[string]string{"TEST_MODE": "true"}, unavailable, true)
	pollUntil(t, "engine.unavailable", func() bool {
		return strings.Contains(r.stdout.String(), `"engine.unavailable"`)
	})

	code, body := call(t, http.MethodGet, r.admin+"/health/live", "")
	if code != 200 || body["lifecycle"] != "RECOVERING" {
		t.Fatalf("live: %d %v", code, body)
	}
	code, body = call(t, http.MethodGet, r.admin+"/health/ready", "")
	if code != 503 || body["lifecycle"] != "RECOVERING" || body["code"] != "NODE_NOT_READY" {
		t.Fatalf("ready: %d %v", code, body)
	}
	code, body = call(t, http.MethodPut, r.public+"/v1/kv/a", "t-1")
	if code != 503 || body["code"] != "NODE_NOT_READY" || body["retryable"] != true ||
		body["partitionId"] != float64(0) || body["epoch"] != float64(0) || body["requestId"] != "t-1" {
		t.Fatalf("public PUT: %d %v", code, body)
	}
	code, body = call(t, http.MethodGet, r.admin+"/admin/v1/storage/status", "")
	if code != 200 || body["nodeId"] != "node-a" || body["lifecycle"] != "RECOVERING" {
		t.Fatalf("status: %d %v", code, body)
	}

	r.cancel()
	if code := r.exit(); code != 0 {
		t.Fatalf("exit %d, want 0; stdout %s", code, r.stdout.String())
	}
	if e := r.stdout.event(t, "lifecycle.changed"); e == nil || e["lifecycle"] != "RECOVERING" || e["nodeId"] != "node-a" {
		t.Fatalf("lifecycle.changed = %v", e)
	}
	for _, name := range []string{"serve.started", "engine.unavailable", "serve.stopping", "serve.stopped"} {
		if r.stdout.event(t, name) == nil {
			t.Errorf("no %s event in %s", name, r.stdout.String())
		}
	}
	if _, err := net.DialTimeout("tcp", strings.TrimPrefix(r.admin, "http://"), time.Second); err == nil {
		t.Fatal("admin port still accepts connections after serve returned")
	}
}

func TestServeReleasesARecoveryPauseThenClosesTheEngineAfterTheServers(t *testing.T) {
	rules, _ := json.Marshal([]map[string]any{{
		"token": "boot", "name": "recovery.after-manifest-load", "action": "PAUSE",
	}})
	env := map[string]string{
		"TEST_MODE":                          "true",
		"DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64": base64.StdEncoding.EncodeToString(rules),
	}
	var adminAddr atomic.Value
	var closedAfterServers atomic.Bool
	fake := &fakeEngine{lifecycle: httpapi.LifecycleReady}
	fake.onClose = func() {
		_, err := net.DialTimeout("tcp", adminAddr.Load().(string), time.Second)
		closedAfterServers.Store(err != nil)
	}
	var got EngineConfig
	factory := func(ctx context.Context, cfg EngineConfig) (Engine, error) {
		got = cfg
		// Recovery reaches a hook through the process-wide registry, as
		// the engine will (fsio hook or failpoint.Hit).
		if err := failpoint.Hit(ctx, "recovery.after-manifest-load"); err != nil {
			return nil, err
		}
		return fake, nil
	}
	r := startServe(t, env, factory, true)
	adminAddr.Store(strings.TrimPrefix(r.admin, "http://"))

	// The bootstrap pause is visible through the token API while the
	// process is RECOVERING (spec §26.3).
	pollUntil(t, "token TRIGGERED", func() bool {
		_, body := call(t, http.MethodGet, r.admin+"/admin/v1/failpoints/boot", "")
		return body["state"] == "TRIGGERED"
	})
	if code, body := call(t, http.MethodGet, r.admin+"/health/ready", ""); code != 503 || body["lifecycle"] != "RECOVERING" {
		t.Fatalf("ready during the pause: %d %v", code, body)
	}

	r.cancel()
	if code := r.exit(); code != 0 {
		t.Fatalf("exit %d, want 0; stdout %s", code, r.stdout.String())
	}
	if n := fake.closes.Load(); n != 1 {
		t.Fatalf("engine closed %d times, want 1", n)
	}
	if !closedAfterServers.Load() {
		t.Fatal("engine closed while the admin port still accepted connections")
	}
	if got.NodeID != "node-a" || got.MemtableMaxBytes != 1048576 || got.Stats == nil || got.Logger == nil ||
		!strings.HasSuffix(got.DataDir, "data") {
		t.Fatalf("engine config %+v", got)
	}
}

func TestServeRoutesBothPortsToAnOpenEngine(t *testing.T) {
	fake := &fakeEngine{lifecycle: httpapi.LifecycleReady}
	env := map[string]string{"MEMTABLE_MAX_BYTES": "4096"}
	var got EngineConfig
	r := startServe(t, env, func(_ context.Context, cfg EngineConfig) (Engine, error) {
		got = cfg
		return fake, nil
	}, true)
	pollUntil(t, "ready", func() bool {
		code, _ := call(t, http.MethodGet, r.admin+"/health/ready", "")
		return code == 200
	})
	code, body := call(t, http.MethodGet, r.public+"/v1/kv/a", "t-2")
	if code != 200 || body["value"] != base64.StdEncoding.EncodeToString([]byte{0, 1, 2}) {
		t.Fatalf("GET: %d %v", code, body)
	}
	// Without TEST_MODE the failpoint API is not exposed (PI §16.6).
	if code, _ := call(t, http.MethodGet, r.admin+"/admin/v1/failpoints/catalog", ""); code != 400 {
		t.Fatalf("catalog without TEST_MODE: %d, want 400", code)
	}
	if e := r.stdout.event(t, "engine.opened"); e == nil || e["lifecycle"] != "READY" {
		t.Fatalf("engine.opened = %v", e)
	}
	r.cancel()
	if code := r.exit(); code != 0 || fake.closes.Load() != 1 {
		t.Fatalf("exit %d, closes %d", code, fake.closes.Load())
	}
	// Read only after serve returned: the factory result reached serve
	// through a channel, so this read is ordered after the write.
	if got.MemtableMaxBytes != 4096 {
		t.Fatalf("MemtableMaxBytes %d, want 4096", got.MemtableMaxBytes)
	}
}

func TestServeExitsOneWhenTheEngineRefusesToOpen(t *testing.T) {
	r := startServe(t, nil, func(context.Context, EngineConfig) (Engine, error) {
		return nil, errors.New("LOCK is held by another process")
	}, true)
	if code := r.exit(); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if e := r.stdout.event(t, "engine.open.failed"); e == nil {
		t.Fatalf("no engine.open.failed in %s", r.stdout.String())
	}
}

// A factory result that arrives once the stop was requested may win the
// select over ctx.Done(); a cancellation error must not turn the orderly
// stop into exit 1 (spec §3), an engine that did open must still be
// closed, and a real refusal keeps exit 1. afterOpen is
// called directly, because in a running serve the order of the two ready
// cases is not under the test's control.
func TestAfterOpenDuringStopKeepsExitZero(t *testing.T) {
	stopped, cancel := context.WithCancelCause(context.Background())
	cancel(errors.New("signal: terminated"))
	newServer := func() (*server, *lockedBuffer) {
		out := &lockedBuffer{}
		return &server{log: newLogger(out, "node-a", slog.LevelInfo), holder: newEngineHolder("node-a")}, out
	}

	s, out := newServer()
	stop, code, reason := s.afterOpen(stopped, openResult{err: context.Canceled})
	if !stop || code != exitOK || reason != "signal: terminated" {
		t.Fatalf("error after the stop: stop %v code %d reason %q, want true 0", stop, code, reason)
	}
	if e := out.event(t, "engine.open.failed"); e != nil {
		t.Fatalf("engine.open.failed after the stop: %v", e)
	}
	if s.holder.current() != nil {
		t.Fatal("an engine is published although the factory returned none")
	}

	// A refusal that is not the cancellation keeps its exit 1 (LOCK held).
	s, out = newServer()
	if stop, code, _ := s.afterOpen(stopped, openResult{err: errors.New("LOCK is held")}); !stop || code != exitFail {
		t.Fatalf("refused open during the stop: stop %v code %d, want true 1", stop, code)
	}
	if out.event(t, "engine.open.failed") == nil {
		t.Fatalf("no engine.open.failed in %s", out.String())
	}

	s, _ = newServer()
	fake := &fakeEngine{lifecycle: httpapi.LifecycleRecovering}
	if stop, code, _ := s.afterOpen(stopped, openResult{engine: fake}); !stop || code != exitOK {
		t.Fatalf("engine after the stop: stop %v code %d", stop, code)
	}
	if s.holder.current() != Engine(fake) {
		t.Fatal("the engine opened during the stop is not kept for Close")
	}

	// Without a stop the result is handled as before.
	s, out = newServer()
	if stop, code, _ := s.afterOpen(context.Background(), openResult{err: errors.New("LOCK is held")}); !stop || code != exitFail {
		t.Fatalf("refused open: stop %v code %d, want true 1", stop, code)
	}
	if out.event(t, "engine.open.failed") == nil {
		t.Fatalf("no engine.open.failed in %s", out.String())
	}
	s, _ = newServer()
	if stop, code, _ := s.afterOpen(context.Background(), openResult{engine: fake}); stop || code != exitOK {
		t.Fatalf("open engine: stop %v code %d, want false 0", stop, code)
	}
}

func TestServeConfigurationErrorsStopBeforeListeningOrOpening(t *testing.T) {
	bad := base64.StdEncoding.EncodeToString([]byte(`[{"token":"t","name":"no.such.hook","action":"CRASH"}]`))
	good := base64.StdEncoding.EncodeToString([]byte(`[{"token":"t","name":"recovery.after-manifest-load","action":"CRASH"}]`))
	for name, env := range map[string]map[string]string{
		"invalid Base64":          {"TEST_MODE": "true", "DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64": "not base64!"},
		"unknown failpoint":       {"TEST_MODE": "true", "DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64": bad},
		"bootstrap without TEST":  {"DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64": good},
		"bootstrap TEST false":    {"TEST_MODE": "false", "DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64": good},
		"invalid TEST_MODE":       {"TEST_MODE": "yes"},
		"invalid memtable":        {"MEMTABLE_MAX_BYTES": "1MiB"},
		"zero memtable":           {"MEMTABLE_MAX_BYTES": "0"},
		"empty memtable":          {"MEMTABLE_MAX_BYTES": ""},
		"memtable with bootstrap": {"TEST_MODE": "true", "MEMTABLE_MAX_BYTES": "-1", "DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64": good},
	} {
		t.Run(name, func(t *testing.T) {
			var opened atomic.Bool
			r := startServe(t, env, func(context.Context, EngineConfig) (Engine, error) {
				opened.Store(true)
				return nil, errEngineUnavailable
			}, false)
			if code := r.exit(); code != 2 {
				t.Fatalf("exit %d, want 2", code)
			}
			if opened.Load() || r.listens.Load() != 0 {
				t.Fatalf("opened=%v listens=%d after a configuration error", opened.Load(), r.listens.Load())
			}
			e := r.stdout.event(t, "serve.config.invalid")
			if e == nil || e["level"] != "ERROR" || e["code"] != "INVALID_CONFIGURATION" {
				t.Fatalf("serve.config.invalid = %v; stdout %s", e, r.stdout.String())
			}
			if r.stderr.String() == "" {
				t.Fatal("no diagnostic on stderr")
			}
		})
	}
}

func TestServeUsageErrors(t *testing.T) {
	for name, args := range map[string][]string{
		"no flags":       nil,
		"missing config": {"--node-id=a", "--data-dir=/d"},
		"bad config":     {"--node-id=a", "--data-dir=/d", "--config=" + filepath.Join(t.TempDir(), "absent.json")},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr lockedBuffer
			deps := serveDeps{
				lookupEnv: func(string) (string, bool) { return "", false },
				openEngine: func(context.Context, EngineConfig) (Engine, error) {
					t.Error("engine opened")
					return nil, errEngineUnavailable
				},
				listen: func(string, string) (net.Listener, error) {
					t.Error("listened")
					return nil, errors.New("no")
				},
			}
			if code := serve(context.Background(), args, &stdout, &stderr, deps); code != 2 {
				t.Fatalf("exit %d, want 2", code)
			}
		})
	}
}

func TestServeExitsOneWhenAPortIsTaken(t *testing.T) {
	var stdout, stderr lockedBuffer
	opened := false
	deps := serveDeps{
		lookupEnv: func(string) (string, bool) { return "", false },
		openEngine: func(context.Context, EngineConfig) (Engine, error) {
			opened = true
			return nil, errEngineUnavailable
		},
		listen: func(string, address string) (net.Listener, error) {
			return nil, fmt.Errorf("listen %s: address already in use", address)
		},
		shutdownTimeout: time.Second,
	}
	config := writeConfig(t, `{"standalone":{"publicPort":18080,"adminPort":18082}}`)
	t.Cleanup(func() {
		failpoint.SetDefault(nil)
		fsio.SetHook(nil)
	})
	code := serve(context.Background(), []string{"--node-id=a", "--data-dir=/d", "--config=" + config}, &stdout, &stderr, deps)
	if code != 1 || opened {
		t.Fatalf("exit %d opened %v, want 1 and no engine", code, opened)
	}
	if e := stdout.event(t, "http.listen.failed"); e == nil {
		t.Fatalf("no http.listen.failed in %s", stdout.String())
	}
}

func TestServerErrorLogBecomesOneEvent(t *testing.T) {
	var buf lockedBuffer
	w := serverErrorWriter{log: newLogger(&buf, "n", slog.LevelInfo), port: "public"}
	w.Write([]byte("http: Accept error: too many open files; retrying in 5ms\n"))
	e := buf.event(t, "http.server.error")
	if e == nil || e["port"] != "public" || e["error"] != "http: Accept error: too many open files; retrying in 5ms" {
		t.Fatalf("event %v", e)
	}
}
