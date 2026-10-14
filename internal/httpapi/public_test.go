package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"dlsm/internal/failpoint"
)

// fakeStore is an in-memory Store for handler tests. It is not a model of
// the engine: it only records calls and answers what a test configures.
type fakeStore struct {
	mu        sync.Mutex
	lifecycle string
	data      map[string][]byte
	calls     []string
	// before runs at the start of every data call; a non-nil error is
	// returned from that call.
	before func(ctx context.Context, op string) error
	// lastCtx is the context of the most recent data call.
	lastCtx context.Context
}

func newFakeStore() *fakeStore {
	return &fakeStore{lifecycle: LifecycleReady, data: map[string][]byte{}}
}

func (s *fakeStore) Lifecycle() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lifecycle
}

func (s *fakeStore) enter(ctx context.Context, op, key string) error {
	s.mu.Lock()
	s.calls = append(s.calls, op+" "+key)
	s.lastCtx = ctx
	before := s.before
	s.mu.Unlock()
	if before != nil {
		return before(ctx, op)
	}
	return nil
}

func (s *fakeStore) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *fakeStore) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := s.enter(ctx, "GET", string(key)); err != nil {
		return nil, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[string(key)]
	return v, ok, nil
}

func (s *fakeStore) Put(ctx context.Context, key, value []byte) error {
	if err := s.enter(ctx, "PUT", string(key)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[string(key)] = append(make([]byte, 0, len(value)), value...)
	return nil
}

func (s *fakeStore) Delete(ctx context.Context, key []byte) error {
	if err := s.enter(ctx, "DELETE", string(key)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, string(key))
	return nil
}

func (s *fakeStore) Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error {
	if err := s.enter(ctx, "SCAN", string(start)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		if k >= string(start) && k < string(end) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for i, k := range keys {
		if i == limit {
			break
		}
		emit([]byte(k), s.data[k])
	}
	return nil
}

// ioErr and notReadyErr stand for engine error types that implement the
// behavioural interfaces of store.go.
type ioErr struct{}

func (ioErr) Error() string   { return "write /var/lib/dlsm/lsm/wal/wal-1.log: no space" }
func (ioErr) StorageIO() bool { return true }

type notReadyErr struct{}

func (notReadyErr) Error() string  { return "engine is FAILED" }
func (notReadyErr) NotReady() bool { return true }

// ioFailedErr is an engine error that carries both behaviours: the request
// hit an I/O failure that also moved the engine to FAILED. The request that
// hit it must see 500 STORAGE_IO (CLAUDE.md §10-I13).
type ioFailedErr struct{}

func (ioFailedErr) Error() string   { return "sync /var/lib/dlsm/lsm/wal/wal-1.log: input/output error" }
func (ioFailedErr) StorageIO() bool { return true }
func (ioFailedErr) NotReady() bool  { return true }

type harness struct {
	t     *testing.T
	store *fakeStore
	h     http.Handler
	logs  *bytes.Buffer
}

// newTestLogger mirrors the production convention: the slog message is the
// stable event name and is written under the "event" key. A record that also
// carries an "event" attribute would produce a duplicate key, so the test
// fails at cleanup if any record has one.
func newTestLogger(t *testing.T, logs *bytes.Buffer) *slog.Logger {
	t.Helper()
	var mu sync.Mutex
	var dup []string
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		if len(dup) > 0 {
			t.Errorf("log records carry an \"event\" attribute (the message is the event): %v", dup)
		}
	})
	return slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case "event":
				mu.Lock()
				dup = append(dup, a.Value.String())
				mu.Unlock()
			case slog.MessageKey:
				a.Key = "event"
			}
			return a
		},
	}))
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	store := newFakeStore()
	logs := &bytes.Buffer{}
	logger := newTestLogger(t, logs)
	return &harness{t: t, store: store, logs: logs, h: NewPublic(PublicConfig{Store: store, Logger: logger})}
}

type response struct {
	status int
	header http.Header
	raw    []byte
	body   map[string]json.RawMessage
}

func (r response) str(field string) string {
	var s string
	if err := json.Unmarshal(r.body[field], &s); err != nil {
		return "<" + string(r.body[field]) + ">"
	}
	return s
}

const goodID = "test-0"

// do sends one request with X-Request-Id goodID unless headers override it
// (a nil value removes the header) and checks what every public response
// must carry.
func (h *harness) do(method, target, body string, headers map[string]*string) response {
	h.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rd)
	req.Header.Set("X-Request-Id", goodID)
	for k, v := range headers {
		if v == nil {
			req.Header.Del(k)
		} else {
			req.Header.Set(k, *v)
		}
	}
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, req)
	return checkEnvelope(h.t, rec.Code, rec.Header(), rec.Body.Bytes())
}

func checkEnvelope(t *testing.T, status int, header http.Header, raw []byte) response {
	t.Helper()
	r := response{status: status, header: header, raw: raw}
	if ct := header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, body %s", ct, raw)
	}
	if cc := header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q", cc)
	}
	if err := json.Unmarshal(raw, &r.body); err != nil {
		t.Fatalf("body is not a JSON object: %v: %s", err, raw)
	}
	for _, f := range []string{"partitionId", "epoch"} {
		if string(r.body[f]) != "0" {
			t.Fatalf("%s = %s, want 0: %s", f, r.body[f], raw)
		}
	}
	if r.str("requestId") == "" {
		t.Fatalf("requestId missing: %s", raw)
	}
	if header.Get("X-Request-Id") != r.str("requestId") {
		t.Fatalf("X-Request-Id header %q != body requestId %q", header.Get("X-Request-Id"), r.str("requestId"))
	}
	switch r.str("status") {
	case "OK":
		if status != http.StatusOK {
			t.Fatalf("status OK with HTTP %d", status)
		}
	case "ERROR":
		for _, f := range []string{"code", "message", "retryable"} {
			if _, ok := r.body[f]; !ok {
				t.Fatalf("error envelope without %s: %s", f, raw)
			}
		}
	default:
		t.Fatalf("status field = %s", r.body["status"])
	}
	return r
}

func (r response) wantError(t *testing.T, status int, code string) {
	t.Helper()
	if r.status != status || r.str("status") != "ERROR" || r.str("code") != code {
		t.Fatalf("got HTTP %d %s, want %d %s: %s", r.status, r.str("code"), status, code, r.raw)
	}
}

func (r response) wantRetryable(t *testing.T, want bool) {
	t.Helper()
	if got := string(r.body["retryable"]); got != map[bool]string{true: "true", false: "false"}[want] {
		t.Fatalf("retryable = %s, want %v", got, want)
	}
}

func ptr(s string) *string { return &s }

func putBody(value []byte) string {
	return `{"value":"` + base64.StdEncoding.EncodeToString(value) + `"}`
}

func TestDotKeysReachHandler(t *testing.T) {
	h := newHarness(t)
	for _, key := range []string{".", ".."} {
		if r := h.do("PUT", "/v1/kv/"+key, putBody([]byte{0, 0xff}), nil); r.status != 200 {
			t.Fatalf("PUT %q: %d %s", key, r.status, r.raw)
		}
		r := h.do("GET", "/v1/kv/"+key, "", nil)
		if r.status != 200 || r.str("key") != key || r.str("value") != "AP8=" {
			t.Fatalf("GET %q: %d %s", key, r.status, r.raw)
		}
		if r := h.do("DELETE", "/v1/kv/"+key, "", nil); r.status != 200 {
			t.Fatalf("DELETE %q: %d %s", key, r.status, r.raw)
		}
		h.do("GET", "/v1/kv/"+key, "", nil).wantError(t, 404, "NOT_FOUND")
	}
	want := []string{"PUT .", "GET .", "DELETE .", "GET .", "PUT ..", "GET ..", "DELETE ..", "GET .."}
	if !slices.Equal(h.store.calls, want) {
		t.Fatalf("calls = %q, want %q", h.store.calls, want)
	}
}

// TestDotKeysOverRealServer checks that net/http itself does not clean or
// redirect "." and ".." before the handler (CLAUDE.md §10-I1).
func TestDotKeysOverRealServer(t *testing.T) {
	h := newHarness(t)
	srv := httptest.NewServer(h.h)
	defer srv.Close()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, key := range []string{".", ".."} {
		for _, method := range []string{"PUT", "GET", "DELETE"} {
			var body io.Reader
			if method == "PUT" {
				body = strings.NewReader(`{"value":"QQ=="}`)
			}
			req, err := http.NewRequest(method, srv.URL+"/v1/kv/"+key, body)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Request-Id", goodID)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			r := checkEnvelope(t, resp.StatusCode, resp.Header, raw)
			if method != "GET" && r.status != 200 {
				t.Fatalf("%s %q: %d %s", method, key, r.status, raw)
			}
			if method == "GET" && r.str("key") != key {
				t.Fatalf("GET %q: %d %s", key, r.status, raw)
			}
		}
	}
}

func TestPutValueSize(t *testing.T) {
	h := newHarness(t)
	max := bytes.Repeat([]byte{0xa5}, 262144)
	if r := h.do("PUT", "/v1/kv/big", putBody(max), nil); r.status != 200 {
		t.Fatalf("262144 bytes: %d %s", r.status, r.raw)
	}
	if !bytes.Equal(h.store.data["big"], max) {
		t.Fatal("stored value differs")
	}
	calls := h.store.callCount()
	h.do("PUT", "/v1/kv/big", putBody(append(max, 1)), nil).wantError(t, 400, "VALUE_TOO_LARGE")
	// A body over the 512 KiB limit is VALUE_TOO_LARGE, never 413.
	h.do("PUT", "/v1/kv/big", `{"value":"`+strings.Repeat("A", 600<<10)+`"}`, nil).wantError(t, 400, "VALUE_TOO_LARGE")
	if h.store.callCount() != calls {
		t.Fatal("store called for a rejected PUT")
	}
}

func TestPutBodyValidation(t *testing.T) {
	cases := map[string]string{
		"newline in base64":      `{"value":"QUFB\nQUFB"}`,
		"carriage return":        `{"value":"QUFB\rQUFB"}`,
		"not base64":             `{"value":"***"}`,
		"missing padding":        `{"value":"QQ"}`,
		"non-canonical bits":     `{"value":"QR=="}`,
		"url alphabet":           `{"value":"-_8="}`,
		"value null":             `{"value":null}`,
		"value missing":          `{"other":"QQ=="}`,
		"value not a string":     `{"value":5}`,
		"value in other case":    `{"Value":"QQ=="}`,
		"value in upper case":    `{"VALUE":"QQ=="}`,
		"body null":              `null`,
		"body array":             `["QQ=="]`,
		"body empty":             ``,
		"body not json":          `value=QQ==`,
		"trailing object":        `{"value":"QQ=="} {}`,
		"trailing garbage":       `{"value":"QQ=="}x`,
		"truncated object":       `{"value":"QQ=="`,
		"value with leading spc": `{"value":" QQ=="}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			r := h.do("PUT", "/v1/kv/k", body, nil)
			r.wantError(t, 400, "INVALID_REQUEST")
			r.wantRetryable(t, false)
			if h.store.callCount() != 0 {
				t.Fatal("store called for an invalid PUT")
			}
		})
	}
}

func TestEmptyValueRoundTrip(t *testing.T) {
	h := newHarness(t)
	// Unknown fields are ignored (PI §17.4).
	if r := h.do("PUT", "/v1/kv/empty", `{"value":"","extra":1}`, nil); r.status != 200 {
		t.Fatalf("PUT empty: %d %s", r.status, r.raw)
	}
	r := h.do("GET", "/v1/kv/empty", "", nil)
	if r.status != 200 || string(r.body["value"]) != `""` {
		t.Fatalf("GET empty: %d %s", r.status, r.raw)
	}
	h.do("GET", "/v1/kv/absent", "", nil).wantError(t, 404, "NOT_FOUND")
}

func TestDeleteAbsentKeyIsMutation(t *testing.T) {
	h := newHarness(t)
	if r := h.do("DELETE", "/v1/kv/never", "", nil); r.status != 200 || r.str("status") != "OK" {
		t.Fatalf("DELETE absent: %d %s", r.status, r.raw)
	}
	if !slices.Equal(h.store.calls, []string{"DELETE never"}) {
		t.Fatalf("calls = %q", h.store.calls)
	}
}

func TestKeyValidation(t *testing.T) {
	ok128 := strings.Repeat("k", 128)
	h := newHarness(t)
	if r := h.do("PUT", "/v1/kv/"+ok128, `{"value":"QQ=="}`, nil); r.status != 200 {
		t.Fatalf("128-byte key: %d %s", r.status, r.raw)
	}
	if r := h.do("GET", "/v1/kv/A-z_0.9~", "", nil); r.status != 404 {
		t.Fatalf("all key classes: %d %s", r.status, r.raw)
	}
	for _, target := range []string{
		"/v1/kv/",
		"/v1/kv/" + ok128 + "k",
		"/v1/kv/a%2Fb",
		"/v1/kv/a/b",
		"/v1/kv/a%20b",
		"/v1/kv/a+b",
		"/v1/kv/%C3%A9",
		"/v1/kv/a%00",
	} {
		for _, method := range []string{"GET", "PUT", "DELETE"} {
			h := newHarness(t)
			r := h.do(method, target, `{"value":"QQ=="}`, nil)
			r.wantError(t, 400, "INVALID_REQUEST")
			if h.store.callCount() != 0 {
				t.Fatalf("%s %s reached the store", method, target)
			}
		}
	}
}

func TestScan(t *testing.T) {
	h := newHarness(t)
	r := h.do("GET", "/v1/scan?start=a&end=z&limit=10", "", nil)
	if r.status != 200 || string(r.body["items"]) != "[]" || string(r.body["count"]) != "0" {
		t.Fatalf("empty scan: %d %s", r.status, r.raw)
	}
	if got := string(r.body["observedPartitions"]); got != `[{"partitionId":0,"epoch":0}]` {
		t.Fatalf("observedPartitions = %s", got)
	}
	h.store.data["b"] = []byte{}
	h.store.data["c"] = []byte{0, 1, 2}
	h.store.data["d"] = []byte("x")
	h.store.data["z"] = []byte("end is excluded")
	r = h.do("GET", "/v1/scan?start=a&end=z&limit=2", "", nil)
	if got := string(r.body["items"]); got != `[{"key":"b","value":""},{"key":"c","value":"AAEC"}]` {
		t.Fatalf("items = %s", got)
	}
	if string(r.body["count"]) != "2" {
		t.Fatalf("count = %s", r.body["count"])
	}
	if r := h.do("GET", "/v1/scan?limit=1000&end=%2E%2E&start=%2E", "", nil); r.status != 200 {
		t.Fatalf("dot bounds, limit 1000: %d %s", r.status, r.raw)
	}
}

func TestScanValidation(t *testing.T) {
	for _, q := range []string{
		"start=a&end=a&limit=1",
		"start=b&end=a&limit=1",
		"start=a&end=b&limit=0",
		"start=a&end=b&limit=1001",
		"start=a&end=b&limit=abc",
		"start=a&end=b&limit=",
		"start=a&end=b&limit=1.5",
		"start=a&end=b&limit=+5",
		"start=a&end=b&limit=-1",
		"start=a&end=b&limit=99999999999999999999",
		"start=a&end=b",
		"end=b&limit=1",
		"start=a&limit=1",
		"start=&end=b&limit=1",
		"start=a&end=&limit=1",
		"start=a%2Fb&end=c&limit=1",
		"start=a&end=b&limit=1&limit=2",
		"start=a&start=a&end=b&limit=1",
		"start=a&end=b&limit=1;x",
		"start=" + strings.Repeat("a", 129) + "&end=b&limit=1",
	} {
		h := newHarness(t)
		r := h.do("GET", "/v1/scan?"+q, "", nil)
		if r.status != 400 || r.str("code") != "INVALID_REQUEST" {
			t.Fatalf("%s: %d %s", q, r.status, r.raw)
		}
		if h.store.callCount() != 0 {
			t.Fatalf("%s reached the store", q)
		}
	}
}

func TestUnknownRouteOrMethod(t *testing.T) {
	for _, c := range []struct{ method, target string }{
		{"GET", "/"},
		{"GET", "/v1/kv"},
		{"GET", "/v1/kvx/a"},
		{"GET", "/v1/scan/"},
		{"GET", "/v1/scanx?start=a&end=b&limit=1"},
		{"GET", "/admin/v1/status"},
		{"POST", "/v1/kv/a"},
		{"PATCH", "/v1/kv/a"},
		{"HEAD", "/v1/kv/a"},
		{"OPTIONS", "/v1/kv/a"},
		{"POST", "/v1/scan?start=a&end=b&limit=1"},
		{"PUT", "/v1/scan?start=a&end=b&limit=1"},
	} {
		h := newHarness(t)
		h.do(c.method, c.target, `{"value":"QQ=="}`, nil).wantError(t, 400, "INVALID_REQUEST")
		if h.store.callCount() != 0 {
			t.Fatalf("%s %s reached the store", c.method, c.target)
		}
	}
}

func TestRequestIDHeader(t *testing.T) {
	ok64 := strings.Repeat("a", 64)
	h := newHarness(t)
	if r := h.do("GET", "/v1/kv/k", "", map[string]*string{"X-Request-Id": ptr(ok64)}); r.str("requestId") != ok64 {
		t.Fatalf("64-char id: %s", r.raw)
	}
	if r := h.do("GET", "/v1/kv/k", "", map[string]*string{"X-Request-Id": ptr("A.z_0:9-")}); r.str("requestId") != "A.z_0:9-" {
		t.Fatalf("all id classes: %s", r.raw)
	}
	bad := []*string{nil, ptr(""), ptr(ok64 + "a"), ptr("a b"), ptr("a/b"), ptr("é"), ptr("a~b")}
	for _, id := range bad {
		for _, c := range []struct{ method, target string }{
			{"PUT", "/v1/kv/k"}, {"GET", "/v1/kv/k"}, {"DELETE", "/v1/kv/k"}, {"GET", "/v1/scan?start=a&end=b&limit=1"},
		} {
			h := newHarness(t)
			r := h.do(c.method, c.target, `{"value":"QQ=="}`, map[string]*string{"X-Request-Id": id})
			r.wantError(t, 400, "INVALID_REQUEST")
			if id != nil && r.str("requestId") == *id {
				t.Fatalf("invalid id %q echoed back", *id)
			}
			if !strings.HasPrefix(r.str("requestId"), "srv-") {
				t.Fatalf("server-assigned requestId = %q", r.str("requestId"))
			}
			if h.store.callCount() != 0 {
				t.Fatalf("invalid id %v reached the store", id)
			}
		}
	}
	// Two X-Request-Id headers are ambiguous and rejected.
	req := httptest.NewRequest("GET", "/v1/kv/k", nil)
	req.Header.Add("X-Request-Id", "a")
	req.Header.Add("X-Request-Id", "b")
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, req)
	checkEnvelope(t, rec.Code, rec.Header(), rec.Body.Bytes()).wantError(t, 400, "INVALID_REQUEST")
}

func TestServerAssignedIDsAreDistinct(t *testing.T) {
	h := newHarness(t)
	a := h.do("GET", "/v1/kv/k", "", map[string]*string{"X-Request-Id": nil}).str("requestId")
	b := h.do("GET", "/v1/kv/k", "", map[string]*string{"X-Request-Id": nil}).str("requestId")
	if a == b {
		t.Fatalf("server-assigned ids repeat: %q", a)
	}
}

// Server IDs must not repeat across restarts or across ports: each process
// has one generator with a random per-process prefix, shared by both
// handlers.
func TestServerAssignedIDsUniqueAcrossProcessesAndPorts(t *testing.T) {
	// Two generators stand for two processes (a restart). Their counters
	// both start at 1, so only the per-process prefix keeps them apart.
	p1, p2 := NewRequestIDs(), NewRequestIDs()
	a, b := p1.assign(), p2.assign()
	if a == b {
		t.Fatalf("two processes assigned the same first id %q", a)
	}
	for _, id := range []string{a, b} {
		if !failpoint.ValidRequestID(id) || !strings.HasPrefix(id, "srv-") {
			t.Fatalf("server id %q is not a valid X-Request-Id", id)
		}
	}
	// A new public handler without a generator (a restart) starts its own,
	// yet must not reuse the previous process's ids.
	r1 := newHarness(t).do("GET", "/v1/kv/k", "", map[string]*string{"X-Request-Id": nil}).str("requestId")
	r2 := newHarness(t).do("GET", "/v1/kv/k", "", map[string]*string{"X-Request-Id": nil}).str("requestId")
	if r1 == r2 {
		t.Fatalf("two handler instances assigned the same id %q", r1)
	}
	// Two handlers sharing one generator (ports 8080 and 8082 in one
	// process) never hand out the same id.
	shared := NewRequestIDs()
	h1 := NewPublic(PublicConfig{Store: newFakeStore(), RequestIDs: shared})
	h2 := NewPublic(PublicConfig{Store: newFakeStore(), RequestIDs: shared})
	seen := map[string]bool{}
	for i := 0; i < 4; i++ {
		for _, h := range []http.Handler{h1, h2} {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/kv/k", nil))
			id := checkEnvelope(t, rec.Code, rec.Header(), rec.Body.Bytes()).str("requestId")
			if seen[id] || !failpoint.ValidRequestID(id) {
				t.Fatalf("shared generator gave repeated or invalid id %q", id)
			}
			seen[id] = true
		}
	}
}

func TestTimeoutHeader(t *testing.T) {
	for _, v := range []string{"", "99", "10001", "abc", "+500", "-1", "5000ms", "1e3", " 500", "99999999999999999999"} {
		h := newHarness(t)
		r := h.do("PUT", "/v1/kv/k", `{"value":"QQ=="}`, map[string]*string{"X-Request-Timeout-Ms": ptr(v)})
		r.wantError(t, 400, "INVALID_REQUEST")
		if r.str("requestId") != goodID {
			t.Fatalf("valid X-Request-Id not echoed on a timeout error: %s", r.raw)
		}
		if h.store.callCount() != 0 {
			t.Fatalf("timeout %q reached the store", v)
		}
	}
	for _, c := range []struct {
		header *string
		want   time.Duration
	}{{nil, 5000 * time.Millisecond}, {ptr("100"), 100 * time.Millisecond}, {ptr("10000"), 10000 * time.Millisecond}} {
		h := newHarness(t)
		start := time.Now()
		hdr := map[string]*string{}
		if c.header != nil {
			hdr["X-Request-Timeout-Ms"] = c.header
		}
		if r := h.do("GET", "/v1/kv/k", "", hdr); r.status != 404 {
			t.Fatalf("timeout %v: %d %s", c.want, r.status, r.raw)
		}
		deadline, ok := h.store.lastCtx.Deadline()
		if !ok {
			t.Fatal("store context has no deadline")
		}
		if d := deadline.Sub(start); d < c.want || d > c.want+time.Second {
			t.Fatalf("deadline %v after start, want about %v", d, c.want)
		}
	}
}

func TestDeadlineExceeded(t *testing.T) {
	h := newHarness(t)
	h.store.before = func(ctx context.Context, op string) error {
		<-ctx.Done()
		return ctx.Err()
	}
	r := h.do("PUT", "/v1/kv/k", `{"value":"QQ=="}`, map[string]*string{"X-Request-Timeout-Ms": ptr("100")})
	r.wantError(t, 504, "DEADLINE_EXCEEDED")
	r.wantRetryable(t, true)
}

// slowBody delivers its content only after wait, like a client that sends
// the body slowly. The wait is the stimulus, not the proof: the proof is
// that the budget spent on reading the body is not granted again.
type slowBody struct {
	wait <-chan time.Time
	r    io.Reader
}

func (b *slowBody) Read(p []byte) (int, error) {
	if b.wait != nil {
		<-b.wait
		b.wait = nil
	}
	return b.r.Read(p)
}

// TestDeadlineStartsAtReceipt checks that the X-Request-Timeout-Ms budget
// is measured from receipt, so time spent reading the body counts (PI
// §17.3), and that an exhausted budget never reaches the engine.
func TestDeadlineStartsAtReceipt(t *testing.T) {
	h := newHarness(t)
	body := &slowBody{wait: time.After(300 * time.Millisecond), r: strings.NewReader(`{"value":"QQ=="}`)}
	req := httptest.NewRequest("PUT", "/v1/kv/k", body)
	req.Header.Set("X-Request-Id", goodID)
	req.Header.Set("X-Request-Timeout-Ms", "100")
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, req)
	r := checkEnvelope(t, rec.Code, rec.Header(), rec.Body.Bytes())
	r.wantError(t, 504, "DEADLINE_EXCEEDED")
	if h.store.callCount() != 0 {
		t.Fatal("store called after the budget was spent")
	}
}

func TestLifecycleNotReady(t *testing.T) {
	for _, c := range []struct {
		lifecycle string
		retryable bool
	}{{LifecycleRecovering, true}, {LifecycleFailed, false}, {"SOMETHING_ELSE", false}} {
		h := newHarness(t)
		h.store.lifecycle = c.lifecycle
		for _, req := range []struct{ method, target string }{
			{"PUT", "/v1/kv/k"}, {"GET", "/v1/kv/k"}, {"DELETE", "/v1/kv/k"}, {"GET", "/v1/scan?start=a&end=b&limit=1"},
		} {
			r := h.do(req.method, req.target, `{"value":"QQ=="}`, nil)
			r.wantError(t, 503, "NODE_NOT_READY")
			r.wantRetryable(t, c.retryable)
		}
		if h.store.callCount() != 0 {
			t.Fatalf("%s: store called", c.lifecycle)
		}
	}
}

func TestEngineErrorClassification(t *testing.T) {
	pathErr := &fs.PathError{Op: "sync", Path: "/var/lib/dlsm/lsm/wal/wal-00000000000000000001.log", Err: errors.New("input/output error")}
	cases := []struct {
		name      string
		err       error
		status    int
		code      string
		retryable bool
	}{
		{"storage io", ioErr{}, 500, "STORAGE_IO", false},
		{"wrapped storage io", errors.Join(errors.New("put"), ioErr{}), 500, "STORAGE_IO", false},
		{"raw path error", pathErr, 500, "STORAGE_IO", false},
		{"not ready", notReadyErr{}, 503, "NODE_NOT_READY", false},
		{"storage io and not ready", ioFailedErr{}, 500, "STORAGE_IO", false},
		{"joined not ready and storage io", errors.Join(notReadyErr{}, ioErr{}), 500, "STORAGE_IO", false},
		{"deadline", context.DeadlineExceeded, 504, "DEADLINE_EXCEEDED", true},
		{"other", errors.New("boom at /var/lib/dlsm/x"), 500, "INTERNAL_ERROR", false},
	}
	for _, c := range cases {
		for _, req := range []struct{ method, target string }{
			{"PUT", "/v1/kv/k"}, {"GET", "/v1/kv/k"}, {"DELETE", "/v1/kv/k"}, {"GET", "/v1/scan?start=a&end=b&limit=1"},
		} {
			h := newHarness(t)
			h.store.data["k"] = []byte("v")
			h.store.before = func(context.Context, string) error { return c.err }
			r := h.do(req.method, req.target, `{"value":"QQ=="}`, nil)
			r.wantError(t, c.status, c.code)
			r.wantRetryable(t, c.retryable)
			if bytes.Contains(r.raw, []byte("/var/lib")) || bytes.Contains(r.raw, []byte(`"items"`)) {
				t.Fatalf("%s %s: response leaks error text or partial items: %s", c.name, req.method, r.raw)
			}
		}
	}
}

func TestPanicBecomesJSON(t *testing.T) {
	h := newHarness(t)
	h.store.before = func(context.Context, string) error { panic("bug at /var/lib/dlsm/lsm") }
	r := h.do("GET", "/v1/kv/k", "", nil)
	r.wantError(t, 500, "INTERNAL_ERROR")
	if r.str("requestId") != goodID {
		t.Fatalf("requestId lost after panic: %s", r.raw)
	}
	if bytes.Contains(r.raw, []byte("/var/lib")) || bytes.Contains(r.raw, []byte("goroutine")) {
		t.Fatalf("panic details leak into response: %s", r.raw)
	}
	if !strings.Contains(h.logs.String(), `"event":"http.panic"`) {
		t.Fatalf("panic not logged: %s", h.logs.String())
	}
}

func TestLogsWithoutValues(t *testing.T) {
	h := newHarness(t)
	value := base64.StdEncoding.EncodeToString([]byte("secret-value-bytes"))
	h.do("PUT", "/v1/kv/k", `{"value":"`+value+`"}`, nil)
	h.do("GET", "/v1/kv/k", "", nil)
	h.do("GET", "/v1/kv/missing", "", nil)
	if strings.Contains(h.logs.String(), value) || strings.Contains(h.logs.String(), "secret-value-bytes") {
		t.Fatalf("value in logs: %s", h.logs.String())
	}
	lines := strings.Split(strings.TrimSpace(h.logs.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("want one log line per request, got %d: %s", len(lines), h.logs.String())
	}
	var last map[string]any
	if err := json.Unmarshal([]byte(lines[2]), &last); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]any{
		"event": "http.request", "requestId": goodID, "partitionId": float64(0), "epoch": float64(0),
		"operation": "GET", "httpStatus": float64(404), "code": "NOT_FOUND",
	} {
		if last[k] != want {
			t.Fatalf("log %s = %v, want %v: %s", k, last[k], want, lines[2])
		}
	}
}

func TestWithRequestEnrichesContext(t *testing.T) {
	type ctxKey struct{}
	store := newFakeStore()
	var gotID string
	h := NewPublic(PublicConfig{
		Store: store,
		WithRequest: func(ctx context.Context, requestID string, partitionID int64) context.Context {
			gotID = requestID
			return context.WithValue(ctx, ctxKey{}, partitionID)
		},
	})
	req := httptest.NewRequest("PUT", "/v1/kv/k", strings.NewReader(`{"value":"QQ=="}`))
	req.Header.Set("X-Request-Id", "CP1-API-001.12345.0")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || gotID != "CP1-API-001.12345.0" {
		t.Fatalf("code %d, WithRequest saw %q", rec.Code, gotID)
	}
	if p, ok := store.lastCtx.Value(ctxKey{}).(int64); !ok || p != 0 {
		t.Fatal("store context was not enriched")
	}
}
