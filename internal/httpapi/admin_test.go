package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/stats"
)

// fakeEngine is a StatusSource and Maintenance for admin handler tests. It
// only answers what a test configures; it is not a model of the engine.
type fakeEngine struct {
	mu        sync.Mutex
	lifecycle string
	snap      StatusSnapshot
	flush     func(ctx context.Context) (FlushResult, error)
	compact   func(ctx context.Context) (CompactResult, error)
	calls     int
}

func newFakeEngine() *fakeEngine {
	return &fakeEngine{lifecycle: LifecycleReady}
}

func (e *fakeEngine) setLifecycle(lc string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lifecycle = lc
}

func (e *fakeEngine) Lifecycle() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lifecycle
}

func (e *fakeEngine) Status() StatusSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.snap
	s.Storage.Lifecycle = e.lifecycle
	return s
}

func (e *fakeEngine) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (e *fakeEngine) Flush(ctx context.Context) (FlushResult, error) {
	e.mu.Lock()
	e.calls++
	f := e.flush
	e.mu.Unlock()
	if f == nil {
		return FlushResult{}, nil
	}
	return f(ctx)
}

func (e *fakeEngine) Compact(ctx context.Context) (CompactResult, error) {
	e.mu.Lock()
	e.calls++
	f := e.compact
	e.mu.Unlock()
	if f == nil {
		return CompactResult{}, nil
	}
	return f(ctx)
}

type adminHarness struct {
	t      *testing.T
	engine *fakeEngine
	fp     *failpoint.Registry
	stats  *stats.Counters
	h      http.Handler
	logs   *bytes.Buffer
}

func newAdminHarness(t *testing.T, testMode bool) *adminHarness {
	t.Helper()
	engine := newFakeEngine()
	return newAdminHarnessWith(t, testMode, engine, engine)
}

func newAdminHarnessWith(t *testing.T, testMode bool, src StatusSource, m Maintenance) *adminHarness {
	t.Helper()
	logs := &bytes.Buffer{}
	logger := newTestLogger(t, logs)
	fp := failpoint.New(failpoint.Options{TestMode: testMode, Logger: logger, Exit: func(int) {}})
	counters := stats.New()
	h := &adminHarness{t: t, fp: fp, stats: counters, logs: logs}
	if e, ok := src.(*fakeEngine); ok {
		h.engine = e
	}
	h.h = NewAdmin(AdminConfig{
		Status: src, Maintenance: m, Stats: counters, TestMode: testMode, Failpoints: fp, Logger: logger,
	})
	return h
}

type adminResponse struct {
	status int
	header http.Header
	raw    []byte
	body   map[string]json.RawMessage
}

func (r adminResponse) str(field string) string {
	var s string
	if err := json.Unmarshal(r.body[field], &s); err != nil {
		return "<" + string(r.body[field]) + ">"
	}
	return s
}

// do sends one admin request without X-Request-Id unless headers set one
// and checks what every admin answer must carry: JSON, the X-Request-Id
// header, and the full error envelope on every error.
func (h *adminHarness) do(method, target, body string, headers map[string]string) adminResponse {
	h.t.Helper()
	return checkAdmin(h.t, serveAdmin(h.h, method, target, body, headers))
}

func serveAdmin(handler http.Handler, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	var rd *strings.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	var req *http.Request
	if rd != nil {
		req = httptest.NewRequest(method, target, rd)
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func checkAdmin(t *testing.T, rec *httptest.ResponseRecorder) adminResponse {
	t.Helper()
	r := adminResponse{status: rec.Code, header: rec.Header(), raw: rec.Body.Bytes()}
	if ct := r.header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, body %s", ct, r.raw)
	}
	if id := r.header.Get("X-Request-Id"); !failpoint.ValidRequestID(id) {
		t.Fatalf("X-Request-Id header %q is not a valid ID", id)
	}
	if err := json.Unmarshal(r.raw, &r.body); err != nil {
		t.Fatalf("body is not a JSON object: %v: %s", err, r.raw)
	}
	if r.status != http.StatusOK {
		if r.str("status") != "ERROR" {
			t.Fatalf("HTTP %d without status ERROR: %s", r.status, r.raw)
		}
		for _, f := range []string{"code", "message", "requestId", "retryable"} {
			if _, ok := r.body[f]; !ok {
				t.Fatalf("error envelope without %s: %s", f, r.raw)
			}
		}
		for _, f := range []string{"partitionId", "epoch"} {
			if string(r.body[f]) != "0" {
				t.Fatalf("%s = %s, want 0: %s", f, r.body[f], r.raw)
			}
		}
		if r.str("requestId") != r.header.Get("X-Request-Id") {
			t.Fatalf("requestId %q != header %q", r.str("requestId"), r.header.Get("X-Request-Id"))
		}
	}
	return r
}

func (r adminResponse) wantError(t *testing.T, status int, code string) {
	t.Helper()
	if r.status != status || r.str("code") != code {
		t.Fatalf("got HTTP %d %s, want %d %s: %s", r.status, r.str("code"), status, code, r.raw)
	}
}

func (r adminResponse) wantOK(t *testing.T) {
	t.Helper()
	if r.status != http.StatusOK {
		t.Fatalf("got HTTP %d: %s", r.status, r.raw)
	}
}

func (r adminResponse) wantRetryable(t *testing.T, want bool) {
	t.Helper()
	if got := string(r.body["retryable"]); got != map[bool]string{true: "true", false: "false"}[want] {
		t.Fatalf("retryable = %s, want %v: %s", got, want, r.raw)
	}
}

// keys returns the member names of a JSON object in document order.
func keys(t *testing.T, raw []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("not an object: %s", raw)
	}
	var out []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, tok.(string))
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func wantKeys(t *testing.T, what string, raw []byte, want ...string) {
	t.Helper()
	if got := keys(t, raw); !slices.Equal(got, want) {
		t.Fatalf("%s keys = %v, want %v", what, got, want)
	}
}

func wantJSON(t *testing.T, what string, raw json.RawMessage, want string) {
	t.Helper()
	if string(raw) != want {
		t.Fatalf("%s = %s, want %s", what, raw, want)
	}
}

func i64(v int64) *int64 { return &v }

func TestAdminHealth(t *testing.T) {
	for _, c := range []struct {
		lifecycle string
		ready     bool
		retryable bool
	}{
		{LifecycleRecovering, false, true},
		{LifecycleReady, true, false},
		{LifecycleFailed, false, false},
	} {
		h := newAdminHarness(t, true)
		h.engine.setLifecycle(c.lifecycle)
		// Health checks no header: an invalid request ID or timeout is
		// ignored, never a 400 (CLAUDE.md §10-I9).
		bad := map[string]string{"X-Request-Id": "bad id!", "X-Request-Timeout-Ms": "nope"}
		for _, hdr := range []map[string]string{nil, bad} {
			live := h.do("GET", "/health/live", "", hdr)
			live.wantOK(t)
			wantKeys(t, "live", live.raw, "protocolVersion", "status", "lifecycle")
			if live.str("lifecycle") != c.lifecycle || live.str("status") != "OK" {
				t.Fatalf("%s live: %s", c.lifecycle, live.raw)
			}
			ready := h.do("GET", "/health/ready", "", hdr)
			if c.ready {
				ready.wantOK(t)
				if ready.str("lifecycle") != LifecycleReady {
					t.Fatalf("ready: %s", ready.raw)
				}
			} else {
				ready.wantError(t, 503, "NODE_NOT_READY")
				ready.wantRetryable(t, c.retryable)
				if ready.str("lifecycle") != c.lifecycle {
					t.Fatalf("%s ready: %s", c.lifecycle, ready.raw)
				}
			}
			if ready.str("requestId") == "bad id!" || ready.header.Get("X-Request-Id") == "bad id!" {
				t.Fatal("an invalid X-Request-Id was echoed")
			}
		}
		h.do("POST", "/health/live", "", nil).wantError(t, 400, "INVALID_REQUEST")
		h.do("DELETE", "/health/ready", "", nil).wantError(t, 400, "INVALID_REQUEST")
	}
}

// storageStatusKeys is the order of §24.
var storageStatusKeys = []string{
	"protocolVersion", "nodeId", "lifecycle", "engineMode", "writeBackpressure", "backpressuredWriters",
	"lastFatalError", "nextSequence", "activeMemtable", "immutableMemtable", "walSegments", "manifest",
	"sstables", "maintenance", "stats",
}

var statsKeys = []string{
	"resetEpoch", "walAppendAttempts", "walAppendsCompleted", "walForceAttempts", "walForcesSucceeded",
	"walBytesWritten", "flushAttempts", "flushPublications", "compactionAttempts", "compactionPublications",
	"sstableDataBlocksRead", "sstableDataBytesRead", "bloomNegativeSkips", "bloomPositiveProbes",
	"rangeScanBlocksRead", "orphanFilesRemoved", "temporaryFilesRemoved", "walRecordsReplayed",
	"walTornTailsTruncated",
}

func TestAdminStorageStatusPendingEngine(t *testing.T) {
	pending := NewPendingEngine("standalone")
	h := newAdminHarnessWith(t, true, pending, pending)
	h.stats.Inc(stats.OrphanFilesRemoved)

	check := func(lifecycle string) adminResponse {
		t.Helper()
		r := h.do("GET", "/admin/v1/storage/status", "", nil)
		r.wantOK(t)
		wantKeys(t, "status", r.raw, storageStatusKeys...)
		wantJSON(t, "protocolVersion", r.body["protocolVersion"], "1")
		if r.str("nodeId") != "standalone" || r.str("lifecycle") != lifecycle || r.str("engineMode") != lifecycle {
			t.Fatalf("status: %s", r.raw)
		}
		wantJSON(t, "writeBackpressure", r.body["writeBackpressure"], "false")
		wantJSON(t, "backpressuredWriters", r.body["backpressuredWriters"], "0")
		wantJSON(t, "nextSequence", r.body["nextSequence"], "0")
		wantKeys(t, "activeMemtable", r.body["activeMemtable"],
			"generation", "walSegmentId", "entryCount", "logicalBytes", "minSequence", "maxSequence", "rotationRequired")
		wantJSON(t, "activeMemtable", r.body["activeMemtable"],
			`{"generation":0,"walSegmentId":0,"entryCount":0,"logicalBytes":0,"minSequence":null,"maxSequence":null,"rotationRequired":false}`)
		wantJSON(t, "immutableMemtable", r.body["immutableMemtable"], "null")
		wantJSON(t, "walSegments", r.body["walSegments"], "[]")
		wantJSON(t, "manifest", r.body["manifest"],
			`{"generation":0,"nextTableId":0,"flushedThroughSequence":0,"sstableCount":0}`)
		wantJSON(t, "sstables", r.body["sstables"], "[]")
		wantJSON(t, "maintenance", r.body["maintenance"],
			`{"operation":"NONE","phase":"IDLE","targetSequence":null,"inputTableIds":[],"autoCompactionQueued":false,"lastError":""}`)
		wantKeys(t, "stats", r.body["stats"], statsKeys...)
		var st stats.Snapshot
		if err := json.Unmarshal(r.body["stats"], &st); err != nil || st.OrphanFilesRemoved != 1 {
			t.Fatalf("stats = %s (%v)", r.body["stats"], err)
		}
		return r
	}

	r := check(LifecycleRecovering)
	wantJSON(t, "lastFatalError", r.body["lastFatalError"], "null")

	pending.Fail("MANIFEST_INVALID", "lsm/MANIFEST.json: missing field sstables")
	pending.Fail("OTHER", "ignored: FAILED is final")
	r = check(LifecycleFailed)
	wantJSON(t, "lastFatalError", r.body["lastFatalError"],
		`{"code":"MANIFEST_INVALID","message":"lsm/MANIFEST.json: missing field sstables"}`)

	// The pending engine refuses maintenance; the handler answers 503
	// before calling it.
	h.do("POST", "/admin/v1/storage/flush", "", nil).wantError(t, 503, "NODE_NOT_READY")
	if _, err := pending.Flush(context.Background()); classify(err) != classNotReady {
		t.Fatalf("PendingEngine.Flush error %v is not NODE_NOT_READY", err)
	}
	if _, err := pending.Compact(context.Background()); classify(err) != classNotReady {
		t.Fatalf("PendingEngine.Compact error %v is not NODE_NOT_READY", err)
	}
}

func TestAdminStorageStatusNormalizes(t *testing.T) {
	h := newAdminHarness(t, true)
	h.engine.snap = StatusSnapshot{Storage: StorageStatus{
		NodeID: "standalone", EngineMode: EngineModeServing, NextSequence: i64(48),
		ActiveMemtable: ActiveMemtableStatus{MemtableGeneration: 6, WALSegmentID: 6, EntryCount: 5,
			LogicalBytes: 211, MinSequence: i64(41), MaxSequence: i64(47)},
		ImmutableMemtable: &ImmutableMemtableStatus{MemtableGeneration: 5, EntryCount: 1, LogicalBytes: 40,
			MinSequence: 30, MaxSequence: 40, WALSegmentIDs: []int64{5, 3, 4}},
		WALSegments: []WALSegmentStatus{
			{SegmentID: 6, Role: WALRoleActive, MinSequence: i64(41), MaxSequence: i64(47), SizeBytes: 684},
			{SegmentID: 5, Role: WALRoleImmutable, SizeBytes: 24},
		},
		Manifest: ManifestStatus{ManifestGeneration: 8, NextTableID: 12, FlushedThroughSequence: 40, SSTableCount: 99},
		SSTables: []SSTableStatus{
			{TableID: 11, File: "sst-00000000000000000011.sst", MinKey: "alpha", MaxKey: "omega", MinSequence: 1, MaxSequence: 40, EntryCount: 31, SizeBytes: 28194},
			{TableID: 2, File: "sst-00000000000000000002.sst", MinKey: "a", MaxKey: "b", MinSequence: 1, MaxSequence: 2, EntryCount: 2, SizeBytes: 100},
		},
		Maintenance: MaintenanceStatus{Operation: MaintenanceCompaction, Phase: PhaseWriteOutput, InputTableIDs: []int64{11, 2}, AutoCompactionQueued: true, LastError: "flush: sync \"quoted\""},
	}}
	r := h.do("GET", "/admin/v1/storage/status", "", nil)
	r.wantOK(t)
	wantKeys(t, "status", r.raw, storageStatusKeys...)
	wantJSON(t, "immutableMemtable", r.body["immutableMemtable"],
		`{"generation":5,"entryCount":1,"logicalBytes":40,"minSequence":30,"maxSequence":40,"walSegmentIds":[3,4,5]}`)
	wantJSON(t, "manifest", r.body["manifest"],
		`{"generation":8,"nextTableId":12,"flushedThroughSequence":40,"sstableCount":2}`)
	wantJSON(t, "maintenance", r.body["maintenance"],
		`{"operation":"COMPACTION","phase":"WRITE_OUTPUT","targetSequence":null,"inputTableIds":[2,11],"autoCompactionQueued":true,"lastError":"flush: sync \"quoted\""}`)
	wantJSON(t, "walSegments", r.body["walSegments"],
		`[{"segmentId":5,"role":"IMMUTABLE","minSequence":null,"maxSequence":null,"sizeBytes":24},`+
			`{"segmentId":6,"role":"ACTIVE","minSequence":41,"maxSequence":47,"sizeBytes":684}]`)
	var tables []SSTableStatus
	if err := json.Unmarshal(r.body["sstables"], &tables); err != nil || len(tables) != 2 || tables[0].TableID != 2 {
		t.Fatalf("sstables = %s", r.body["sstables"])
	}
	// The engine's own slices are not reordered by the handler.
	if h.engine.snap.Storage.SSTables[0].TableID != 11 || h.engine.snap.Storage.ImmutableMemtable.WALSegmentIDs[0] != 5 {
		t.Fatal("the handler sorted the engine's slices in place")
	}

	// nil slices from the engine become [] (CLAUDE.md §10-I4).
	h.engine.snap = StatusSnapshot{Storage: StorageStatus{
		ImmutableMemtable: &ImmutableMemtableStatus{MemtableGeneration: 1, MinSequence: 1, MaxSequence: 1},
	}}
	r = h.do("GET", "/admin/v1/storage/status", "", nil)
	for _, f := range []string{"walSegments", "sstables"} {
		wantJSON(t, f, r.body[f], "[]")
	}
	if !strings.Contains(string(r.body["immutableMemtable"]), `"walSegmentIds":[]`) ||
		!strings.Contains(string(r.body["maintenance"]), `"inputTableIds":[]`) {
		t.Fatalf("nil slices encoded as null: %s", r.raw)
	}
}

// generationSource publishes a manifest generation atomically, like the
// engine's status pointer.
type generationSource struct{ generation atomic.Int64 }

func (s *generationSource) Lifecycle() string { return LifecycleReady }

func (s *generationSource) Status() StatusSnapshot {
	return StatusSnapshot{Storage: StorageStatus{Lifecycle: LifecycleReady,
		Manifest: ManifestStatus{ManifestGeneration: s.generation.Load()}}}
}

// TestAdminStorageStatusOneInstant: the engine publishes a flush's status
// and then counts flushPublications (internal/engine/flush.go), so in any
// one instant flushPublications <= manifest.generation. A body that loads
// the status and the counters separately can count a flush whose
// generation it does not show (§24: one internally consistent snapshot).
func TestAdminStorageStatusOneInstant(t *testing.T) {
	src := &generationSource{}
	h := newAdminHarnessWith(t, true, src, newFakeEngine())
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			src.generation.Add(1)
			h.stats.Inc(stats.FlushPublications)
		}
	}()
	defer func() { close(stop); <-done }()

	for i := 0; i < 2000; i++ {
		r := h.do("GET", "/admin/v1/storage/status", "", nil)
		var m ManifestStatus
		var s stats.Snapshot
		if err := json.Unmarshal(r.body["manifest"], &m); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(r.body["stats"], &s); err != nil {
			t.Fatal(err)
		}
		if s.FlushPublications > m.ManifestGeneration {
			t.Fatalf("request %d: flushPublications %d counts a flush the status does not show (generation %d)",
				i, s.FlushPublications, m.ManifestGeneration)
		}
	}
}

func TestAdminNodeStatus(t *testing.T) {
	h := newAdminHarness(t, true)
	h.engine.snap = StatusSnapshot{
		Storage: StorageStatus{
			NodeID: "standalone", EngineMode: EngineModeServing,
			ActiveMemtable: ActiveMemtableStatus{WALSegmentID: 6},
			Manifest:       ManifestStatus{ManifestGeneration: 8, FlushedThroughSequence: 40},
			SSTables:       []SSTableStatus{{TableID: 11}},
		},
		LastAcceptedSequence: 47, LastDurableSequence: 47,
	}
	r := h.do("GET", "/admin/v1/status", "", nil)
	r.wantOK(t)
	wantKeys(t, "status", r.raw, "protocolVersion", "nodeId", "nodeRole", "lifecycle",
		"metadataRevision", "metadataLeaderId", "partitions", "standaloneStorage")
	want := `{"protocolVersion":1,"nodeId":"standalone","nodeRole":"STORAGE","lifecycle":"READY",` +
		`"metadataRevision":0,"metadataLeaderId":null,` +
		`"partitions":[{"partitionId":0,"role":"PRIMARY","epoch":0,"ready":true,"lastAcceptedSequence":47,"lastDurableSequence":47}],` +
		`"standaloneStorage":{"engineMode":"SERVING","manifestGeneration":8,"flushedThroughSequence":40,` +
		`"activeWalSegmentId":6,"sstableCount":1,"writeBackpressure":false}}` + "\n"
	if string(r.raw) != want {
		t.Fatalf("status\n got %s\nwant %s", r.raw, want)
	}

	for _, lc := range []string{LifecycleRecovering, LifecycleFailed} {
		h.engine.setLifecycle(lc)
		r := h.do("GET", "/admin/v1/status", "", nil)
		r.wantOK(t)
		if r.str("lifecycle") != lc || !strings.Contains(string(r.body["partitions"]), `"ready":false`) {
			t.Fatalf("%s: %s", lc, r.raw)
		}
	}
}

// waitToken polls GET on the token through the handler until its state is
// want, with a bounded deadline; it never sleeps as a condition.
func (h *adminHarness) waitToken(token, want string) adminResponse {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		r := h.do("GET", "/admin/v1/failpoints/"+token, "", nil)
		if r.str("state") == want {
			return r
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("token %s never reached %s: %s", token, want, r.raw)
		}
		<-tick.C
	}
}

func TestAdminAnswersWhilePaused(t *testing.T) {
	h := newAdminHarness(t, true)
	h.do("PUT", "/admin/v1/failpoints/p1", `{"name":"wal.after-append.before-sync","action":"PAUSE"}`, nil).wantOK(t)

	// The paused operation stands for a mutation holding engineLock: it
	// blocks in the hook until released.
	hitDone := make(chan error, 1)
	go func() { hitDone <- h.fp.Hit(context.Background(), "wal.after-append.before-sync") }()
	r := h.waitToken("p1", "TRIGGERED")
	wantJSON(t, "pausedOperations", r.body["pausedOperations"], "1")

	// Every read and control route answers while the operation waits.
	h.do("GET", "/health/live", "", nil).wantOK(t)
	h.do("GET", "/health/ready", "", nil).wantOK(t)
	h.do("GET", "/admin/v1/status", "", nil).wantOK(t)
	h.do("GET", "/admin/v1/storage/status", "", nil).wantOK(t)
	h.do("GET", "/admin/v1/failpoints/catalog", "", nil).wantOK(t)
	h.do("POST", "/admin/v1/storage/stats/reset", "", nil).wantOK(t)
	select {
	case err := <-hitDone:
		t.Fatalf("paused operation returned before release: %v", err)
	default:
	}

	rel := h.do("POST", "/admin/v1/failpoints/p1/release", "", nil)
	rel.wantOK(t)
	if s := rel.str("state"); s != "EXHAUSTED" {
		t.Fatalf("state after release = %s: %s", s, rel.raw)
	}
	select {
	case err := <-hitDone:
		if err != nil {
			t.Fatalf("released Hit = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("release did not resume the paused operation")
	}
}

func TestAdminFlushPausedThenReleased(t *testing.T) {
	h := newAdminHarness(t, true)
	const hook = "flush.after-sstable-finalize.before-manifest"
	h.engine.flush = func(ctx context.Context) (FlushResult, error) {
		if err := h.fp.Hit(ctx, hook); err != nil {
			return FlushResult{}, err
		}
		return FlushResult{TargetSequence: 3, PublishedTableIDs: []int64{1}, ManifestGeneration: 1, FlushedThroughSequence: 3}, nil
	}
	h.do("PUT", "/admin/v1/failpoints/fl", `{"name":"`+hook+`","action":"PAUSE"}`, nil).wantOK(t)

	flushDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		flushDone <- serveAdmin(h.h, "POST", "/admin/v1/storage/flush", "", map[string]string{"X-Request-Timeout-Ms": "10000"})
	}()
	h.waitToken("fl", "TRIGGERED")
	h.do("GET", "/admin/v1/storage/status", "", nil).wantOK(t)
	h.do("GET", "/health/ready", "", nil).wantOK(t)
	h.do("POST", "/admin/v1/failpoints/fl/release", "", nil).wantOK(t)

	select {
	case rec := <-flushDone:
		r := checkAdmin(t, rec)
		r.wantOK(t)
		if r.str("result") != "PUBLISHED" {
			t.Fatalf("flush: %s", r.raw)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not finish after release")
	}
}

func TestAdminFlushCompactSuccess(t *testing.T) {
	h := newAdminHarness(t, true)
	h.engine.flush = func(ctx context.Context) (FlushResult, error) {
		return FlushResult{TargetSequence: 42, PublishedTableIDs: []int64{11, 9}, ManifestGeneration: 8, FlushedThroughSequence: 47}, nil
	}
	r := h.do("POST", "/admin/v1/storage/flush", "", nil)
	r.wantOK(t)
	// Exactly the §23.1 fields; table IDs keep publication order.
	want := `{"protocolVersion":1,"status":"OK","operation":"FLUSH","result":"PUBLISHED","targetSequence":42,` +
		`"publishedTableIds":[11,9],"manifestGeneration":8,"flushedThroughSequence":47}` + "\n"
	if string(r.raw) != want {
		t.Fatalf("flush\n got %s\nwant %s", r.raw, want)
	}

	h.engine.flush = func(ctx context.Context) (FlushResult, error) {
		return FlushResult{TargetSequence: 0, ManifestGeneration: 8}, nil
	}
	r = h.do("POST", "/admin/v1/storage/flush", "{}", nil)
	want = `{"protocolVersion":1,"status":"OK","operation":"FLUSH","result":"NO_OP","targetSequence":0,` +
		`"publishedTableIds":[],"manifestGeneration":8,"flushedThroughSequence":0}` + "\n"
	if string(r.raw) != want {
		t.Fatalf("flush NO_OP\n got %s\nwant %s", r.raw, want)
	}

	h.engine.compact = func(ctx context.Context) (CompactResult, error) {
		return CompactResult{InputTableIDs: []int64{4, 7}, OutputTableID: i64(12), ManifestGeneration: 9}, nil
	}
	r = h.do("POST", "/admin/v1/storage/compact", "", nil)
	want = `{"protocolVersion":1,"status":"OK","operation":"COMPACTION","result":"PUBLISHED",` +
		`"inputTableIds":[4,7],"outputTableId":12,"manifestGeneration":9}` + "\n"
	if string(r.raw) != want {
		t.Fatalf("compact\n got %s\nwant %s", r.raw, want)
	}

	for _, c := range []struct {
		in   []int64
		want string
	}{{nil, "[]"}, {[]int64{5}, "[5]"}} {
		h.engine.compact = func(ctx context.Context) (CompactResult, error) {
			return CompactResult{InputTableIDs: c.in, ManifestGeneration: 9}, nil
		}
		r = h.do("POST", "/admin/v1/storage/compact", "", nil)
		want = `{"protocolVersion":1,"status":"OK","operation":"COMPACTION","result":"NO_OP",` +
			`"inputTableIds":` + c.want + `,"outputTableId":null,"manifestGeneration":9}` + "\n"
		if string(r.raw) != want {
			t.Fatalf("compact NO_OP\n got %s\nwant %s", r.raw, want)
		}
	}
}

func TestAdminMaintenanceBody(t *testing.T) {
	for _, body := range []string{"", "{}", " \n{} \t", `{"unknown":1,"x":[null]}`, "  \r\n"} {
		h := newAdminHarness(t, true)
		for _, path := range []string{"/admin/v1/storage/flush", "/admin/v1/storage/compact", "/admin/v1/storage/stats/reset"} {
			h.do("POST", path, body, nil).wantOK(t)
		}
	}
	for _, body := range []string{"null", "[]", "1", `"x"`, "{", "{} {}", "{}x", `{"a":1,}`, "\x00",
		"{}" + strings.Repeat(" ", maxAdminBody)} {
		h := newAdminHarness(t, true)
		for _, path := range []string{"/admin/v1/storage/flush", "/admin/v1/storage/compact", "/admin/v1/storage/stats/reset"} {
			h.do("POST", path, body, nil).wantError(t, 400, "INVALID_REQUEST")
		}
		if h.engine.callCount() != 0 {
			t.Fatalf("body %q reached the engine", body)
		}
		if h.stats.Snapshot().ResetEpoch != 0 {
			t.Fatalf("body %q reset the counters", body)
		}
	}
}

func TestAdminMaintenanceErrors(t *testing.T) {
	for _, path := range []string{"/admin/v1/storage/flush", "/admin/v1/storage/compact"} {
		run := func(h *adminHarness, f func(ctx context.Context) error) {
			h.engine.flush = func(ctx context.Context) (FlushResult, error) { return FlushResult{}, f(ctx) }
			h.engine.compact = func(ctx context.Context) (CompactResult, error) { return CompactResult{}, f(ctx) }
		}

		// Not READY: 503 before the engine is called.
		for _, c := range []struct {
			lc        string
			retryable bool
		}{{LifecycleRecovering, true}, {LifecycleFailed, false}} {
			h := newAdminHarness(t, true)
			h.engine.setLifecycle(c.lc)
			r := h.do("POST", path, "", nil)
			r.wantError(t, 503, "NODE_NOT_READY")
			r.wantRetryable(t, c.retryable)
			if h.engine.callCount() != 0 {
				t.Fatalf("%s %s reached the engine", path, c.lc)
			}
		}

		for _, c := range []struct {
			err       error
			status    int
			code      string
			retryable bool
		}{
			{ioErr{}, 500, "STORAGE_IO", false},
			{notReadyErr{}, 503, "NODE_NOT_READY", false},
			{errors.New("boom"), 500, "INTERNAL_ERROR", false},
		} {
			h := newAdminHarness(t, true)
			run(h, func(context.Context) error { return c.err })
			r := h.do("POST", path, "", nil)
			r.wantError(t, c.status, c.code)
			r.wantRetryable(t, c.retryable)
			if strings.Contains(string(r.raw), "/var/lib") {
				t.Fatalf("error text leaked: %s", r.raw)
			}
		}

		// Deadline: the call returns ctx.Err() at ctx.Done (the contract).
		h := newAdminHarness(t, true)
		run(h, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
		r := h.do("POST", path, "", map[string]string{"X-Request-Timeout-Ms": "100"})
		r.wantError(t, 504, "DEADLINE_EXCEEDED")
		r.wantRetryable(t, true)

		// A call that ignores ctx still gets 504 on time; the work may finish
		// later (spec §23).
		h = newAdminHarness(t, true)
		unblock := make(chan struct{})
		finished := make(chan struct{})
		run(h, func(ctx context.Context) error { <-unblock; close(finished); return nil })
		start := time.Now()
		r = h.do("POST", path, "", map[string]string{"X-Request-Timeout-Ms": "100"})
		r.wantError(t, 504, "DEADLINE_EXCEEDED")
		if d := time.Since(start); d > 3*time.Second {
			t.Fatalf("504 took %v", d)
		}
		close(unblock)
		<-finished

		// A panic in the call is 500 INTERNAL_ERROR, not a crash.
		h = newAdminHarness(t, true)
		run(h, func(context.Context) error { panic("engine bug") })
		h.do("POST", path, "", nil).wantError(t, 500, "INTERNAL_ERROR")
		if !strings.Contains(h.logs.String(), `"event":"http.panic"`) {
			t.Fatalf("panic not logged: %s", h.logs)
		}
	}
}

// A raw file-system error from the engine is STORAGE_IO, as on the public
// port; an injected IO_ERROR reaches the handler wrapped by fsio as a
// *fs.PathError (DESIGN.md, internal/fsio).
func TestAdminMaintenanceInjectedIOError(t *testing.T) {
	h := newAdminHarness(t, true)
	h.engine.flush = func(ctx context.Context) (FlushResult, error) {
		return FlushResult{}, &fs.PathError{Op: "write", Path: "/var/lib/dlsm/lsm/tmp/sst-00000000000000000001.sst.tmp",
			Err: &failpoint.InjectedError{Failpoint: "sstable.after-write.before-sync", Token: "t", ErrorCode: "INJECTED_IO_ERROR"}}
	}
	h.do("POST", "/admin/v1/storage/flush", "", nil).wantError(t, 500, "STORAGE_IO")
}

func TestAdminMaintenanceContext(t *testing.T) {
	engine := newFakeEngine()
	logs := &bytes.Buffer{}
	var gotID string
	var gotDeadline bool
	engine.flush = func(ctx context.Context) (FlushResult, error) {
		gotID, _ = failpoint.RequestID(ctx)
		_, gotDeadline = ctx.Deadline()
		return FlushResult{}, nil
	}
	handler := NewAdmin(AdminConfig{
		Status: engine, Maintenance: engine, Stats: stats.New(), Logger: newTestLogger(t, logs),
		TestMode: true, Failpoints: failpoint.New(failpoint.Options{TestMode: true}),
		WithRequest: func(ctx context.Context, requestID string, partitionID int64) context.Context {
			return failpoint.WithPartitionID(failpoint.WithRequestID(ctx, requestID), int(partitionID))
		},
	})
	r := checkAdmin(t, serveAdmin(handler, "POST", "/admin/v1/storage/flush", "", map[string]string{"X-Request-Id": "flush-1"}))
	r.wantOK(t)
	if gotID != "flush-1" || !gotDeadline || r.header.Get("X-Request-Id") != "flush-1" {
		t.Fatalf("context requestId %q deadline %v header %q", gotID, gotDeadline, r.header.Get("X-Request-Id"))
	}
}

func TestAdminHeaders(t *testing.T) {
	h := newAdminHarness(t, true)
	// X-Request-Id is optional on 8082; a missing one gets a server ID.
	r := h.do("GET", "/admin/v1/storage/status", "", nil)
	r.wantOK(t)
	if !strings.HasPrefix(r.header.Get("X-Request-Id"), "srv-") {
		t.Fatalf("server ID = %q", r.header.Get("X-Request-Id"))
	}
	r = h.do("GET", "/admin/v1/storage/status", "", map[string]string{"X-Request-Id": "st-1"})
	if r.header.Get("X-Request-Id") != "st-1" {
		t.Fatalf("X-Request-Id = %q", r.header.Get("X-Request-Id"))
	}
	for _, path := range []string{"/admin/v1/status", "/admin/v1/storage/status", "/admin/v1/failpoints/catalog", "/admin/v1/failpoints/x"} {
		r := h.do("GET", path, "", map[string]string{"X-Request-Id": "bad id"})
		r.wantError(t, 400, "INVALID_REQUEST")
		if r.str("requestId") == "bad id" {
			t.Fatal("invalid X-Request-Id echoed")
		}
		for _, v := range []string{"99", "10001", "abc", "+500", ""} {
			h.do("GET", path, "", map[string]string{"X-Request-Timeout-Ms": v}).wantError(t, 400, "INVALID_REQUEST")
		}
	}
	h.do("POST", "/admin/v1/storage/flush", "", map[string]string{"X-Request-Timeout-Ms": "0"}).wantError(t, 400, "INVALID_REQUEST")
	h.do("POST", "/admin/v1/storage/stats/reset", "", map[string]string{"X-Request-Id": "x y"}).wantError(t, 400, "INVALID_REQUEST")
	if h.engine.callCount() != 0 || h.stats.Snapshot().ResetEpoch != 0 {
		t.Fatal("a request with a bad header changed state")
	}
	// Admin answers carry no Cache-Control requirement but must be JSON;
	// checkAdmin verified Content-Type on every call above.
}

func TestAdminStatsReset(t *testing.T) {
	h := newAdminHarness(t, true)
	h.stats.Add(stats.WALBytesWritten, 100)
	h.stats.Inc(stats.WALForcesSucceeded)
	r := h.do("POST", "/admin/v1/storage/stats/reset", "", nil)
	r.wantOK(t)
	if string(r.raw) != `{"protocolVersion":1,"status":"OK","resetEpoch":1}`+"\n" {
		t.Fatalf("reset: %s", r.raw)
	}
	st := h.do("GET", "/admin/v1/storage/status", "", nil)
	var s stats.Snapshot
	if err := json.Unmarshal(st.body["stats"], &s); err != nil {
		t.Fatal(err)
	}
	if s != (stats.Snapshot{ResetEpoch: 1}) {
		t.Fatalf("stats after reset = %+v", s)
	}
	r = h.do("POST", "/admin/v1/storage/stats/reset", "{}", nil)
	if r.str("status") != "OK" || string(r.body["resetEpoch"]) != "2" {
		t.Fatalf("second reset: %s", r.raw)
	}
	if !strings.Contains(h.logs.String(), `"event":"stats.reset"`) {
		t.Fatalf("reset not logged: %s", h.logs)
	}
	h.do("GET", "/admin/v1/storage/stats/reset", "", nil).wantError(t, 400, "INVALID_REQUEST")
}

func TestAdminFailpointAPI(t *testing.T) {
	h := newAdminHarness(t, true)

	cat := h.do("GET", "/admin/v1/failpoints/catalog", "", nil)
	cat.wantOK(t)
	var catalog failpoint.CatalogResponse
	if err := json.Unmarshal(cat.raw, &catalog); err != nil || len(catalog.Failpoints) != 21 {
		t.Fatalf("catalog: %v %s", err, cat.raw)
	}

	put := h.do("PUT", "/admin/v1/failpoints/tok-1",
		`{"name":"wal.before-append","action":"IO_ERROR","afterHits":2,"filters":{"partitionId":0}}`, nil)
	put.wantOK(t)
	if put.str("state") != "ARMED" || put.str("token") != "tok-1" || put.str("name") != "wal.before-append" ||
		put.str("action") != "IO_ERROR" || string(put.body["afterHits"]) != "2" {
		t.Fatalf("put: %s", put.raw)
	}
	get := h.do("GET", "/admin/v1/failpoints/tok-1", "", nil)
	if get.str("state") != "ARMED" || string(get.body["hits"]) != "0" || string(get.body["triggerCount"]) != "0" {
		t.Fatalf("get: %s", get.raw)
	}

	// Invalid rules and tokens are 400 and arm nothing.
	for _, c := range []struct{ path, body string }{
		{"/admin/v1/failpoints/tok-2", `{"name":"no.such","action":"PAUSE"}`},
		{"/admin/v1/failpoints/tok-2", `{"name":"wal.after-sync.before-memtable","action":"IO_ERROR"}`},
		{"/admin/v1/failpoints/tok-2", `{"name":"wal.before-append","action":"PAUSE","filters":{"nodeId":"x"}}`},
		{"/admin/v1/failpoints/tok-2", `{"name":"wal.before-append"}`},
		{"/admin/v1/failpoints/tok-2", `{"name":"wal.after-record-prefix","action":"CRASH"}`},
		{"/admin/v1/failpoints/tok-2", `not json`},
		{"/admin/v1/failpoints/tok-2", ``},
		{"/admin/v1/failpoints/" + strings.Repeat("a", 65), `{"name":"wal.before-append","action":"PAUSE"}`},
		{"/admin/v1/failpoints/", `{"name":"wal.before-append","action":"PAUSE"}`},
		{"/admin/v1/failpoints/a/b", `{"name":"wal.before-append","action":"PAUSE"}`},
		{"/admin/v1/failpoints/bad%20tok", `{"name":"wal.before-append","action":"PAUSE"}`},
	} {
		h.do("PUT", c.path, c.body, nil).wantError(t, 400, "INVALID_REQUEST")
	}
	if s := h.do("GET", "/admin/v1/failpoints/tok-2", "", nil).str("state"); s != "UNKNOWN" {
		t.Fatalf("rejected rule was armed: %s", s)
	}
	// "catalog" is the catalog route, never a token.
	h.do("PUT", "/admin/v1/failpoints/catalog", `{"name":"wal.before-append","action":"PAUSE"}`, nil).wantError(t, 400, "INVALID_REQUEST")
	h.do("DELETE", "/admin/v1/failpoints/catalog", "", nil).wantError(t, 400, "INVALID_REQUEST")
	h.do("POST", "/admin/v1/failpoints/catalog/release", "", nil).wantError(t, 400, "INVALID_REQUEST")

	// Unknown tokens: GET, release and DELETE answer 200 UNKNOWN.
	for _, c := range []struct{ method, path string }{
		{"GET", "/admin/v1/failpoints/never"},
		{"POST", "/admin/v1/failpoints/never/release"},
		{"DELETE", "/admin/v1/failpoints/never"},
	} {
		r := h.do(c.method, c.path, "", nil)
		r.wantOK(t)
		if r.str("state") != "UNKNOWN" || r.str("token") != "never" {
			t.Fatalf("%s %s: %s", c.method, c.path, r.raw)
		}
	}
	if r := h.do("DELETE", "/admin/v1/failpoints/never", "", nil); string(r.body["deleted"]) != "false" {
		t.Fatalf("delete unknown: %s", r.raw)
	}

	// Release of an armed token with nothing paused changes nothing.
	if r := h.do("POST", "/admin/v1/failpoints/tok-1/release", "", nil); r.str("state") != "ARMED" {
		t.Fatalf("release armed: %s", r.raw)
	}
	del := h.do("DELETE", "/admin/v1/failpoints/tok-1", "", nil)
	del.wantOK(t)
	wantKeys(t, "delete", del.raw, "protocolVersion", "token", "state", "deleted")
	if del.str("state") != "UNKNOWN" || string(del.body["deleted"]) != "true" {
		t.Fatalf("delete: %s", del.raw)
	}
	if s := h.do("GET", "/admin/v1/failpoints/tok-1", "", nil).str("state"); s != "UNKNOWN" {
		t.Fatalf("deleted token state %s", s)
	}

	// DELETE all disarms everything and releases pauses.
	h.do("PUT", "/admin/v1/failpoints/p", `{"name":"rotation.after-switch.before-flush","action":"PAUSE"}`, nil).wantOK(t)
	h.do("PUT", "/admin/v1/failpoints/q", `{"name":"wal.before-append","action":"CRASH"}`, nil).wantOK(t)
	hitDone := make(chan error, 1)
	go func() { hitDone <- h.fp.Hit(context.Background(), "rotation.after-switch.before-flush") }()
	h.waitToken("p", "TRIGGERED")
	all := h.do("DELETE", "/admin/v1/failpoints", "", nil)
	all.wantOK(t)
	if string(all.raw) != `{"protocolVersion":1,"status":"OK"}`+"\n" {
		t.Fatalf("delete all: %s", all.raw)
	}
	select {
	case <-hitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("DELETE all did not release the pause")
	}
	for _, tok := range []string{"p", "q"} {
		if s := h.do("GET", "/admin/v1/failpoints/"+tok, "", nil).str("state"); s != "UNKNOWN" {
			t.Fatalf("%s after delete all: %s", tok, s)
		}
	}

	// Wrong methods.
	for _, c := range []struct{ method, path string }{
		{"POST", "/admin/v1/failpoints/x"},
		{"PATCH", "/admin/v1/failpoints/x"},
		{"GET", "/admin/v1/failpoints"},
		{"PUT", "/admin/v1/failpoints"},
		{"GET", "/admin/v1/failpoints/x/release"},
		{"POST", "/admin/v1/failpoints/catalog"},
	} {
		h.do(c.method, c.path, "", nil).wantError(t, 400, "INVALID_REQUEST")
	}
}

func TestAdminWithoutTestMode(t *testing.T) {
	h := newAdminHarness(t, false)
	h.stats.Inc(stats.FlushAttempts)
	for _, c := range []struct{ method, path, body string }{
		{"GET", "/admin/v1/failpoints/catalog", ""},
		{"PUT", "/admin/v1/failpoints/t", `{"name":"wal.before-append","action":"CRASH"}`},
		{"GET", "/admin/v1/failpoints/t", ""},
		{"POST", "/admin/v1/failpoints/t/release", ""},
		{"DELETE", "/admin/v1/failpoints/t", ""},
		{"DELETE", "/admin/v1/failpoints", ""},
		{"POST", "/admin/v1/storage/flush", ""},
		{"POST", "/admin/v1/storage/compact", ""},
		{"POST", "/admin/v1/storage/stats/reset", ""},
	} {
		r := h.do(c.method, c.path, c.body, nil)
		r.wantError(t, 400, "INVALID_REQUEST")
		r.wantRetryable(t, false)
		if !strings.Contains(r.str("message"), "TEST_MODE") {
			t.Fatalf("%s %s: %s", c.method, c.path, r.raw)
		}
	}
	if h.engine.callCount() != 0 {
		t.Fatal("maintenance ran without TEST_MODE")
	}
	if s := h.stats.Snapshot(); s.ResetEpoch != 0 || s.FlushAttempts != 1 {
		t.Fatalf("counters changed without TEST_MODE: %+v", s)
	}
	// Reads stay available.
	for _, p := range []string{"/health/live", "/health/ready", "/admin/v1/status", "/admin/v1/storage/status"} {
		h.do("GET", p, "", nil).wantOK(t)
	}
}

func TestAdminUnknownRoute(t *testing.T) {
	h := newAdminHarness(t, true)
	for _, c := range []struct{ method, path string }{
		{"GET", "/"},
		{"GET", "/health"},
		{"GET", "/health/live/"},
		{"GET", "/admin/v1/status/"},
		{"POST", "/admin/v1/status"},
		{"PUT", "/admin/v1/storage/status"},
		{"GET", "/admin/v1/storage/flush"},
		{"GET", "/admin/v1/metadata"},
		{"GET", "/v1/kv/a"},
		{"HEAD", "/admin/v1/storage/status"},
	} {
		h.do(c.method, c.path, "", nil).wantError(t, 400, "INVALID_REQUEST")
	}
	if h.engine.callCount() != 0 {
		t.Fatal("unknown route reached the engine")
	}
}

type panicSource struct{ *fakeEngine }

func (panicSource) Status() StatusSnapshot { panic("status bug at /var/lib/dlsm") }

func TestAdminPanicBecomesJSON(t *testing.T) {
	engine := newFakeEngine()
	h := newAdminHarnessWith(t, true, panicSource{engine}, engine)
	r := h.do("GET", "/admin/v1/storage/status", "", nil)
	r.wantError(t, 500, "INTERNAL_ERROR")
	if strings.Contains(string(r.raw), "/var/lib") || strings.Contains(string(r.raw), "goroutine") {
		t.Fatalf("panic leaked: %s", r.raw)
	}
}

func TestAdminLogs(t *testing.T) {
	h := newAdminHarness(t, true)
	h.do("GET", "/admin/v1/storage/status", "", map[string]string{"X-Request-Id": "log-1"})
	h.do("POST", "/admin/v1/storage/flush", "", map[string]string{"X-Request-Id": "log-2"})
	var sawFlush bool
	for _, line := range strings.Split(strings.TrimSpace(h.logs.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if m["event"] != "http.request" {
			continue
		}
		switch m["requestId"] {
		case "log-1":
			// Polling routes log at DEBUG, below this logger's INFO level.
			t.Fatalf("status poll logged at INFO or above: %s", line)
		case "log-2":
			sawFlush = m["level"] == "INFO" && m["operation"] == "FLUSH" && m["httpStatus"] == float64(200) &&
				m["partitionId"] == float64(0) && m["epoch"] == float64(0)
		}
	}
	if !sawFlush {
		t.Fatalf("flush request not logged: %s", h.logs)
	}
}

func TestNewAdminMisconfiguration(t *testing.T) {
	engine := newFakeEngine()
	ok := AdminConfig{Status: engine, Maintenance: engine, Stats: stats.New(),
		TestMode: true, Failpoints: failpoint.New(failpoint.Options{TestMode: true})}
	for name, mutate := range map[string]func(*AdminConfig){
		"no status":      func(c *AdminConfig) { c.Status = nil },
		"no maintenance": func(c *AdminConfig) { c.Maintenance = nil },
		"no stats":       func(c *AdminConfig) { c.Stats = nil },
		"no registry":    func(c *AdminConfig) { c.Failpoints = nil },
		"mode mismatch":  func(c *AdminConfig) { c.TestMode = false },
	} {
		cfg := ok
		mutate(&cfg)
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: NewAdmin did not panic", name)
				}
			}()
			NewAdmin(cfg)
		}()
	}
	NewAdmin(ok) // the complete config is accepted
	NewAdmin(AdminConfig{Status: engine, Maintenance: engine, Stats: stats.New()})
}
