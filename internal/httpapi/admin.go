// Owner: Fića.
//
// admin.go is the admin API on port 8082 (PI §20, §21.1; spec §23, §24,
// §26.4; CLAUDE.md §6 "Admin, port 8082"): health, status, manual flush
// and compaction, the counter reset and the failpoint control API.
//
// Like the public port it is its own dispatcher over r.URL.Path, with no
// http.ServeMux, so every answer, including an unknown route or method, is
// a JSON body (CLAUDE.md §10-I2; unknown route or method → 400
// INVALID_REQUEST, CLAUDE.md §11).
//
// Nothing here takes engineLock or maintenanceLock (CLAUDE.md §10-H3):
// health and status read the engine's atomically published snapshot
// (StatusSource), the failpoint routes use the registry's own mutex, and
// a manual flush or compaction is waited for with a deadline. So the port
// keeps answering while an operation is paused at a failpoint, which is
// how a test sees TRIGGERED and releases it (PI §21.1, PAUSE).
//
// Order for every request except /health/*:
//
//	X-Request-Id (optional; invalid → 400) → X-Request-Timeout-Ms →
//	route and method → TEST_MODE for controls that change state → body →
//	lifecycle (flush and compact only) → deadline → work
//
// /health/live and /health/ready check no header and answer only by
// PI §20.1 (CLAUDE.md §10-I9).

package httpapi

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

const (
	healthLivePath    = "/health/live"
	healthReadyPath   = "/health/ready"
	nodeStatusPath    = "/admin/v1/status"
	storageStatusPath = "/admin/v1/storage/status"
	flushPath         = "/admin/v1/storage/flush"
	compactPath       = "/admin/v1/storage/compact"
	statsResetPath    = "/admin/v1/storage/stats/reset"
	failpointsPath    = "/admin/v1/failpoints"
	failpointsPrefix  = "/admin/v1/failpoints/"
	catalogSegment    = "catalog"
	releaseSuffix     = "/release"

	// maxAdminBody bounds every admin request body: {} for maintenance
	// and a failpoint rule are far smaller. A larger body is 400
	// INVALID_REQUEST (spec §23), never 413.
	maxAdminBody = 64 << 10

	protocolVersion = 1
)

// AdminConfig configures the port 8082 handler.
type AdminConfig struct {
	// Cluster selects the storage node profile (CP2 §27). Status,
	// Maintenance and Stats below are required only for standalone.
	Cluster *ClusterAdmin
	// Status is the engine's status snapshot, or a PendingEngine until the
	// engine exists. Required.
	Status StatusSource
	// Maintenance runs manual flush and compaction (spec §23). Usually the
	// same value as Status. Required.
	Maintenance Maintenance
	// Stats is the engine's counter set (spec §24). The status reports its
	// Snapshot and POST /admin/v1/storage/stats/reset calls its Reset; it
	// is the same pointer the engine increments. Required.
	Stats *stats.Counters
	// TestMode is TEST_MODE=true. Without it the failpoint API and the
	// admin controls that change state (flush, compact, stats reset) answer
	// 400 INVALID_REQUEST (PI §16.6, CLAUDE.md §10-I14; DESIGN.md).
	TestMode bool
	// Failpoints is the process registry. Required when TestMode is set,
	// and when set its TestMode must match.
	Failpoints *failpoint.Registry
	// NetworkRules is shared with the outbound cluster client. Leave it
	// nil in standalone mode or when test controls are disabled.
	NetworkRules *transport.Rules
	// Logger receives one "http.request" event per request (polling routes
	// at DEBUG) and "stats.reset". It should already carry nodeId. nil
	// discards logs.
	Logger *slog.Logger
	// WithRequest attaches the failpoint filter attributes to the context
	// of a manual flush or compaction, as on the public port. nil leaves
	// the context unchanged.
	WithRequest func(ctx context.Context, requestID string, partitionID int64) context.Context
	// RequestIDs is the generator shared with the public port, so a
	// server-assigned requestId is never repeated across 8080 and 8082.
	// nil makes a private one.
	RequestIDs *RequestIDs
}

type adminHandler struct {
	cluster     *ClusterAdmin
	status      StatusSource
	maintenance Maintenance
	stats       *stats.Counters
	testMode    bool
	fp          *failpoint.Registry
	network     *transport.Rules
	logger      *slog.Logger
	withRequest func(ctx context.Context, requestID string, partitionID int64) context.Context
	ids         *RequestIDs
}

// NewAdmin returns the http.Handler for port 8082. It panics on a missing
// required field or a registry whose TEST_MODE differs from cfg.TestMode.
func NewAdmin(cfg AdminConfig) http.Handler {
	switch {
	case cfg.Cluster != nil && (cfg.Cluster.Status == nil || cfg.Cluster.Stats == nil):
		panic("httpapi: ClusterAdmin requires Status and Stats")
	case cfg.Cluster == nil && cfg.Status == nil:
		panic("httpapi: AdminConfig.Status is nil")
	case cfg.Cluster == nil && cfg.Maintenance == nil:
		panic("httpapi: AdminConfig.Maintenance is nil")
	case cfg.Cluster == nil && cfg.Stats == nil:
		panic("httpapi: AdminConfig.Stats is nil")
	case cfg.TestMode && cfg.Failpoints == nil:
		panic("httpapi: AdminConfig.Failpoints is nil in TEST_MODE")
	case cfg.Failpoints != nil && cfg.Failpoints.TestMode() != cfg.TestMode:
		panic("httpapi: AdminConfig.TestMode differs from the failpoint registry")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	ids := cfg.RequestIDs
	if ids == nil {
		ids = NewRequestIDs()
	}
	return &adminHandler{
		cluster: cfg.Cluster,
		status:  cfg.Status, maintenance: cfg.Maintenance, stats: cfg.Stats,
		testMode: cfg.TestMode, fp: cfg.Failpoints, logger: logger,
		network:     cfg.NetworkRules,
		withRequest: cfg.WithRequest, ids: ids,
	}
}

// Admin operation names, for the request log.
const (
	opHealthLive         = "HEALTH_LIVE"
	opHealthReady        = "HEALTH_READY"
	opNodeStatus         = "STATUS"
	opStorageStatus      = "STORAGE_STATUS"
	opFlush              = "FLUSH"
	opCompact            = "COMPACT"
	opStatsReset         = "STATS_RESET"
	opFailpointCatalog   = "FAILPOINT_CATALOG"
	opFailpointPut       = "FAILPOINT_PUT"
	opFailpointGet       = "FAILPOINT_GET"
	opFailpointDelete    = "FAILPOINT_DELETE"
	opFailpointRelease   = "FAILPOINT_RELEASE"
	opFailpointDeleteAll = "FAILPOINT_DELETE_ALL"
	opUnknown            = "UNKNOWN"
)

// adminRoute is one matched route.
type adminRoute struct {
	op string
	// testOnly routes exist only with TEST_MODE=true.
	testOnly bool
	// hasToken marks the test control routes; token is their {token}
	// path segment, not yet validated.
	hasToken bool
	token    string
}

// matchAdminRoute maps method and path to a route other than /health/*.
// The path segment "catalog" is the catalog, never a token;
// failpoint.ValidateToken refuses it as a token.
func matchAdminRoute(method, path string) (adminRoute, *apiError) {
	only := func(m string, rt adminRoute) (adminRoute, *apiError) {
		if method != m {
			return adminRoute{}, invalidRequest("Unsupported method for " + path + ".")
		}
		return rt, nil
	}
	switch path {
	case metadataPath:
		return only(http.MethodGet, adminRoute{op: opMetadata})
	case replicationResetPath:
		return only(http.MethodPost, adminRoute{op: opReplicationReset, testOnly: true})
	case nodeStatusPath:
		return only(http.MethodGet, adminRoute{op: opNodeStatus})
	case storageStatusPath:
		return only(http.MethodGet, adminRoute{op: opStorageStatus})
	case flushPath:
		return only(http.MethodPost, adminRoute{op: opFlush, testOnly: true})
	case compactPath:
		return only(http.MethodPost, adminRoute{op: opCompact, testOnly: true})
	case statsResetPath:
		return only(http.MethodPost, adminRoute{op: opStatsReset, testOnly: true})
	case failpointsPath:
		return only(http.MethodDelete, adminRoute{op: opFailpointDeleteAll, testOnly: true})
	case networkRulesPath:
		return only(http.MethodDelete, adminRoute{op: opNetworkDeleteAll, testOnly: true})
	case failpointsPrefix + catalogSegment:
		return only(http.MethodGet, adminRoute{op: opFailpointCatalog, testOnly: true})
	}
	if path == replicationStatusPath || strings.HasPrefix(path, replicationStatusPath+"/") {
		return only(http.MethodGet, adminRoute{op: opReplicationStatus})
	}
	if token, ok := strings.CutPrefix(path, networkRulesPath+"/"); ok {
		return networkRoute(method, token)
	}
	if !strings.HasPrefix(path, failpointsPrefix) {
		return adminRoute{}, invalidRequest("Unknown route.")
	}
	rest := path[len(failpointsPrefix):]
	if token, ok := strings.CutSuffix(rest, releaseSuffix); ok {
		return only(http.MethodPost, adminRoute{op: opFailpointRelease, testOnly: true, hasToken: true, token: token})
	}
	switch method {
	case http.MethodPut:
		return adminRoute{op: opFailpointPut, testOnly: true, hasToken: true, token: rest}, nil
	case http.MethodGet:
		return adminRoute{op: opFailpointGet, testOnly: true, hasToken: true, token: rest}, nil
	case http.MethodDelete:
		return adminRoute{op: opFailpointDelete, testOnly: true, hasToken: true, token: rest}, nil
	}
	return adminRoute{}, invalidRequest("Unsupported method for /admin/v1/failpoints/{token}.")
}

// adminOutcome is what the request log records about one answer.
type adminOutcome struct {
	operation string
	status    int
	code      string
}

func (h *adminHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	received := time.Now()
	tw := &trackingWriter{ResponseWriter: w}
	requestID, idInvalid := h.requestID(r)
	defer recoverPanic(r.Context(), h.logger, tw, requestID, false)
	out := h.serve(tw, r, requestID, idInvalid, received)
	h.logRequest(r.Context(), requestID, out, time.Since(received))
}

// requestID returns the client's X-Request-Id when one valid value was
// sent, otherwise a server ID. X-Request-Id is optional on 8082 (PI
// §21.1 examples carry none), so only a value that was sent and is
// invalid is reported as invalid (CLAUDE.md §10-I9).
func (h *adminHandler) requestID(r *http.Request) (id string, invalid bool) {
	if len(r.Header.Values(headerRequestID)) == 0 {
		return h.ids.assign(), false
	}
	id, ok := h.ids.requestID(r)
	return id, !ok
}

func (h *adminHandler) serve(w http.ResponseWriter, r *http.Request, requestID string, idInvalid bool, received time.Time) adminOutcome {
	switch r.URL.Path {
	case healthLivePath, healthReadyPath:
		return h.health(w, r, requestID)
	}
	op := opUnknown
	fail := func(e *apiError) adminOutcome {
		if h.cluster != nil {
			return h.cluster.Status().fail(w, requestID, op, nil, e)
		}
		writeError(w, requestID, false, e)
		return adminOutcome{operation: op, status: e.status, code: e.code}
	}
	if idInvalid {
		return fail(invalidRequest("X-Request-Id must be 1 to 64 characters from [A-Za-z0-9._:-]."))
	}
	timeoutMs, ok := parseTimeout(r)
	if !ok {
		return fail(invalidRequest("X-Request-Timeout-Ms must be an integer from 100 to 10000."))
	}
	rt, e := matchAdminRoute(r.Method, r.URL.Path)
	if e != nil {
		return fail(e)
	}
	op = rt.op
	if rt.testOnly && !h.testMode {
		return fail(invalidRequest("This admin control is available only with TEST_MODE=true."))
	}
	if rt.hasToken {
		if err := failpoint.ValidateToken(rt.token); err != nil {
			return fail(invalidRequest("The token must be 1 to 64 characters from [A-Za-z0-9._:-], not . , .. or catalog."))
		}
	}

	if h.cluster == nil && (op == opMetadata || op == opReplicationStatus || op == opReplicationReset) {
		return fail(invalidRequest("Replication requires a storage node in cluster mode."))
	}
	if h.cluster != nil {
		switch op {
		case opMetadata:
			return h.cluster.metadata(w, requestID)
		case opNodeStatus, opReplicationStatus:
			return h.cluster.statusResponse(w, requestID, op, r.URL.Path)
		case opFlush, opCompact:
			return h.clusterMaintain(w, r, requestID, op, received, timeoutMs)
		case opStorageStatus, opStatsReset:
			return fail(invalidRequest("This route requires a local partition engine."))
		}
	}
	switch op {
	case opReplicationReset:
		if e := readEmptyOrObject(w, r); e != nil {
			return fail(e)
		}
		epoch, ended := h.cluster.Stats.Reset()
		h.logger.LogAttrs(r.Context(), slog.LevelInfo, "replication.stats.reset",
			slog.String("requestId", requestID),
			slog.Int64("resetEpoch", epoch),
			slog.Any("endedEpochCounters", ended),
		)
		writeJSON(w, http.StatusOK, requestID, false, stats.NewResetResponse(epoch))
	case opNodeStatus:
		writeJSON(w, http.StatusOK, requestID, false, nodeStatusBody(h.status.Status()))
	case opStorageStatus:
		writeJSON(w, http.StatusOK, requestID, false, h.storageStatusBody())
	case opFlush:
		return h.maintain(w, r, requestID, op, received, timeoutMs, func(ctx context.Context) (any, error) {
			res, err := h.maintenance.Flush(ctx)
			if err != nil {
				return nil, err
			}
			return newFlushBody(res), nil
		})
	case opCompact:
		return h.maintain(w, r, requestID, op, received, timeoutMs, func(ctx context.Context) (any, error) {
			res, err := h.maintenance.Compact(ctx)
			if err != nil {
				return nil, err
			}
			return newCompactBody(res), nil
		})
	case opStatsReset:
		if e := readEmptyOrObject(w, r); e != nil {
			return fail(e)
		}
		epoch, ended := h.stats.Reset()
		h.logger.LogAttrs(r.Context(), slog.LevelInfo, "stats.reset",
			slog.String("requestId", requestID),
			slog.Int64("resetEpoch", epoch),
			slog.Any("endedEpochCounters", ended),
		)
		writeJSON(w, http.StatusOK, requestID, false, stats.NewResetResponse(epoch))
	case opFailpointCatalog:
		writeJSON(w, http.StatusOK, requestID, false, h.fp.Catalog())
	case opNetworkPut, opNetworkGet, opNetworkDelete, opNetworkDeleteAll:
		if e := h.networkControl(w, r, requestID, rt); e != nil {
			return fail(e)
		}
	case opFailpointPut:
		body, e := readAdminBody(w, r)
		if e != nil {
			return fail(e)
		}
		rule, err := h.fp.ParseRule(body)
		if err != nil {
			return fail(failpointError(err))
		}
		st, err := h.fp.Put(rt.token, rule)
		if err != nil {
			return fail(failpointError(err))
		}
		writeJSON(w, http.StatusOK, requestID, false, st)
	case opFailpointGet:
		writeJSON(w, http.StatusOK, requestID, false, h.fp.Get(rt.token))
	case opFailpointRelease:
		// An unknown token answers 200 with state UNKNOWN, like GET: the
		// state is the answer, and cleanup may race with a deleted token.
		st, err := h.fp.Release(rt.token)
		if err != nil && !errors.Is(err, failpoint.ErrUnknownToken) {
			return fail(failpointError(err))
		}
		writeJSON(w, http.StatusOK, requestID, false, st)
	case opFailpointDelete:
		deleted := h.fp.Delete(rt.token)
		writeJSON(w, http.StatusOK, requestID, false, tokenDeleteBody{
			ProtocolVersion: protocolVersion, Token: rt.token, State: failpoint.StateUnknown, Deleted: deleted,
		})
	case opFailpointDeleteAll:
		h.fp.DeleteAll()
		writeJSON(w, http.StatusOK, requestID, false, okBody{ProtocolVersion: protocolVersion, Status: "OK"})
	default:
		panic("httpapi: unhandled admin route " + op)
	}
	return adminOutcome{operation: op, status: http.StatusOK}
}

// failpointError maps a registry error: a rejected rule or token is 400
// with the validation reason (it names only client input, never a path);
// anything else is an internal error.
func failpointError(err error) *apiError {
	if failpoint.IsValidation(err) {
		return invalidRequest(err.Error())
	}
	return &apiError{status: http.StatusInternalServerError, code: classInternal.code, message: classInternal.message}
}

// health answers /health/live and /health/ready (PI §20.1). Headers are
// not checked. live is 200 whenever the admin server runs, in every
// lifecycle; ready is 200 only in READY and otherwise 503 NODE_NOT_READY
// with the current lifecycle.
func (h *adminHandler) health(w http.ResponseWriter, r *http.Request, requestID string) adminOutcome {
	op := opHealthLive
	if r.URL.Path == healthReadyPath {
		op = opHealthReady
	}
	if r.Method != http.MethodGet {
		e := invalidRequest("Unsupported method for " + r.URL.Path + ".")
		if h.cluster != nil {
			return h.cluster.snapshot().fail(w, requestID, op, nil, e)
		}
		writeError(w, requestID, false, e)
		return adminOutcome{operation: op, status: e.status, code: e.code}
	}
	var lc string
	var node ClusterStatus
	if h.cluster != nil {
		node = h.cluster.snapshot()
		lc = node.Lifecycle
	} else {
		lc = h.status.Lifecycle()
	}
	if op == opHealthReady && lc != LifecycleReady {
		e := notReadyError(lc)
		if h.cluster != nil {
			return node.fail(w, requestID, op, nil, e)
		}
		writeJSON(w, e.status, requestID, false, healthErrorBody{
			errorEnvelope: errorEnvelope{
				Status: "ERROR", Code: e.code, Message: e.message, RequestID: requestID,
				Retryable: e.retryable, PartitionID: new(uint32(standalonePartitionID)), Epoch: new(uint64(standaloneEpoch)),
			},
			Lifecycle: lc,
		})
		return adminOutcome{operation: op, status: e.status, code: e.code}
	}
	writeJSON(w, http.StatusOK, requestID, false, healthBody{ProtocolVersion: protocolVersion, Status: "OK", Lifecycle: lc})
	return adminOutcome{operation: op, status: http.StatusOK}
}

// maintain runs a manual flush or compaction (spec §23): an empty or
// object body, 503 unless READY, then the call under the request deadline.
// The handler waits for the call and for the deadline, whichever comes
// first; the call runs in its own goroutine so a deadline always answers
// 504 on time, even if the work behind it is still waiting for
// maintenanceLock. Work already accepted may finish after the 504
// (CLAUDE.md §10-H10); the caller reads the status.
func (h *adminHandler) maintain(w http.ResponseWriter, r *http.Request, requestID, op string,
	received time.Time, timeoutMs int64, run func(ctx context.Context) (any, error)) adminOutcome {
	fail := func(e *apiError) adminOutcome {
		writeError(w, requestID, false, e)
		return adminOutcome{operation: op, status: e.status, code: e.code}
	}
	if e := readEmptyOrObject(w, r); e != nil {
		return fail(e)
	}
	if lc := h.status.Lifecycle(); lc != LifecycleReady {
		return fail(notReadyError(lc))
	}
	ctx, cancel := context.WithDeadline(r.Context(), received.Add(time.Duration(timeoutMs)*time.Millisecond))
	defer cancel()
	if h.withRequest != nil {
		ctx = h.withRequest(ctx, requestID, standalonePartitionID)
	}
	if ctx.Err() != nil {
		return fail(engineAPIError(ctx.Err(), h.status.Lifecycle))
	}

	type result struct {
		body any
		err  error
	}
	done := make(chan result, 1) // buffered: the goroutine never blocks after a 504
	go func() {
		defer func() {
			if v := recover(); v != nil {
				h.logger.LogAttrs(ctx, slog.LevelError, "http.panic",
					slog.String("requestId", requestID),
					slog.String("operation", op),
					slog.String("code", classInternal.code),
					slog.String("panic", fmt.Sprint(v)),
					slog.String("stack", string(debug.Stack())),
				)
				done <- result{err: errMaintenancePanic}
			}
		}()
		body, err := run(ctx)
		done <- result{body: body, err: err}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			return fail(engineAPIError(res.err, h.status.Lifecycle))
		}
		writeJSON(w, http.StatusOK, requestID, false, res.body)
		return adminOutcome{operation: op, status: http.StatusOK}
	case <-ctx.Done():
		return fail(engineAPIError(ctx.Err(), h.status.Lifecycle))
	}
}

// errMaintenancePanic reports a panic inside a maintenance call; it
// classifies as 500 INTERNAL_ERROR.
var errMaintenancePanic = errors.New("httpapi: maintenance call panicked")

// readAdminBody reads at most maxAdminBody bytes.
func readAdminBody(w http.ResponseWriter, r *http.Request) ([]byte, *apiError) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAdminBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return nil, invalidRequest(fmt.Sprintf("The request body exceeds %d bytes.", maxAdminBody))
		}
		return nil, invalidRequest("The request body could not be read.")
	}
	return body, nil
}

// readEmptyOrObject accepts an empty body (only JSON whitespace counts as
// empty) or one JSON object with nothing after it; unknown fields are
// ignored (spec §23, PI §17.4). null, arrays, scalars and broken JSON are
// 400 INVALID_REQUEST.
func readEmptyOrObject(w http.ResponseWriter, r *http.Request) *apiError {
	body, e := readAdminBody(w, r)
	if e != nil {
		return e
	}
	trimmed := strings.Trim(string(body), " \t\r\n")
	if trimmed == "" {
		return nil
	}
	if trimmed[0] != '{' {
		return invalidRequest("The body must be empty or a JSON object.")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &fields); err != nil {
		return invalidRequest("The body must be empty or a JSON object.")
	}
	return nil
}

// logRequest writes one "http.request" event per admin request, without
// bodies. Health, status and failpoint reads are polled every few
// milliseconds by tests, so they log at DEBUG; a 503 from them is an
// expected answer, not an error.
func (h *adminHandler) logRequest(ctx context.Context, requestID string, out adminOutcome, d time.Duration) {
	poll := false
	switch out.operation {
	case opHealthLive, opHealthReady, opNodeStatus, opMetadata, opStorageStatus, opReplicationStatus, opFailpointGet, opFailpointCatalog, opNetworkGet:
		poll = true
	}
	level := slog.LevelInfo
	if poll {
		level = slog.LevelDebug
	}
	if out.status >= 500 && !(poll && out.status == http.StatusServiceUnavailable) {
		level = slog.LevelError
	}
	attrs := []slog.Attr{
		slog.String("requestId", requestID),
		slog.String("operation", out.operation),
		slog.Int("httpStatus", out.status),
		slog.Int64("durationMs", d.Milliseconds()),
	}
	if h.cluster == nil {
		attrs = append(attrs, slog.Int64("partitionId", standalonePartitionID), slog.Int64("epoch", standaloneEpoch))
	}
	if out.code != "" {
		attrs = append(attrs, slog.String("code", out.code))
	}
	h.logger.LogAttrs(ctx, level, "http.request", attrs...)
}

// healthBody is the 200 answer of /health/live and /health/ready.
type healthBody struct {
	ProtocolVersion int    `json:"protocolVersion"`
	Status          string `json:"status"`
	Lifecycle       string `json:"lifecycle"`
}

// healthErrorBody is the 503 of /health/ready: the common error envelope
// (PI §18.7) plus the current lifecycle (PI §20.1).
type healthErrorBody struct {
	errorEnvelope
	Lifecycle string `json:"lifecycle"`
}

// okBody answers DELETE /admin/v1/failpoints.
type okBody struct {
	ProtocolVersion int    `json:"protocolVersion"`
	Status          string `json:"status"`
}

// tokenDeleteBody answers DELETE /admin/v1/failpoints/{token}: the token
// is now UNKNOWN; deleted tells whether it had a rule.
type tokenDeleteBody struct {
	ProtocolVersion int             `json:"protocolVersion"`
	Token           string          `json:"token"`
	State           failpoint.State `json:"state"`
	Deleted         bool            `json:"deleted"`
}

// flushBody is the §23.1 success body, field for field.
type flushBody struct {
	ProtocolVersion        int     `json:"protocolVersion"`
	Status                 string  `json:"status"`
	Operation              string  `json:"operation"`
	Result                 string  `json:"result"`
	TargetSequence         int64   `json:"targetSequence"`
	PublishedTableIDs      []int64 `json:"publishedTableIds"`
	ManifestGeneration     int64   `json:"manifestGeneration"`
	FlushedThroughSequence int64   `json:"flushedThroughSequence"`
}

func newFlushBody(res FlushResult) flushBody {
	b := flushBody{
		ProtocolVersion: protocolVersion, Status: "OK", Operation: "FLUSH", Result: "NO_OP",
		TargetSequence:         res.TargetSequence,
		PublishedTableIDs:      nonNil(res.PublishedTableIDs),
		ManifestGeneration:     res.ManifestGeneration,
		FlushedThroughSequence: res.FlushedThroughSequence,
	}
	if len(b.PublishedTableIDs) > 0 {
		b.Result = "PUBLISHED"
	}
	return b
}

// compactBody is the §23.2 success body, field for field; outputTableId
// is null for NO_OP.
type compactBody struct {
	ProtocolVersion    int     `json:"protocolVersion"`
	Status             string  `json:"status"`
	Operation          string  `json:"operation"`
	Result             string  `json:"result"`
	InputTableIDs      []int64 `json:"inputTableIds"`
	OutputTableID      *int64  `json:"outputTableId"`
	ManifestGeneration int64   `json:"manifestGeneration"`
}

func newCompactBody(res CompactResult) compactBody {
	b := compactBody{
		ProtocolVersion: protocolVersion, Status: "OK", Operation: "COMPACTION", Result: "NO_OP",
		InputTableIDs:      nonNil(res.InputTableIDs),
		OutputTableID:      res.OutputTableID,
		ManifestGeneration: res.ManifestGeneration,
	}
	if b.OutputTableID != nil {
		b.Result = "PUBLISHED"
	}
	return b
}

// storageStatus is the §24 body: protocolVersion, the engine's fields,
// then stats.
type storageStatus struct {
	ProtocolVersion int `json:"protocolVersion"`
	StorageStatus
	Stats stats.Snapshot `json:"stats"`
}

// storageStatusBody loads the engine status and the counters from one
// instant (stats.Counters.SnapshotWith) and normalises the status
// (StorageStatus doc). Two separate loads could pair a counter with a
// status from before or after it changed, e.g. flushPublications already
// counting a flush whose manifest generation the status does not show.
func (h *adminHandler) storageStatusBody() storageStatus {
	var snap StatusSnapshot
	counters := h.stats.SnapshotWith(func() { snap = h.status.Status() })
	return storageStatus{
		ProtocolVersion: protocolVersion,
		StorageStatus:   normalize(snap.Storage),
		Stats:           counters,
	}
}

// normalize returns st with every array non-nil and sorted by numeric ID
// (§24), and manifest.sstableCount equal to len(sstables). It copies the
// slices it sorts.
func normalize(st StorageStatus) StorageStatus {
	st.WALSegments = nonNil(slices.Clone(st.WALSegments))
	slices.SortFunc(st.WALSegments, func(a, b WALSegmentStatus) int { return cmp.Compare(a.SegmentID, b.SegmentID) })
	st.SSTables = nonNil(slices.Clone(st.SSTables))
	slices.SortFunc(st.SSTables, func(a, b SSTableStatus) int { return cmp.Compare(a.TableID, b.TableID) })
	st.Manifest.SSTableCount = int64(len(st.SSTables))
	st.Maintenance.InputTableIDs = nonNil(slices.Clone(st.Maintenance.InputTableIDs))
	slices.Sort(st.Maintenance.InputTableIDs)
	if st.ImmutableMemtable != nil {
		im := *st.ImmutableMemtable
		im.WALSegmentIDs = nonNil(slices.Clone(im.WALSegmentIDs))
		slices.Sort(im.WALSegmentIDs)
		st.ImmutableMemtable = &im
	}
	return st
}

// nonNil returns s, or an empty slice for nil, so JSON shows [] and never
// null (CLAUDE.md §10-I4).
func nonNil[T any](s []T) []T {
	if s == nil {
		return make([]T, 0)
	}
	return s
}

// nodeStatus is GET /admin/v1/status in the standalone profile (spec §24,
// PI §20.2). metadataRevision 0, metadataLeaderId null and role PRIMARY
// are compatibility placeholders, not a metadata layer.
type nodeStatus struct {
	ProtocolVersion   int               `json:"protocolVersion"`
	NodeID            string            `json:"nodeId"`
	NodeRole          string            `json:"nodeRole"`
	Lifecycle         string            `json:"lifecycle"`
	MetadataRevision  int64             `json:"metadataRevision"`
	MetadataLeaderID  *string           `json:"metadataLeaderId"`
	Partitions        []partitionStatus `json:"partitions"`
	StandaloneStorage standaloneStorage `json:"standaloneStorage"`
}

type partitionStatus struct {
	PartitionID          int64  `json:"partitionId"`
	Role                 string `json:"role"`
	Epoch                int64  `json:"epoch"`
	Ready                bool   `json:"ready"`
	LastAcceptedSequence int64  `json:"lastAcceptedSequence"`
	LastDurableSequence  int64  `json:"lastDurableSequence"`
}

type standaloneStorage struct {
	EngineMode             string `json:"engineMode"`
	ManifestGeneration     int64  `json:"manifestGeneration"`
	FlushedThroughSequence int64  `json:"flushedThroughSequence"`
	ActiveWALSegmentID     int64  `json:"activeWalSegmentId"`
	SSTableCount           int64  `json:"sstableCount"`
	WriteBackpressure      bool   `json:"writeBackpressure"`
}

// nodeStatusBody builds GET /admin/v1/status from the same snapshot shape
// as the storage status, so both agree within one answer.
func nodeStatusBody(snap StatusSnapshot) nodeStatus {
	st := normalize(snap.Storage)
	return nodeStatus{
		ProtocolVersion:  protocolVersion,
		NodeID:           st.NodeID,
		NodeRole:         "STORAGE",
		Lifecycle:        st.Lifecycle,
		MetadataRevision: 0,
		MetadataLeaderID: nil,
		Partitions: []partitionStatus{{
			PartitionID:          standalonePartitionID,
			Role:                 "PRIMARY",
			Epoch:                standaloneEpoch,
			Ready:                st.Lifecycle == LifecycleReady,
			LastAcceptedSequence: snap.LastAcceptedSequence,
			LastDurableSequence:  snap.LastDurableSequence,
		}},
		StandaloneStorage: standaloneStorage{
			EngineMode:             st.EngineMode,
			ManifestGeneration:     st.Manifest.ManifestGeneration,
			FlushedThroughSequence: st.Manifest.FlushedThroughSequence,
			ActiveWALSegmentID:     st.ActiveMemtable.WALSegmentID,
			SSTableCount:           st.Manifest.SSTableCount,
			WriteBackpressure:      st.WriteBackpressure,
		},
	}
}
