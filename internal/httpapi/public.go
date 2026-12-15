// Owner: Fića.
//
// public.go is the public KV API on port 8080 (PI §17–§18, CLAUDE.md §6):
// PUT, GET and DELETE /v1/kv/{key} and GET /v1/scan.
//
// The handler is its own dispatcher over r.URL.Path, with no
// http.ServeMux in front: ServeMux cleans the path and redirects the valid
// keys "." and ".." before any handler runs (CLAUDE.md §10-I1).
//
// Order for every request, all before the engine is touched (spec §9 step
// 1, CLAUDE.md §10-B1):
//
//	X-Request-Id → X-Request-Timeout-Ms → route and method → key, body or
//	scan parameters → lifecycle (503 unless READY) → deadline → engine
//
// A request that fails any check gets 400 and changes nothing. Validation
// comes before the lifecycle check: a malformed request is malformed in
// every state, and 400 tells the client not to retry it.

package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	kvPrefix = "/v1/kv/"
	scanPath = "/v1/scan"

	maxKeyLen   = 128
	maxValueLen = 262144 // decoded bytes (PI §18.1)
	// maxPutBody is above the Base64 size of the largest value (about
	// 350 KiB), so a value one byte over the maximum is decoded and gets
	// VALUE_TOO_LARGE; a larger body is cut off by http.MaxBytesReader and
	// gets VALUE_TOO_LARGE too, never 413 (CLAUDE.md §10-I7).
	maxPutBody = 512 << 10

	minScanLimit = 1
	maxScanLimit = 1000
)

// PublicConfig configures the port 8080 handler.
type PublicConfig struct {
	// Supply exactly one backend. Store serves standalone, Cluster serves storage nodes.
	Cluster *ClusterPublic
	Store   Store
	// Logger receives one "http.request" event per request. The slog
	// message is the stable event name and no "event" attribute is added:
	// the handler writes the message under the "event" key. It should
	// already carry nodeId (CLAUDE.md §10-I15). nil discards logs.
	Logger *slog.Logger
	// WithRequest, when set, derives the context passed to the engine for a
	// validated request. It is the one place that attaches the failpoint
	// filter attributes (requestId, partitionId) to the context; cmd/dlsm
	// wires it to the failpoint package (CLAUDE.md §10-J5). nil leaves the
	// context unchanged.
	WithRequest func(ctx context.Context, requestID string, partitionID int64) context.Context
	// RequestIDs assigns requestId when X-Request-Id is missing or
	// invalid. cmd/dlsm makes one per process and passes it to both ports,
	// so server IDs never repeat across 8080 and 8082. nil makes a private
	// generator, still unique across processes.
	RequestIDs *RequestIDs
}

type publicHandler struct {
	cluster     *ClusterPublic
	store       Store
	logger      *slog.Logger
	withRequest func(ctx context.Context, requestID string, partitionID int64) context.Context
	ids         *RequestIDs
}

// NewPublic returns the http.Handler for port 8080. It needs one backend.
func NewPublic(cfg PublicConfig) http.Handler {
	if (cfg.Store == nil) == (cfg.Cluster == nil) {
		panic("httpapi: supply one public backend")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	ids := cfg.RequestIDs
	if ids == nil {
		ids = NewRequestIDs()
	}
	return &publicHandler{cluster: cfg.Cluster, store: cfg.Store, logger: logger, withRequest: cfg.WithRequest, ids: ids}
}

type okResponse struct {
	Status      string `json:"status"`
	RequestID   string `json:"requestId"`
	PartitionID uint32 `json:"partitionId"`
	Epoch       uint64 `json:"epoch"`
}

// getResponse carries value as a Base64 string, not []byte: a copied empty
// value can be nil and would encode as null instead of "" (CLAUDE.md
// §10-I4).
type getResponse struct {
	Status      string `json:"status"`
	RequestID   string `json:"requestId"`
	Key         string `json:"key"`
	Value       string `json:"value"`
	PartitionID uint32 `json:"partitionId"`
	Epoch       uint64 `json:"epoch"`
}

type scanItem struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type observedPartition struct {
	PartitionID int64 `json:"partitionId"`
	Epoch       int64 `json:"epoch"`
}

type scanResponse struct {
	Status             string              `json:"status"`
	RequestID          string              `json:"requestId"`
	Items              []scanItem          `json:"items"`
	Count              int                 `json:"count"`
	ObservedPartitions []observedPartition `json:"observedPartitions"`
	PartitionID        int64               `json:"partitionId"`
	Epoch              int64               `json:"epoch"`
}

// outcome is what the request log records about one answer.
type outcome struct {
	partitionID, epoch uint64
	operation          string
	status             int
	code               string
}

func (h *publicHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The budget starts at receipt, before the body is read (PI §17.3);
	// time.Now carries a monotonic reading, so the deadline does too.
	received := time.Now()
	tw := &trackingWriter{ResponseWriter: w}
	requestID, idOK := h.ids.requestID(r)
	defer recoverPanic(r.Context(), h.logger, tw, requestID, true)
	out := h.serve(tw, r, requestID, idOK, received)
	h.logRequest(r.Context(), requestID, out, time.Since(received))
}

func (h *publicHandler) serve(w http.ResponseWriter, r *http.Request, requestID string, idOK bool, received time.Time) outcome {
	op := operationName(r)
	fail := func(e *apiError) outcome {
		if h.cluster != nil {
			// Validation and readiness precede hashing. There is no
			// known partition or epoch yet, including for invalid scans.
			writeJSON(w, e.status, requestID, true, errorEnvelope{Status: "ERROR", Code: e.code,
				RequestID: requestID, Message: e.message, Retryable: e.retryable})
		} else {
			writeError(w, requestID, true, e)
		}
		return outcome{operation: op, status: e.status, code: e.code}
	}
	if !idOK {
		return fail(invalidRequest("X-Request-Id must be 1 to 64 characters from [A-Za-z0-9._:-]."))
	}
	timeoutMs, ok := parseTimeout(r)
	if !ok {
		return fail(invalidRequest("X-Request-Timeout-Ms must be an integer from 100 to 10000."))
	}

	// Parse and validate everything before looking at the engine.
	var call func(ctx context.Context) outcome
	switch {
	case strings.HasPrefix(r.URL.Path, kvPrefix):
		key := r.URL.Path[len(kvPrefix):]
		if r.Method != http.MethodPut && r.Method != http.MethodGet && r.Method != http.MethodDelete {
			return fail(invalidRequest("Unsupported method for /v1/kv/{key}."))
		}
		if !validKey(key) {
			return fail(invalidRequest("The key must be 1 to 128 characters from [A-Za-z0-9._~-]."))
		}
		var value []byte
		if r.Method == http.MethodPut {
			var e *apiError
			value, e = readPutValue(w, r)
			if e != nil {
				return fail(e)
			}
		}
		switch {
		case h.cluster != nil:
			call = func(ctx context.Context) outcome { return h.routed(ctx, w, requestID, op, key, value) }
		case r.Method == http.MethodPut:
			call = func(ctx context.Context) outcome { return h.put(ctx, w, requestID, op, key, value) }
		case r.Method == http.MethodGet:
			call = func(ctx context.Context) outcome { return h.get(ctx, w, requestID, op, key) }
		default:
			call = func(ctx context.Context) outcome { return h.delete(ctx, w, requestID, op, key) }
		}
	case r.URL.Path == scanPath:
		if r.Method != http.MethodGet {
			return fail(invalidRequest("Unsupported method for /v1/scan."))
		}
		start, end, limit, e := parseScan(r.URL.RawQuery)
		if e != nil {
			return fail(e)
		}
		call = func(ctx context.Context) outcome { return h.scan(ctx, w, requestID, op, start, end, limit) }
	default:
		return fail(invalidRequest("Unknown route."))
	}

	if e := h.notReady(); e != nil {
		return fail(e)
	}
	ctx, cancel := context.WithDeadline(r.Context(), received.Add(time.Duration(timeoutMs)*time.Millisecond))
	defer cancel()
	if h.cluster == nil && h.withRequest != nil {
		ctx = h.withRequest(ctx, requestID, standalonePartitionID)
	}
	// The budget may already be spent reading a slow body. The engine checks
	// the deadline again before it assigns a sequence (CLAUDE.md §10-B9).
	if ctx.Err() != nil {
		return fail(engineAPIError(ctx.Err(), h.lifecycle))
	}
	return call(ctx)
}

// In a degraded cluster the partition handler still admits healthy
// partitions (CP2 REP-006). Node readiness remains false (§30.1).
func (h *publicHandler) notReady() *apiError {
	lc := h.lifecycle()
	if lc != LifecycleReady && !(h.cluster != nil && lc == "DEGRADED") {
		return notReadyError(lc)
	}
	return nil
}

// engineError turns an engine error into its answer (store.go, classify).
func (h *publicHandler) engineError(err error) *apiError {
	return engineAPIError(err, h.store.Lifecycle)
}

func (h *publicHandler) put(ctx context.Context, w http.ResponseWriter, requestID, op, key string, value []byte) outcome {
	if err := h.store.Put(ctx, []byte(key), value); err != nil {
		return h.failEngine(w, requestID, op, err)
	}
	return h.writeOK(w, requestID, op)
}

func (h *publicHandler) delete(ctx context.Context, w http.ResponseWriter, requestID, op, key string) outcome {
	if err := h.store.Delete(ctx, []byte(key)); err != nil {
		return h.failEngine(w, requestID, op, err)
	}
	return h.writeOK(w, requestID, op)
}

func (h *publicHandler) get(ctx context.Context, w http.ResponseWriter, requestID, op, key string) outcome {
	value, found, err := h.store.Get(ctx, []byte(key))
	if err != nil {
		return h.failEngine(w, requestID, op, err)
	}
	if !found {
		e := &apiError{status: http.StatusNotFound, code: "NOT_FOUND", message: "The key does not exist."}
		writeError(w, requestID, true, e)
		return outcome{operation: op, status: e.status, code: e.code}
	}
	writeJSON(w, http.StatusOK, requestID, true, getResponse{
		Status: "OK", RequestID: requestID, Key: key,
		Value:       base64.StdEncoding.EncodeToString(value),
		PartitionID: standalonePartitionID, Epoch: standaloneEpoch,
	})
	return outcome{operation: op, status: http.StatusOK}
}

func (h *publicHandler) scan(ctx context.Context, w http.ResponseWriter, requestID, op, start, end string, limit int) outcome {
	if h.cluster != nil {
		return h.cluster.scan(ctx, w, requestID, start, end, limit)
	}
	items := make([]scanItem, 0)
	err := h.store.Scan(ctx, []byte(start), []byte(end), limit, func(key, value []byte) {
		items = append(items, scanItem{Key: string(key), Value: base64.StdEncoding.EncodeToString(value)})
	})
	if err != nil {
		// All or nothing (PI §18.6): emitted items are dropped.
		return h.failEngine(w, requestID, op, err)
	}
	writeJSON(w, http.StatusOK, requestID, true, scanResponse{
		Status: "OK", RequestID: requestID, Items: items, Count: len(items),
		ObservedPartitions: []observedPartition{{PartitionID: standalonePartitionID, Epoch: standaloneEpoch}},
		PartitionID:        standalonePartitionID, Epoch: standaloneEpoch,
	})
	return outcome{operation: op, status: http.StatusOK}
}

func (h *publicHandler) writeOK(w http.ResponseWriter, requestID, op string) outcome {
	writeJSON(w, http.StatusOK, requestID, true, okResponse{
		Status: "OK", RequestID: requestID, PartitionID: standalonePartitionID, Epoch: standaloneEpoch,
	})
	return outcome{operation: op, status: http.StatusOK}
}

func (h *publicHandler) failEngine(w http.ResponseWriter, requestID, op string, err error) outcome {
	e := h.engineError(err)
	writeError(w, requestID, true, e)
	return outcome{operation: op, status: e.status, code: e.code}
}

// logRequest writes one event per request. It never logs values or the
// request body (PI §20.3).
func (h *publicHandler) logRequest(ctx context.Context, requestID string, out outcome, d time.Duration) {
	level := slog.LevelInfo
	if out.status >= 500 {
		level = slog.LevelError
	}
	attrs := []slog.Attr{
		slog.String("requestId", requestID),
		slog.Uint64("partitionId", out.partitionID),
		slog.Uint64("epoch", out.epoch),
		slog.String("operation", out.operation),
		slog.Int("httpStatus", out.status),
		slog.Int64("durationMs", d.Milliseconds()),
	}
	if out.code != "" {
		attrs = append(attrs, slog.String("code", out.code))
	}
	h.logger.LogAttrs(ctx, level, "http.request", attrs...)
}

// operationName names the operation for the log; it does not validate.
func operationName(r *http.Request) string {
	switch {
	case r.URL.Path == scanPath && r.Method == http.MethodGet:
		return "SCAN"
	case strings.HasPrefix(r.URL.Path, kvPrefix):
		switch r.Method {
		case http.MethodPut, http.MethodGet, http.MethodDelete:
			return r.Method
		}
	}
	return "UNKNOWN"
}

// validKey reports whether key has 1..128 characters from [A-Za-z0-9._~-]
// (PI §18.1). "." and ".." are valid keys.
func validKey(key string) bool {
	if len(key) == 0 || len(key) > maxKeyLen {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == '~', c == '-':
		default:
			return false
		}
	}
	return true
}

// readPutValue reads {"value":"<Base64>"} and returns the decoded bytes.
// The whole body is decoded with one json.Unmarshal, which rejects anything
// after the object; unknown fields are ignored (PI §17.4). The object is
// decoded into a map, not a struct, because struct decoding matches field
// names case-insensitively and would accept "Value" or "VALUE" in place of
// the missing required "value". value is a *string, so a missing field and
// null are both rejected. CR and LF are rejected explicitly, because the
// Base64 decoder skips them even in strict mode; Strict also rejects
// non-zero padding bits (CLAUDE.md §10-I6).
func readPutValue(w http.ResponseWriter, r *http.Request) ([]byte, *apiError) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPutBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return nil, &apiError{status: http.StatusBadRequest, code: "VALUE_TOO_LARGE", message: "The value exceeds 262144 bytes."}
		}
		return nil, invalidRequest("The request body could not be read.")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, invalidRequest(`The body must be a JSON object {"value":"<Base64>"}.`)
	}
	var encoded *string
	raw, ok := fields["value"]
	if !ok || json.Unmarshal(raw, &encoded) != nil || encoded == nil {
		return nil, invalidRequest(`The field "value" is required and must be a string.`)
	}
	if strings.ContainsAny(*encoded, "\r\n") {
		return nil, invalidRequest("The value must be standard padded Base64 without line breaks.")
	}
	value, err := base64.StdEncoding.Strict().DecodeString(*encoded)
	if err != nil {
		return nil, invalidRequest("The value must be standard padded Base64 without line breaks.")
	}
	if len(value) > maxValueLen {
		return nil, &apiError{status: http.StatusBadRequest, code: "VALUE_TOO_LARGE", message: "The value exceeds 262144 bytes."}
	}
	return value, nil
}

// parseScan validates start, end and limit (PI §18.1, CLAUDE.md §10-I10):
// each exactly once, start and end valid keys with start < end by bytes,
// limit a plain decimal 1..1000. Unknown parameters are ignored.
func parseScan(rawQuery string) (start, end string, limit int, e *apiError) {
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return "", "", 0, invalidRequest("The query string is malformed.")
	}
	one := func(name string) (string, bool) {
		vals := q[name]
		if len(vals) != 1 {
			return "", false
		}
		return vals[0], true
	}
	start, okStart := one("start")
	end, okEnd := one("end")
	if !okStart || !okEnd || !validKey(start) || !validKey(end) {
		return "", "", 0, invalidRequest("start and end must each be given once as valid keys.")
	}
	if start >= end {
		return "", "", 0, invalidRequest("start must be smaller than end.")
	}
	ls, ok := one("limit")
	if !ok || len(ls) == 0 || len(ls) > 9 { // 9 digits cannot overflow int
		return "", "", 0, invalidRequest("limit must be an integer from 1 to 1000.")
	}
	for i := 0; i < len(ls); i++ {
		if ls[i] < '0' || ls[i] > '9' {
			return "", "", 0, invalidRequest("limit must be an integer from 1 to 1000.")
		}
		limit = limit*10 + int(ls[i]-'0')
	}
	if limit < minScanLimit || limit > maxScanLimit {
		return "", "", 0, invalidRequest("limit must be an integer from 1 to 1000.")
	}
	return start, end, limit, nil
}
