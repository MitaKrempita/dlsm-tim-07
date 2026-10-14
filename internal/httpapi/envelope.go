// Owner: Fića.
//
// envelope.go holds what both ports share: the success and error envelopes
// (PI §18.7, CLAUDE.md §6), header validation for X-Request-Id and
// X-Request-Timeout-Ms (PI §17.2, §17.3), server-assigned request IDs and the
// panic guard (CLAUDE.md §10-I2). Every answer is written once, as JSON, by
// writeJSON; nothing here writes text/plain.
//
// partitionId and epoch are plain int64 fields without omitempty, so the
// standalone values 0 and 0 are always present (CLAUDE.md §10-I3).

package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"sync/atomic"
)

const (
	headerRequestID = "X-Request-Id"
	headerTimeout   = "X-Request-Timeout-Ms"

	defaultTimeoutMs = 5000
	minTimeoutMs     = 100
	maxTimeoutMs     = 10000
	maxRequestIDLen  = 64
)

// Standalone compatibility values (CLAUDE.md §6). CP1 has one artificial
// partition 0 at epoch 0; they are API placeholders, not metadata.
const (
	standalonePartitionID int64 = 0
	standaloneEpoch       int64 = 0
)

type errorEnvelope struct {
	Status      string `json:"status"`
	Code        string `json:"code"`
	Message     string `json:"message"`
	RequestID   string `json:"requestId"`
	Retryable   bool   `json:"retryable"`
	PartitionID int64  `json:"partitionId"`
	Epoch       int64  `json:"epoch"`
}

// apiError is one error answer. It never carries the text of an internal
// error: messages are fixed sentences without paths (PI §17.4).
type apiError struct {
	status    int
	code      string
	message   string
	retryable bool
}

func invalidRequest(message string) *apiError {
	return &apiError{status: http.StatusBadRequest, code: "INVALID_REQUEST", message: message}
}

// RequestIDs assigns IDs to requests that came without a valid
// X-Request-Id. A process makes one with NewRequestIDs and passes the same
// pointer to the handlers of both ports, so an ID is never handed out twice
// within a process; the random prefix keeps IDs of different processes
// (restarts) apart. It is never a package variable.
type RequestIDs struct {
	prefix string // "srv-<16 hex digits>-", random per generator
	next   atomic.Int64
}

// NewRequestIDs returns a generator with a fresh random prefix from
// crypto/rand. IDs look like "srv-3f9c0a1b7e2d4c55-1": at most
// 4+16+1+19 = 40 characters from [A-Za-z0-9._:-], so a server ID is itself
// a valid X-Request-Id (PI §17.2).
func NewRequestIDs() *RequestIDs {
	var b [8]byte
	_, _ = rand.Read(b[:]) // never returns an error; it crashes the program instead
	return &RequestIDs{prefix: "srv-" + hex.EncodeToString(b[:]) + "-"}
}

// assign returns the next server ID: the prefix, then 1, 2, and so on.
func (g *RequestIDs) assign() string {
	return g.prefix + strconv.FormatInt(g.next.Add(1), 10)
}

// validRequestID reports whether id has 1..64 characters from
// [A-Za-z0-9._:-] (PI §17.2).
func validRequestID(id string) bool {
	if len(id) == 0 || len(id) > maxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// requestID returns the client's X-Request-Id when exactly one valid value
// was sent. Otherwise it returns a server-assigned ID and ok == false; the
// invalid client value is never echoed (CLAUDE.md §10-I9).
func (g *RequestIDs) requestID(r *http.Request) (id string, ok bool) {
	vals := r.Header.Values(headerRequestID)
	if len(vals) == 1 && validRequestID(vals[0]) {
		return vals[0], true
	}
	return g.assign(), false
}

// parseTimeout returns the request budget in milliseconds: 5000 when the
// header is absent, otherwise a plain decimal 100..10000. A sign, spaces,
// units or a second header value are invalid (PI §17.3).
func parseTimeout(r *http.Request) (int64, bool) {
	vals := r.Header.Values(headerTimeout)
	switch len(vals) {
	case 0:
		return defaultTimeoutMs, true
	case 1:
	default:
		return 0, false
	}
	v := vals[0]
	if len(v) == 0 || len(v) > 9 { // 9 digits cannot overflow int64
		return 0, false
	}
	var ms int64
	for i := 0; i < len(v); i++ {
		if v[i] < '0' || v[i] > '9' {
			return 0, false
		}
		ms = ms*10 + int64(v[i]-'0')
	}
	if ms < minTimeoutMs || ms > maxTimeoutMs {
		return 0, false
	}
	return ms, true
}

// trackingWriter remembers whether a response was started, so the panic
// guard does not write a second one.
type trackingWriter struct {
	http.ResponseWriter
	wrote bool
}

func (w *trackingWriter) WriteHeader(status int) {
	w.wrote = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *trackingWriter) Write(b []byte) (int, error) {
	w.wrote = true
	return w.ResponseWriter.Write(b)
}

// writeJSON writes one complete JSON answer. publicPort adds
// Cache-Control: no-store (PI §17.4). The effective request ID is also
// returned in the X-Request-Id header.
func writeJSON(w http.ResponseWriter, status int, requestID string, publicPort bool, body any) {
	b, err := json.Marshal(body)
	if err != nil {
		// Only typed structs of strings, numbers and slices are encoded
		// here, so this is a programming error.
		panic(fmt.Sprintf("httpapi: encode response: %v", err))
	}
	b = append(b, '\n')
	h := w.Header()
	h.Set("Content-Type", "application/json")
	if publicPort {
		h.Set("Cache-Control", "no-store")
	}
	h.Set(headerRequestID, requestID)
	h.Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(status)
	_, _ = w.Write(b) // a client that went away is not an error of ours
}

func writeError(w http.ResponseWriter, requestID string, publicPort bool, e *apiError) {
	writeJSON(w, e.status, requestID, publicPort, errorEnvelope{
		Status:      "ERROR",
		Code:        e.code,
		Message:     e.message,
		RequestID:   requestID,
		Retryable:   e.retryable,
		PartitionID: standalonePartitionID,
		Epoch:       standaloneEpoch,
	})
}

// recoverPanic turns a panic in a handler into 500 INTERNAL_ERROR without a
// stack or paths in the response; the stack goes to the log (CLAUDE.md
// §10-I2). Without it net/http would drop the connection and print the
// stack as text. http.ErrAbortHandler keeps its meaning and is re-raised.
// A panic on the write path after a sequence was assigned is the engine's
// to turn into FAILED (CLAUDE.md §10-H5); the HTTP layer only answers.
func recoverPanic(ctx context.Context, logger *slog.Logger, w *trackingWriter, requestID string, publicPort bool) {
	v := recover()
	if v == nil {
		return
	}
	if v == http.ErrAbortHandler {
		panic(v)
	}
	logger.LogAttrs(ctx, slog.LevelError, "http.panic",
		slog.String("requestId", requestID),
		slog.Int64("partitionId", standalonePartitionID),
		slog.Int64("epoch", standaloneEpoch),
		slog.String("code", "INTERNAL_ERROR"),
		slog.String("panic", fmt.Sprint(v)),
		slog.String("stack", string(debug.Stack())),
	)
	if !w.wrote {
		writeError(w, requestID, publicPort, &apiError{
			status: http.StatusInternalServerError, code: "INTERNAL_ERROR", message: classInternal.message,
		})
	}
}
