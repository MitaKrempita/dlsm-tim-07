// Owner: Fića.
//
// rule.go defines the body of PUT /admin/v1/failpoints/{token}, its
// defaults and its validation (File 01 §21.1, spec §26.1, DESIGN.md
// "internal/failpoint"). Every rejection is a *ValidationError, which the
// HTTP layer maps to 400 INVALID_REQUEST. Unknown top-level fields are
// ignored (File 01 §17.4), but an unknown key in filters is rejected: an
// ignored filter would fire on the first operation instead of the
// intended one. Keys match exactly (case-sensitive), and a duplicate key
// in the body, in filters or in parameters is rejected.

package failpoint

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
)

// Defaults for omitted fields (DESIGN.md; team baseline, Fića).
const (
	DefaultAfterHits      = 0
	DefaultMaxTriggers    = 1
	DefaultPauseTimeoutMs = 30000
	DefaultErrorCode      = "INJECTED_IO_ERROR"
)

// Upper bounds. maxPauseTimeoutMs keeps the timeout far from overflowing
// time.Duration; maxPrefixBytes is the largest WAL frame minus one. The
// largest frame is the version 2 record of a replica engine, 262354 bytes
// (version 1 plus the 52-byte operation identity, CP2 §12.1, FORMAT.md);
// a standalone version 1 frame is at most 262302 bytes (CLAUDE.md §6). A
// prefix that does not fit the frame at hand does not trigger (prefix.go).
// The WAL package is not imported, because it calls into this one.
const (
	maxPauseTimeoutMs = math.MaxInt32
	maxPrefixBytes    = 262354 - 1
	maxPartitionID    = math.MaxInt32
)

// MaxRequestIDLength is the X-Request-Id limit (File 01 §17.2).
const MaxRequestIDLength = 64

// ValidRequestID reports whether s is a valid X-Request-Id: 1..64
// characters from [A-Za-z0-9._:-] (File 01 §17.2, CLAUDE.md §6). It is the
// project's only definition of that alphabet: the public API, this
// registry and the test harness all call it. Tokens, request ID filters
// and error codes use the same alphabet so they are safe in a URL path
// segment and in logs.
func ValidRequestID(s string) bool {
	if len(s) == 0 || len(s) > MaxRequestIDLength {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// Filters are the optional attributes an arrival must match. A nil field
// is an omitted filter and accepts anything.
type Filters struct {
	RequestID   *string `json:"requestId,omitempty"`
	PartitionID *int    `json:"partitionId,omitempty"`
}

// Parameters carries per-name arguments. Only wal.after-record-prefix has
// one: the length of the frame prefix written before the action.
type Parameters struct {
	PrefixBytes *int `json:"prefixBytes,omitempty"`
}

// Rule is a validated rule with every default applied. Its JSON form is
// the PUT body with all fields present.
type Rule struct {
	Name           string     `json:"name"`
	Action         Action     `json:"action"`
	AfterHits      int64      `json:"afterHits"`
	MaxTriggers    int64      `json:"maxTriggers"`
	Filters        Filters    `json:"filters"`
	ErrorCode      string     `json:"errorCode"`
	PauseTimeoutMs int64      `json:"pauseTimeoutMs"`
	Parameters     Parameters `json:"parameters"`
}

// ValidationError rejects a rule, a token or a bootstrap value. It maps to
// 400 INVALID_REQUEST.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string {
	if e.Field == "" {
		return "failpoint: invalid rule: " + e.Reason
	}
	return fmt.Sprintf("failpoint: invalid %s: %s", e.Field, e.Reason)
}

func invalid(field, format string, args ...any) *ValidationError {
	return &ValidationError{Field: field, Reason: fmt.Sprintf(format, args...)}
}

// ruleWire holds the PUT body fields. Pointers and raw messages tell an
// omitted or null field apart from a zero value (CLAUDE.md §10-E14). It is
// filled by exact key from decodeObject, never by json.Unmarshal of the
// whole body, whose field matching ignores case.
type ruleWire struct {
	Name           *string         `json:"name"`
	Action         *string         `json:"action"`
	AfterHits      *int64          `json:"afterHits"`
	MaxTriggers    *int64          `json:"maxTriggers"`
	Filters        json.RawMessage `json:"filters"`
	ErrorCode      *string         `json:"errorCode"`
	PauseTimeoutMs *int64          `json:"pauseTimeoutMs"`
	Parameters     json.RawMessage `json:"parameters"`
}

// ParseRule decodes and validates a PUT body and applies defaults. The
// whole body must be one JSON object with nothing after it. Field names
// are exact and case-sensitive: "Name" or "AfterHits" is an unknown field
// and is ignored. A duplicate key is rejected.
func ParseRule(body []byte) (Rule, error) {
	m, err := decodeObject(body, "body")
	if err != nil {
		return Rule{}, err
	}
	var w ruleWire
	for _, f := range []struct {
		key string
		dst any
	}{
		{"name", &w.Name},
		{"action", &w.Action},
		{"afterHits", &w.AfterHits},
		{"maxTriggers", &w.MaxTriggers},
		{"errorCode", &w.ErrorCode},
		{"pauseTimeoutMs", &w.PauseTimeoutMs},
	} {
		if v, ok := m[f.key]; ok {
			if err := json.Unmarshal(v, f.dst); err != nil {
				return Rule{}, invalid(f.key, "%v", err)
			}
		}
	}
	w.Filters, w.Parameters = m["filters"], m["parameters"]
	return w.rule()
}

// decodeObject decodes one JSON object into its members keyed by the
// exact (unescaped) key. A key that appears twice is rejected instead of
// the last occurrence silently winning. field names the object in errors.
func decodeObject(raw []byte, field string) (map[string]json.RawMessage, error) {
	if !json.Valid(raw) {
		return nil, invalid(field, "is not valid JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, invalid(field, "must be a JSON object")
	}
	m := make(map[string]json.RawMessage)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, invalid(field, "%v", err)
		}
		key, ok := tok.(string)
		if !ok {
			return nil, invalid(field, "must be a JSON object")
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, invalid(field, "%v", err)
		}
		if _, dup := m[key]; dup {
			return nil, invalid(field, "duplicate key %q", key)
		}
		m[key] = v
	}
	return m, nil
}

// absent reports whether a raw field was omitted or null. JSON null means
// "not set" for every optional field.
func absent(raw json.RawMessage) bool {
	return len(raw) == 0 || bytes.Equal(raw, []byte("null"))
}

func (w ruleWire) rule() (Rule, error) {
	r := Rule{
		AfterHits:      DefaultAfterHits,
		MaxTriggers:    DefaultMaxTriggers,
		ErrorCode:      DefaultErrorCode,
		PauseTimeoutMs: DefaultPauseTimeoutMs,
	}
	if w.Name == nil {
		return Rule{}, invalid("name", "is required")
	}
	if w.Action == nil {
		return Rule{}, invalid("action", "is required")
	}
	r.Name, r.Action = *w.Name, Action(*w.Action)
	if w.AfterHits != nil {
		r.AfterHits = *w.AfterHits
	}
	if w.MaxTriggers != nil {
		r.MaxTriggers = *w.MaxTriggers
	}
	if w.ErrorCode != nil {
		r.ErrorCode = *w.ErrorCode
	}
	if w.PauseTimeoutMs != nil {
		r.PauseTimeoutMs = *w.PauseTimeoutMs
	}
	if !absent(w.Filters) {
		f, err := parseFilters(w.Filters)
		if err != nil {
			return Rule{}, err
		}
		r.Filters = f
	}
	if !absent(w.Parameters) {
		p, err := parseParameters(w.Parameters)
		if err != nil {
			return Rule{}, err
		}
		r.Parameters = p
	}
	if err := r.Validate(); err != nil {
		return Rule{}, err
	}
	return r, nil
}

// parseFilters accepts only the CP1 filter keys; null for a key means the
// filter is omitted.
func parseFilters(raw json.RawMessage) (Filters, error) {
	m, err := decodeObject(raw, "filters")
	if err != nil {
		return Filters{}, err
	}
	var f Filters
	for k, v := range m {
		switch k {
		case "requestId":
			if absent(v) {
				continue
			}
			var id string
			if err := json.Unmarshal(v, &id); err != nil {
				return Filters{}, invalid("filters.requestId", "must be a string")
			}
			f.RequestID = &id
		case "partitionId":
			if absent(v) {
				continue
			}
			var p int64
			if err := json.Unmarshal(v, &p); err != nil {
				return Filters{}, invalid("filters.partitionId", "must be an integer")
			}
			if p < 0 || p > maxPartitionID {
				return Filters{}, invalid("filters.partitionId", "out of range 0..%d", maxPartitionID)
			}
			pi := int(p)
			f.PartitionID = &pi
		default:
			return Filters{}, invalid("filters", "unknown key %q", k)
		}
	}
	return f, nil
}

// parseParameters reads prefixBytes and ignores other keys.
func parseParameters(raw json.RawMessage) (Parameters, error) {
	m, err := decodeObject(raw, "parameters")
	if err != nil {
		return Parameters{}, err
	}
	var p Parameters
	if v, ok := m["prefixBytes"]; ok && !absent(v) {
		var n int64
		if err := json.Unmarshal(v, &n); err != nil {
			return Parameters{}, invalid("parameters.prefixBytes", "must be an integer")
		}
		if n < 1 || n > maxPrefixBytes {
			return Parameters{}, invalid("parameters.prefixBytes", "out of range 1..%d", maxPrefixBytes)
		}
		ni := int(n)
		p.PrefixBytes = &ni
	}
	return p, nil
}

// Validate checks a rule whose defaults are already applied.
func (r Rule) Validate() error {
	if _, ok := lookup(r.Name); !ok {
		return invalid("name", "%q is not in the catalog", r.Name)
	}
	switch r.Action {
	case ActionPause, ActionCrash, ActionIOError, ActionReturnError:
	default:
		return invalid("action", "unknown action %q", r.Action)
	}
	if !Supports(r.Name, r.Action) {
		return invalid("action", "%s is not supported at %s", r.Action, r.Name)
	}
	if r.AfterHits < 0 {
		return invalid("afterHits", "must be >= 0")
	}
	if r.MaxTriggers < 1 {
		return invalid("maxTriggers", "must be >= 1")
	}
	if r.PauseTimeoutMs < 1 || r.PauseTimeoutMs > maxPauseTimeoutMs {
		return invalid("pauseTimeoutMs", "out of range 1..%d", maxPauseTimeoutMs)
	}
	if !ValidRequestID(r.ErrorCode) {
		return invalid("errorCode", "must match [A-Za-z0-9._:-]{1,64}")
	}
	if r.Filters.RequestID != nil && !ValidRequestID(*r.Filters.RequestID) {
		return invalid("filters.requestId", "is not a valid X-Request-Id")
	}
	if r.Filters.PartitionID != nil && (*r.Filters.PartitionID < 0 || *r.Filters.PartitionID > maxPartitionID) {
		return invalid("filters.partitionId", "out of range 0..%d", maxPartitionID)
	}
	if pb := r.Parameters.PrefixBytes; pb != nil && (*pb < 1 || *pb > maxPrefixBytes) {
		return invalid("parameters.prefixBytes", "out of range 1..%d", maxPrefixBytes)
	}
	if r.Name == PrefixFailpoint && r.Parameters.PrefixBytes == nil {
		return invalid("parameters.prefixBytes", "is required for %s", PrefixFailpoint)
	}
	return nil
}

// ValidateToken checks a caller-chosen token. "." and ".." are refused
// because HTTP routers and clients rewrite them in a path, and "catalog"
// because /admin/v1/failpoints/catalog is the catalog route: a rule under
// that token, armed by PUT or by bootstrap, could not be read or released
// through its token endpoint (spec §26.3).
func ValidateToken(token string) error {
	if !ValidRequestID(token) || token == "." || token == ".." || token == "catalog" {
		return invalid("token", "must match [A-Za-z0-9._:-]{1,64} and not be ., .. or catalog")
	}
	return nil
}

// IsValidation reports whether err rejects client input (400
// INVALID_REQUEST).
func IsValidation(err error) bool {
	var v *ValidationError
	return errors.As(err, &v)
}
