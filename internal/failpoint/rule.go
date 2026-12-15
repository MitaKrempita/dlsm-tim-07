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

	"dlsm/internal/protocol"
)

// Defaults for omitted fields (DESIGN.md; team baseline, Fića).
const (
	DefaultAfterHits      = 0
	DefaultMaxTriggers    = 1
	DefaultPauseTimeoutMs = 30000
	DefaultErrorCode      = "INJECTED_IO_ERROR"
)

// Upper bounds. maxPauseTimeoutMs keeps the timeout far from overflowing
// time.Duration; maxPrefixBytes is the largest WAL frame (CLAUDE.md §6,
// 262302 bytes) minus one. The WAL package is not imported, because it
// calls into this one.
const (
	maxPauseTimeoutMs     = math.MaxInt32
	maxPrefixBytes        = 262302 - 1
	maxReplicaPrefixBytes = 262354 - 1 // WAL v2 adds 52 identity bytes
	maxPartitionID        = math.MaxInt32
)

// MaxRequestIDLength is the X-Request-Id limit (File 01 §17.2).
const MaxRequestIDLength = 64

// ValidRequestID reports whether s is a valid X-Request-Id: 1..64
// characters from [A-Za-z0-9._:-] (File 01 §17.2, CLAUDE.md §6). It is the
// shared definition used by the public API and this registry. Tokens, request ID filters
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
	RequestID   *string               `json:"requestId,omitempty"`
	PartitionID *int                  `json:"partitionId,omitempty"`
	NodeID      *string               `json:"nodeId,omitempty"`
	RecordType  *string               `json:"recordType,omitempty"`
	OperationID *protocol.OperationID `json:"operationId,omitempty"`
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

// clone keeps active rules independent of the caller's input and of every
// token status returned to a caller after the registry unlocks.
func (r Rule) clone() Rule {
	r.Filters.RequestID = cloneOptional(r.Filters.RequestID)
	r.Filters.PartitionID = cloneOptional(r.Filters.PartitionID)
	r.Filters.NodeID = cloneOptional(r.Filters.NodeID)
	r.Filters.RecordType = cloneOptional(r.Filters.RecordType)
	r.Filters.OperationID = cloneOptional(r.Filters.OperationID)
	r.Parameters.PrefixBytes = cloneOptional(r.Parameters.PrefixBytes)
	return r
}

func cloneOptional[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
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
// filled by exact key from DecodeObject, never by json.Unmarshal of the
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
	return parseRule(body, maxPrefixBytes)
}

// ParseRule applies the WAL bound for the process profile.
func (r *Registry) ParseRule(body []byte) (Rule, error) {
	return parseRule(body, r.prefixLimit())
}

func (r *Registry) prefixLimit() int {
	if r.nodeID != "" {
		return maxReplicaPrefixBytes
	}
	return maxPrefixBytes
}

func parseRule(body []byte, prefixLimit int) (Rule, error) {
	m, err := DecodeObject(body, "body")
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
	return w.rule(prefixLimit)
}

// DecodeObject decodes one JSON object into its members keyed by the
// exact (unescaped) key. A key that appears twice is rejected instead of
// the last occurrence silently winning. field names the object in errors.
func DecodeObject(raw []byte, field string) (map[string]json.RawMessage, error) {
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

func (w ruleWire) rule(prefixLimit int) (Rule, error) {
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
	if r.Action == ActionReturnError {
		r.ErrorCode = protocol.CodeInternalError
	}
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
	if err := r.validate(prefixLimit); err != nil {
		return Rule{}, err
	}
	return r, nil
}

// A null filter is omitted. operationId uses the protocol tuple, including
// an explicit partitionId even when the partition is zero.
func parseFilters(raw json.RawMessage) (Filters, error) {
	m, err := DecodeObject(raw, "filters")
	if err != nil {
		return Filters{}, err
	}
	var f Filters
	for k, v := range m {
		switch k {
		case "requestId", "nodeId", "recordType":
			var value *string
			if err := json.Unmarshal(v, &value); err != nil {
				return Filters{}, invalid("filters."+k, "must be a string")
			}
			switch k {
			case "requestId":
				f.RequestID = value
			case "nodeId":
				f.NodeID = value
			case "recordType":
				f.RecordType = value
			}
		case "operationId":
			if absent(v) {
				continue
			}
			fields, err := DecodeObject(v, "filters.operationId")
			if err != nil {
				return Filters{}, err
			}
			var id protocol.OperationID
			if len(fields) != 3 || absent(fields["partitionId"]) || absent(fields["epoch"]) ||
				absent(fields["partitionSequence"]) || json.Unmarshal(v, &id) != nil {
				return Filters{}, invalid("filters.operationId", "expected partitionId, epoch and partitionSequence")
			}
			f.OperationID = &id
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
	m, err := DecodeObject(raw, "parameters")
	if err != nil {
		return Parameters{}, err
	}
	var p Parameters
	if v, ok := m["prefixBytes"]; ok && !absent(v) {
		var n int
		if err := json.Unmarshal(v, &n); err != nil {
			return Parameters{}, invalid("parameters.prefixBytes", "must be an integer")
		}
		p.PrefixBytes = &n
	}
	return p, nil
}

// Validate checks a rule whose defaults are already applied.
func (r Rule) Validate() error {
	return r.validate(maxPrefixBytes)
}

func (r Rule) validate(prefixLimit int) error {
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
	if r.Action == ActionReturnError && r.ErrorCode != protocol.CodeInternalError {
		return invalid("errorCode", "RETURN_ERROR requires INTERNAL_ERROR")
	}
	if node := r.Filters.NodeID; node != nil {
		switch *node {
		case "meta-1", "meta-2", "meta-3", "storage-1", "storage-2", "storage-3", "storage-4", "storage-5":
		default:
			return invalid("filters.nodeId", "expected a cluster node")
		}
	}
	if kind := r.Filters.RecordType; kind != nil && *kind != "PREPARE" && *kind != "COMMIT" && *kind != "APPLIED" {
		return invalid("filters.recordType", "expected PREPARE, COMMIT or APPLIED")
	}
	if id := r.Filters.OperationID; id != nil {
		if err := id.Validate(); err != nil {
			return invalid("filters.operationId", "%v", err)
		}
		if p := r.Filters.PartitionID; p != nil && *p != int(id.PartitionID) {
			return invalid("filters.partitionId", "conflicts with operationId")
		}
	}
	if r.Filters.RequestID != nil && !ValidRequestID(*r.Filters.RequestID) {
		return invalid("filters.requestId", "is not a valid X-Request-Id")
	}
	if r.Filters.PartitionID != nil && (*r.Filters.PartitionID < 0 || *r.Filters.PartitionID > maxPartitionID) {
		return invalid("filters.partitionId", "out of range 0..%d", maxPartitionID)
	}
	if pb := r.Parameters.PrefixBytes; pb != nil && (*pb < 1 || *pb > prefixLimit) {
		return invalid("parameters.prefixBytes", "out of range 1..%d", prefixLimit)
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
