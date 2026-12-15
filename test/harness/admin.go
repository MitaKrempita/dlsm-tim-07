// Owner: Fića.
//
// admin.go wraps the admin port (8082): the failpoint control API (spec
// File 01 §21.1, spec §26), storage status (spec §24), manual flush and
// compaction (spec §23.1, §23.2) and the counter reset (spec §24.1).
// Responses are decoded into typed structs with only the fields scenarios
// read (CLAUDE.md §10-I12); unknown fields are ignored.
//
// Each helper returns the typed body, the raw Result and an error. The
// error is non-nil unless the call produced HTTP 200 with a valid JSON
// body, but the Result is always returned so a scenario can assert a 503,
// 504 or 500 itself.

package harness

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
)

// Failpoint actions.
const (
	ActionPause       = "PAUSE"
	ActionCrash       = "CRASH"
	ActionIOError     = "IO_ERROR"
	ActionReturnError = "RETURN_ERROR"
)

// Token states (spec File 01 §21.1).
const (
	TokenArmed     = "ARMED"
	TokenTriggered = "TRIGGERED"
	TokenReleased  = "RELEASED"
	TokenExhausted = "EXHAUSTED"
	TokenUnknown   = "UNKNOWN"
)

// FailpointRule is the body of PUT /admin/v1/failpoints/{token} and, with
// Token set, one bootstrap rule (spec §26.3). Omitted pointer fields take
// the server defaults; a set Filters.PartitionID of 0 is a real filter.
type FailpointRule struct {
	Token          string               `json:"token,omitempty"`
	Name           string               `json:"name"`
	Action         string               `json:"action"`
	AfterHits      *int64               `json:"afterHits,omitempty"`
	MaxTriggers    *int64               `json:"maxTriggers,omitempty"`
	Filters        *FailpointFilters    `json:"filters,omitempty"`
	ErrorCode      string               `json:"errorCode,omitempty"`
	PauseTimeoutMs *int64               `json:"pauseTimeoutMs,omitempty"`
	Parameters     *FailpointParameters `json:"parameters,omitempty"`
}

// FailpointFilters restrict which arrivals count. Nil accepts any value.
type FailpointFilters struct {
	RequestID   *string      `json:"requestId,omitempty"`
	PartitionID *int64       `json:"partitionId,omitempty"`
	NodeID      *string      `json:"nodeId,omitempty"`
	RecordType  *string      `json:"recordType,omitempty"`
	OperationID *OperationID `json:"operationId,omitempty"`
}

// FailpointParameters carries hook-specific parameters.
type FailpointParameters struct {
	// PrefixBytes is the cut point for wal.after-record-prefix.
	PrefixBytes *int64 `json:"prefixBytes,omitempty"`
}

// JournalRecord is a snapshot at the journal hook. BytesWritten reports
// writes completed before this hook. Only successful Sync proves Forced.
type JournalRecord struct {
	Offset          int64       `json:"offset"`
	Length          int         `json:"length"`
	RecordType      string      `json:"recordType"`
	OperationID     OperationID `json:"operationId"`
	OperationDigest string      `json:"operationDigest"`
	BytesWritten    int         `json:"bytesWritten"`
	Forced          bool        `json:"forced"`
}

// Missing zero-valued fields cannot attest to a pre-append failure.
func (j *JournalRecord) UnmarshalJSON(raw []byte) error {
	type plain JournalRecord
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, name := range []string{"offset", "length", "recordType", "operationId", "operationDigest", "bytesWritten", "forced"} {
		if len(fields[name]) == 0 || string(fields[name]) == "null" {
			return fmt.Errorf("missing journal evidence %s", name)
		}
	}
	return json.Unmarshal(raw, (*plain)(j))
}

type RouteSnapshot struct {
	RequestID        string  `json:"requestId"`
	PartitionID      *uint32 `json:"partitionId"`
	MetadataRevision uint64  `json:"metadataRevision"`
	Epoch            uint64  `json:"epoch"`
	PrimaryNodeID    string  `json:"primaryNodeId"`
}

// TokenStatus is the body of GET /admin/v1/failpoints/{token}. The field
// names are the harness's expectation of internal/failpoint (DESIGN.md,
// "test/harness").
type TokenStatus struct {
	PausedOperations  *int           `json:"pausedOperations,omitempty"`
	PauseTimeouts     *int64         `json:"pauseTimeouts,omitempty"`
	LastRoute         *RouteSnapshot `json:"lastRoute,omitempty"`
	LastJournalRecord *JournalRecord `json:"lastJournalRecord,omitempty"`
	Token             string         `json:"token"`
	State             string         `json:"state"`
	Name              string         `json:"name"`
	Action            string         `json:"action"`
	Hits              int64          `json:"hits"`
	TriggerCount      int64          `json:"triggerCount"`
	PrefixBytes       *int64         `json:"prefixBytes,omitempty"`
	FrameLength       *int64         `json:"frameLength,omitempty"`
}

// Reached reports whether the state proves the hook was reached.
func (s TokenStatus) Reached() bool {
	return s.State == TokenTriggered || s.State == TokenReleased || s.State == TokenExhausted
}

// FatalError is lastFatalError of the storage status.
type FatalError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// MemtableStatus is activeMemtable.
type MemtableStatus struct {
	MemtableGeneration int64  `json:"generation"`
	WalSegmentID       int64  `json:"walSegmentId"`
	EntryCount         int64  `json:"entryCount"`
	LogicalBytes       int64  `json:"logicalBytes"`
	MinSequence        *int64 `json:"minSequence"`
	MaxSequence        *int64 `json:"maxSequence"`
	RotationRequired   bool   `json:"rotationRequired"`
}

// ImmutableMemtableStatus is immutableMemtable when it exists.
type ImmutableMemtableStatus struct {
	MemtableGeneration int64   `json:"generation"`
	EntryCount         int64   `json:"entryCount"`
	LogicalBytes       int64   `json:"logicalBytes"`
	MinSequence        *int64  `json:"minSequence"`
	MaxSequence        *int64  `json:"maxSequence"`
	WalSegmentIDs      []int64 `json:"walSegmentIds"`
}

// WALSegmentStatus is one walSegments entry.
type WALSegmentStatus struct {
	SegmentID   int64  `json:"segmentId"`
	Role        string `json:"role"`
	MinSequence *int64 `json:"minSequence"`
	MaxSequence *int64 `json:"maxSequence"`
	SizeBytes   int64  `json:"sizeBytes"`
}

// ManifestStatus is the manifest object.
type ManifestStatus struct {
	ManifestGeneration     int64 `json:"generation"`
	NextTableID            int64 `json:"nextTableId"`
	FlushedThroughSequence int64 `json:"flushedThroughSequence"`
	SSTableCount           int64 `json:"sstableCount"`
}

// SSTableStatus is one sstables entry.
type SSTableStatus struct {
	TableID     int64  `json:"tableId"`
	File        string `json:"file"`
	MinKey      string `json:"minKey"`
	MaxKey      string `json:"maxKey"`
	MinSequence int64  `json:"minSequence"`
	MaxSequence int64  `json:"maxSequence"`
	EntryCount  int64  `json:"entryCount"`
	SizeBytes   int64  `json:"sizeBytes"`
}

// MaintenanceStatus is the maintenance object.
type MaintenanceStatus struct {
	Operation            string  `json:"operation"`
	Phase                string  `json:"phase"`
	TargetSequence       *int64  `json:"targetSequence"`
	InputTableIDs        []int64 `json:"inputTableIds"`
	AutoCompactionQueued bool    `json:"autoCompactionQueued"`
	LastError            string  `json:"lastError"`
}

// Stats are the counters of spec §24.
type Stats struct {
	ResetEpoch             int64 `json:"resetEpoch"`
	WalAppendAttempts      int64 `json:"walAppendAttempts"`
	WalAppendsCompleted    int64 `json:"walAppendsCompleted"`
	WalForceAttempts       int64 `json:"walForceAttempts"`
	WalForcesSucceeded     int64 `json:"walForcesSucceeded"`
	WalBytesWritten        int64 `json:"walBytesWritten"`
	FlushAttempts          int64 `json:"flushAttempts"`
	FlushPublications      int64 `json:"flushPublications"`
	CompactionAttempts     int64 `json:"compactionAttempts"`
	CompactionPublications int64 `json:"compactionPublications"`
	SSTableDataBlocksRead  int64 `json:"sstableDataBlocksRead"`
	SSTableDataBytesRead   int64 `json:"sstableDataBytesRead"`
	BloomNegativeSkips     int64 `json:"bloomNegativeSkips"`
	BloomPositiveProbes    int64 `json:"bloomPositiveProbes"`
	RangeScanBlocksRead    int64 `json:"rangeScanBlocksRead"`
	OrphanFilesRemoved     int64 `json:"orphanFilesRemoved"`
	TemporaryFilesRemoved  int64 `json:"temporaryFilesRemoved"`
	WalRecordsReplayed     int64 `json:"walRecordsReplayed"`
	WalTornTailsTruncated  int64 `json:"walTornTailsTruncated"`
}

// StorageStatus is GET /admin/v1/storage/status (spec §24).
type StorageStatus struct {
	ProtocolVersion      int64                    `json:"protocolVersion"`
	NodeID               string                   `json:"nodeId"`
	Lifecycle            string                   `json:"lifecycle"`
	EngineMode           string                   `json:"engineMode"`
	WriteBackpressure    bool                     `json:"writeBackpressure"`
	BackpressuredWriters int64                    `json:"backpressuredWriters"`
	LastFatalError       *FatalError              `json:"lastFatalError"`
	NextSequence         *int64                   `json:"nextSequence"`
	ActiveMemtable       *MemtableStatus          `json:"activeMemtable"`
	ImmutableMemtable    *ImmutableMemtableStatus `json:"immutableMemtable"`
	WALSegments          []WALSegmentStatus       `json:"walSegments"`
	Manifest             *ManifestStatus          `json:"manifest"`
	SSTables             []SSTableStatus          `json:"sstables"`
	Maintenance          *MaintenanceStatus       `json:"maintenance"`
	Stats                *Stats                   `json:"stats"`
}

// FlushResult is the success body of POST /admin/v1/storage/flush (§23.1).
type FlushResult struct {
	ProtocolVersion        int64   `json:"protocolVersion"`
	Status                 string  `json:"status"`
	Operation              string  `json:"operation"`
	Result                 string  `json:"result"`
	TargetSequence         *int64  `json:"targetSequence"`
	PublishedTableIDs      []int64 `json:"publishedTableIds"`
	ManifestGeneration     int64   `json:"manifestGeneration"`
	FlushedThroughSequence int64   `json:"flushedThroughSequence"`
}

// CompactResult is the success body of POST /admin/v1/storage/compact
// (§23.2).
type CompactResult struct {
	ProtocolVersion    int64   `json:"protocolVersion"`
	Status             string  `json:"status"`
	Operation          string  `json:"operation"`
	Result             string  `json:"result"`
	InputTableIDs      []int64 `json:"inputTableIds"`
	OutputTableID      *int64  `json:"outputTableId"`
	ManifestGeneration int64   `json:"manifestGeneration"`
}

// ResetResult is the success body of POST /admin/v1/storage/stats/reset.
type ResetResult struct {
	ProtocolVersion int64  `json:"protocolVersion"`
	Status          string `json:"status"`
	ResetEpoch      int64  `json:"resetEpoch"`
}

// Int64 returns a pointer to v, for optional rule fields.
func Int64(v int64) *int64 { return &v }

// String returns a pointer to s, for optional rule fields.
func String(s string) *string { return &s }

// BootstrapValue encodes rules for DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64:
// standard Base64 with padding of a UTF-8 JSON array (spec §26.3). Every
// rule needs a token.
func BootstrapValue(rules []FailpointRule) (string, error) {
	for i, r := range rules {
		if !validToken(r.Token) {
			return "", fmt.Errorf("harness: bootstrap rule %d: invalid token %q", i, r.Token)
		}
	}
	data, err := json.Marshal(rules)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(data), nil
}

// validToken keeps tokens to the request-ID alphabet, so they need no
// escaping in a path, and rejects "." and ".." which a router would clean
// and "catalog", the catalog route (same rule as failpoint.ValidateToken).
func validToken(token string) bool {
	return ValidRequestID(token) && token != "." && token != ".." && token != "catalog"
}

// adminCall sends an admin request and decodes a 200 body into out.
func (c *Client) adminCall(ctx context.Context, req Request, out any) (*Result, error) {
	req.Port = AdminPort
	res := c.Call(ctx, req)
	if res.Outcome != OutcomeResponse {
		return res, fmt.Errorf("harness: %s %s: outcome %s: %s", req.Method, req.Path, res.Outcome, res.Err)
	}
	if res.HTTPStatus != http.StatusOK {
		return res, fmt.Errorf("harness: %s %s: HTTP %d %s", req.Method, req.Path, res.HTTPStatus, res.Envelope.Code)
	}
	if res.CheckErr != nil {
		return res, fmt.Errorf("harness: %s %s: %w", req.Method, req.Path, res.CheckErr)
	}
	if out != nil {
		if err := json.Unmarshal(res.Body, out); err != nil {
			return res, fmt.Errorf("harness: %s %s: decode: %w", req.Method, req.Path, err)
		}
	}
	return res, nil
}

func tokenPath(token string) (string, error) {
	if !validToken(token) {
		return "", fmt.Errorf("harness: invalid failpoint token %q", token)
	}
	return "/admin/v1/failpoints/" + token, nil
}

// ArmFailpoint sends PUT /admin/v1/failpoints/{token} and records the rule
// in the trace.
func (c *Client) ArmFailpoint(ctx context.Context, token string, rule FailpointRule) (*Result, error) {
	path, err := tokenPath(token)
	if err != nil {
		return nil, err
	}
	rule.Token = ""
	body, err := json.Marshal(rule)
	if err != nil {
		return nil, err
	}
	c.trace.add(Event{Kind: EventFailpointArm, Subcase: c.subcase,
		Failpoint: &FailpointEvent{NodeID: c.clusterNodeID(), Token: token, Rule: &rule}})
	return c.adminCall(ctx, Request{Method: http.MethodPut, Path: path, Body: body, Op: "FAILPOINT_PUT"}, nil)
}

// FailpointStatus sends GET /admin/v1/failpoints/{token}.
func (c *Client) FailpointStatus(ctx context.Context, token string) (TokenStatus, *Result, error) {
	return c.failpointStatus(ctx, token, false)
}

func (c *Client) failpointStatus(ctx context.Context, token string, quiet bool) (TokenStatus, *Result, error) {
	var st TokenStatus
	path, err := tokenPath(token)
	if err != nil {
		return st, nil, err
	}
	res, err := c.adminCall(ctx, Request{Method: http.MethodGet, Path: path, Op: "FAILPOINT_GET", quiet: quiet}, &st)
	return st, res, err
}

// ReleaseFailpoint sends POST /admin/v1/failpoints/{token}/release.
func (c *Client) ReleaseFailpoint(ctx context.Context, token string) (*Result, error) {
	path, err := tokenPath(token)
	if err != nil {
		return nil, err
	}
	return c.adminCall(ctx, Request{Method: http.MethodPost, Path: path + "/release", Op: "FAILPOINT_RELEASE"}, nil)
}

// ReleasePause checks the admin response itself. A timeout also leaves an
// exhausted token, but is not an explicit release (CP2 §32.6).
func (c *Client) ReleasePause(ctx context.Context, hit TokenStatus) error {
	if hit.Token == "" || hit.Name == "" || hit.Action != ActionPause || hit.State != TokenTriggered ||
		hit.TriggerCount != 1 || hit.PausedOperations == nil || *hit.PausedOperations != 1 ||
		hit.PauseTimeouts == nil || *hit.PauseTimeouts != 0 {
		return fmt.Errorf("harness: no active pause for %q", hit.Token)
	}
	res, err := c.ReleaseFailpoint(ctx, hit.Token)
	if err != nil {
		return err
	}
	var released TokenStatus
	if err := json.Unmarshal(res.Body, &released); err != nil {
		return err
	}
	c.trace.add(Event{Kind: EventFailpointEvident, Subcase: c.subcase,
		Failpoint: &FailpointEvent{NodeID: c.clusterNodeID(), Token: hit.Token, State: &released, Source: EvidenceStatus}})
	if released.Token != hit.Token || released.Name != hit.Name || released.Action != ActionPause ||
		(released.State != TokenReleased && released.State != TokenExhausted) || released.TriggerCount != 1 ||
		released.PausedOperations == nil || *released.PausedOperations != 0 || released.PauseTimeouts == nil || *released.PauseTimeouts != 0 {
		return fmt.Errorf("harness: missing explicit release for %q", hit.Token)
	}
	return nil
}

// DeleteFailpoint sends DELETE /admin/v1/failpoints/{token}.
func (c *Client) DeleteFailpoint(ctx context.Context, token string) (*Result, error) {
	path, err := tokenPath(token)
	if err != nil {
		return nil, err
	}
	return c.adminCall(ctx, Request{Method: http.MethodDelete, Path: path, Op: "FAILPOINT_DELETE"}, nil)
}

// DeleteAllFailpoints sends DELETE /admin/v1/failpoints, which also
// releases every pause.
func (c *Client) DeleteAllFailpoints(ctx context.Context) (*Result, error) {
	return c.adminCall(ctx, Request{Method: http.MethodDelete, Path: "/admin/v1/failpoints", Op: "FAILPOINT_DELETE_ALL"}, nil)
}

// StorageStatus sends GET /admin/v1/storage/status.
func (c *Client) StorageStatus(ctx context.Context) (*StorageStatus, *Result, error) {
	return c.storageStatus(ctx, false)
}

func (c *Client) storageStatus(ctx context.Context, quiet bool) (*StorageStatus, *Result, error) {
	var st StorageStatus
	res, err := c.adminCall(ctx, Request{Method: http.MethodGet, Path: "/admin/v1/storage/status", Op: "STATUS", quiet: quiet}, &st)
	if err != nil {
		return nil, res, err
	}
	return &st, res, nil
}

// Flush sends POST /admin/v1/storage/flush with an empty body. timeoutMs,
// when non-zero, is sent as X-Request-Timeout-Ms.
func (c *Client) Flush(ctx context.Context, timeoutMs int) (*FlushResult, *Result, error) {
	var out FlushResult
	res, err := c.adminCall(ctx, Request{Method: http.MethodPost, Path: "/admin/v1/storage/flush", Op: "FLUSH", TimeoutMs: timeoutMs}, &out)
	if err != nil {
		return nil, res, err
	}
	return &out, res, nil
}

// Compact sends POST /admin/v1/storage/compact with an empty body.
func (c *Client) Compact(ctx context.Context, timeoutMs int) (*CompactResult, *Result, error) {
	var out CompactResult
	res, err := c.adminCall(ctx, Request{Method: http.MethodPost, Path: "/admin/v1/storage/compact", Op: "COMPACT", TimeoutMs: timeoutMs}, &out)
	if err != nil {
		return nil, res, err
	}
	return &out, res, nil
}

// ResetStats sends POST /admin/v1/storage/stats/reset and returns the new
// resetEpoch; counter checks compare against it (spec §29).
func (c *Client) ResetStats(ctx context.Context) (*ResetResult, *Result, error) {
	var out ResetResult
	res, err := c.adminCall(ctx, Request{Method: http.MethodPost, Path: "/admin/v1/storage/stats/reset", Op: "STATS_RESET"}, &out)
	if err != nil {
		return nil, res, err
	}
	return &out, res, nil
}

// Ready sends GET /health/ready; 200 only in READY.
func (c *Client) Ready(ctx context.Context) *Result {
	return c.Call(ctx, Request{Port: AdminPort, Method: http.MethodGet, Path: "/health/ready", Op: "READY"})
}

// Live sends GET /health/live.
func (c *Client) Live(ctx context.Context) *Result {
	return c.Call(ctx, Request{Port: AdminPort, Method: http.MethodGet, Path: "/health/live", Op: "LIVE"})
}

func (c *Client) readyQuiet(ctx context.Context) *Result {
	return c.Call(ctx, Request{Port: AdminPort, Method: http.MethodGet, Path: "/health/ready", Op: "READY", quiet: true})
}
