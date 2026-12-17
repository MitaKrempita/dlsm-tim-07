// Owner: Fića.
//
// status.go is the consumer-side contract between the admin API (port
// 8082) and the storage engine: the status snapshot of spec §24 and the
// manual maintenance calls of spec §23. Like Store (store.go), it is
// defined here so the engine never imports net/http or this package
// (CLAUDE.md §1); the engine, or a small adapter in cmd/dlsm, satisfies the
// interfaces structurally. The contract is a proposal: StatusSource waits
// for Boki's agreement, Maintenance for Mita's and Boki's (DESIGN.md,
// "internal/httpapi").
//
// The admin port must keep answering while an operation is paused inside
// a critical section (CLAUDE.md §10-H3), so nothing here may take
// engineLock: Lifecycle and Status read an atomically published snapshot.

package httpapi

import (
	"context"
	"sync/atomic"
)

// Engine modes of spec §24 (engineMode). SERVING and BACKPRESSURED are
// both lifecycle READY (spec §22).
const (
	EngineModeRecovering    = "RECOVERING"
	EngineModeServing       = "SERVING"
	EngineModeBackpressured = "BACKPRESSURED"
	EngineModeFailed        = "FAILED"
)

// WAL segment roles of spec §24.
const (
	WALRoleActive               = "ACTIVE"
	WALRoleImmutable            = "IMMUTABLE"
	WALRoleCoveredPendingDelete = "COVERED_PENDING_DELETE"
)

// Maintenance operations and phases of spec §24 (CLAUDE.md §10-F8).
const (
	MaintenanceNone       = "NONE"
	MaintenanceFlush      = "FLUSH"
	MaintenanceCompaction = "COMPACTION"

	PhaseIdle            = "IDLE"
	PhaseCapture         = "CAPTURE"
	PhaseWriteOutput     = "WRITE_OUTPUT"
	PhaseSyncOutput      = "SYNC_OUTPUT"
	PhaseFinalizeOutput  = "FINALIZE_OUTPUT"
	PhasePublishManifest = "PUBLISH_MANIFEST"
	PhaseRetireInputs    = "RETIRE_INPUTS"
	PhaseCleanup         = "CLEANUP"
)

// StatusSource is what the status and health endpoints need from the
// engine.
//
// Neither method may take engineLock or maintenanceLock, wait for I/O or
// pass a failpoint hook: both read a snapshot the engine publishes
// atomically (e.g. an atomic.Pointer swapped at every state change), so a
// PAUSE anywhere never blocks them (CLAUDE.md §10-H3). Both must answer in
// every lifecycle, RECOVERING and FAILED included (spec §22, PI §20.1).
//
// Lifecycle has the same meaning as Store.Lifecycle: RECOVERING, READY or
// FAILED. Status returns one internally consistent snapshot (spec §24).
// Its slices belong to the caller: the engine returns fresh copies, never
// slices it keeps changing.
type StatusSource interface {
	Lifecycle() string
	Status() StatusSnapshot
}

// StatusSnapshot is what GET /admin/v1/storage/status and GET
// /admin/v1/status are built from, taken at one instant.
type StatusSnapshot struct {
	// Storage is the §24 object without protocolVersion and stats, which
	// the handler adds (stats come from the *stats.Counters the handler
	// also resets).
	Storage StorageStatus
	// LastAcceptedSequence is the highest mutation sequence visible in the
	// engine; LastDurableSequence the highest sequence in a forced, valid
	// WAL record or in a published SSTable. Both are 0 in a new empty
	// database (spec §24, partitions of GET /admin/v1/status).
	LastAcceptedSequence int64
	LastDurableSequence  int64
}

// StorageStatus is the body of GET /admin/v1/storage/status (spec §24)
// without protocolVersion and stats. Field names, order and types follow
// the spec; nothing is omitempty, so a nil pointer encodes as null exactly
// where §24 allows null. The handler normalises what the engine cannot get
// wrong by accident: nil slices become [], arrays are sorted by numeric ID
// and manifest.sstableCount is set to len(SSTables), so the response is
// never internally inconsistent (§24).
type StorageStatus struct {
	NodeID               string `json:"nodeId"`
	Lifecycle            string `json:"lifecycle"`
	EngineMode           string `json:"engineMode"`
	WriteBackpressure    bool   `json:"writeBackpressure"`
	BackpressuredWriters int64  `json:"backpressuredWriters"`
	// LastFatalError is null unless lifecycle is FAILED.
	LastFatalError *FatalError `json:"lastFatalError"`
	// NextSequence is the next sequence that can be assigned; null only
	// after the sequence space is exhausted (§24).
	NextSequence      *int64                   `json:"nextSequence"`
	ActiveMemtable    ActiveMemtableStatus     `json:"activeMemtable"`
	ImmutableMemtable *ImmutableMemtableStatus `json:"immutableMemtable"`
	WALSegments       []WALSegmentStatus       `json:"walSegments"`
	Manifest          ManifestStatus           `json:"manifest"`
	SSTables          []SSTableStatus          `json:"sstables"`
	Maintenance       MaintenanceStatus        `json:"maintenance"`
}

// FatalError is lastFatalError: a stable category (CLAUDE.md §10-G13) and
// a message with relative paths only (CLAUDE.md §10-A15).
type FatalError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ActiveMemtableStatus is activeMemtable. MinSequence and MaxSequence are
// null for an empty memtable (§24).
type ActiveMemtableStatus struct {
	MemtableGeneration int64  `json:"generation"`
	WALSegmentID       int64  `json:"walSegmentId"`
	EntryCount         int64  `json:"entryCount"`
	LogicalBytes       int64  `json:"logicalBytes"`
	MinSequence        *int64 `json:"minSequence"`
	MaxSequence        *int64 `json:"maxSequence"`
	RotationRequired   bool   `json:"rotationRequired"`
}

// ImmutableMemtableStatus is immutableMemtable when one exists. It is
// never empty (a recovered generation exists only when replay applied a
// record, CLAUDE.md §10-G6), so its sequences are numbers.
// WALSegmentIDs is ascending (§24).
type ImmutableMemtableStatus struct {
	MemtableGeneration int64   `json:"generation"`
	EntryCount         int64   `json:"entryCount"`
	LogicalBytes       int64   `json:"logicalBytes"`
	MinSequence        int64   `json:"minSequence"`
	MaxSequence        int64   `json:"maxSequence"`
	WALSegmentIDs      []int64 `json:"walSegmentIds"`
}

// WALSegmentStatus is one walSegments entry. Role is ACTIVE, IMMUTABLE or
// COVERED_PENDING_DELETE; the sequences are null for an empty segment.
type WALSegmentStatus struct {
	SegmentID   int64  `json:"segmentId"`
	Role        string `json:"role"`
	MinSequence *int64 `json:"minSequence"`
	MaxSequence *int64 `json:"maxSequence"`
	SizeBytes   int64  `json:"sizeBytes"`
}

// ManifestStatus is the manifest object. SSTableCount is set by the
// handler from len(StorageStatus.SSTables).
type ManifestStatus struct {
	ManifestGeneration     int64 `json:"generation"`
	NextTableID            int64 `json:"nextTableId"`
	FlushedThroughSequence int64 `json:"flushedThroughSequence"`
	SSTableCount           int64 `json:"sstableCount"`
}

// SSTableStatus is one published table (one sstables entry).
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

// MaintenanceStatus is the maintenance object. TargetSequence is non-null
// only for a flush; InputTableIDs is non-empty only for a compaction after
// selection (§24). AutoCompactionQueued and LastError are additional fields
// that §24 allows (CLAUDE.md §10-F6; Mita, DESIGN.md "Objavljivanje pri
// flush-u i compaction-u"): the first is true while an automatic compaction
// waits in the queue, the second is the reason of the last failed
// maintenance attempt, "" when there is none. Neither has omitempty
// (CLAUDE.md §10-I3), so the JSON always shows false and "".
type MaintenanceStatus struct {
	Operation            string  `json:"operation"`
	Phase                string  `json:"phase"`
	TargetSequence       *int64  `json:"targetSequence"`
	InputTableIDs        []int64 `json:"inputTableIds"`
	AutoCompactionQueued bool    `json:"autoCompactionQueued"`
	LastError            string  `json:"lastError"`
}

// Maintenance runs the manual flush and compaction of spec §23.
//
// Each call returns only after the work it promised is published
// (§23.1, §23.2) or failed. Both honour ctx, also while waiting for
// maintenanceLock (CLAUDE.md §10-H10): when ctx ends first they return
// ctx.Err() at once, and work already handed to the maintenance worker may
// still finish (the caller gets 504 and reads the status, §23). The
// handler also stops waiting at the deadline by itself, so a call that
// ignores ctx cannot hold the response past it.
//
// Errors are classified like Store errors (store.go): StorageIO → 500
// STORAGE_IO, NotReady → 503 NODE_NOT_READY, a context error → 504
// DEADLINE_EXCEEDED, anything else → 500 INTERNAL_ERROR. An IO_ERROR
// before the manifest rename (three sstable.* hooks,
// manifest.after-temp-sync.before-rename) fails only the call; the engine
// stays READY (CLAUDE.md §11).
type Maintenance interface {
	Flush(ctx context.Context) (FlushResult, error)
	Compact(ctx context.Context) (CompactResult, error)
}

// FlushResult is the outcome of one manual flush (§23.1). The result is
// PUBLISHED when PublishedTableIDs is not empty and NO_OP otherwise: a
// flush manifest always adds a table, because an empty memtable makes no
// SSTable (CLAUDE.md §10-E12).
type FlushResult struct {
	// TargetSequence is the highest sequence in any validated source when
	// the call captured its target, tombstones included; 0 with no
	// mutation record (§23.1).
	TargetSequence int64
	// PublishedTableIDs lists every table this call published, in
	// publication order; empty for NO_OP.
	PublishedTableIDs      []int64
	ManifestGeneration     int64
	FlushedThroughSequence int64
}

// CompactResult is the outcome of one manual compaction (§23.2). The
// result is PUBLISHED when OutputTableID is set and NO_OP otherwise.
type CompactResult struct {
	TargetSequence int64
	// InputTableIDs are the tables the call captured; for NO_OP none or
	// the one it saw.
	InputTableIDs []int64
	// OutputTableID is the published replacement; nil for NO_OP.
	OutputTableID      *int64
	ManifestGeneration int64
}

// PendingEngine stands in for the engine before it exists, while
// cmd/dlsm runs startup and recovery: lifecycle RECOVERING, or FAILED
// after Fail. It implements StatusSource and Maintenance, so the admin
// port answers health and status from the first moment (spec §26.3:
// bootstrap pauses are observed through it) and refuses maintenance with
// 503 NODE_NOT_READY.
//
// Its snapshot reports what is known before the manifest is read: no
// memtable, WAL segment, table or maintenance job. Identifiers and
// counts are 0, which is never a valid ID or sequence and so cannot be
// mistaken for a real one; nextSequence is 0 rather than null, because
// null would claim the sequence space is exhausted (§24). §24 has no
// value for an unknown nextSequence, so 0 is an assumption pending open
// question 4 in CLAUDE.md §11, not a settled choice. The memtable's
// sequences are null, as for any empty memtable.
type PendingEngine struct {
	nodeID string
	fatal  atomic.Pointer[FatalError]
}

// NewPendingEngine returns a stand-in that reports RECOVERING for nodeID.
func NewPendingEngine(nodeID string) *PendingEngine {
	return &PendingEngine{nodeID: nodeID}
}

// Fail moves the stand-in to FAILED with err as lastFatalError, for a
// startup failure that happens before an engine exists. FAILED is final
// (spec §22): only the first call has an effect.
func (p *PendingEngine) Fail(code, message string) {
	p.fatal.CompareAndSwap(nil, &FatalError{Code: code, Message: message})
}

// Lifecycle reports RECOVERING, or FAILED after Fail.
func (p *PendingEngine) Lifecycle() string {
	if p.fatal.Load() != nil {
		return LifecycleFailed
	}
	return LifecycleRecovering
}

// Status returns the snapshot described on PendingEngine.
func (p *PendingEngine) Status() StatusSnapshot {
	var zero int64
	st := StorageStatus{
		NodeID:       p.nodeID,
		Lifecycle:    LifecycleRecovering,
		EngineMode:   EngineModeRecovering,
		NextSequence: &zero,
		WALSegments:  make([]WALSegmentStatus, 0),
		SSTables:     make([]SSTableStatus, 0),
		Maintenance: MaintenanceStatus{
			Operation: MaintenanceNone, Phase: PhaseIdle, InputTableIDs: make([]int64, 0),
		},
	}
	if f := p.fatal.Load(); f != nil {
		fe := *f
		st.Lifecycle, st.EngineMode, st.LastFatalError = LifecycleFailed, EngineModeFailed, &fe
	}
	return StatusSnapshot{Storage: st}
}

// Flush refuses: there is no engine to flush.
func (p *PendingEngine) Flush(context.Context) (FlushResult, error) {
	return FlushResult{}, errNoEngine{}
}

// Compact refuses: there is no engine to compact.
func (p *PendingEngine) Compact(context.Context) (CompactResult, error) {
	return CompactResult{}, errNoEngine{}
}

// errNoEngine is a NotReadyError: 503 NODE_NOT_READY.
type errNoEngine struct{}

func (errNoEngine) Error() string  { return "httpapi: the storage engine is not open" }
func (errNoEngine) NotReady() bool { return true }
