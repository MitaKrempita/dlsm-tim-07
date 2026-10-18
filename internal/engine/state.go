// Owner: Boki.
//
// state.go holds the status snapshot the engine publishes (spec §24) and
// the names of its states (§22). The admin API serves it as
// GET /admin/v1/storage/status and builds GET /admin/v1/status from the
// same snapshot. Only the types and the Status signature are proposed so
// far; publishing the snapshot comes with task 3.
//
// JSON names are exactly those of §24 and are never renamed (CLAUDE.md
// §2). No field is omitempty (CLAUDE.md §10-I3), fields that §24 allows
// to be null are pointers (I5), and whoever fills a snapshot builds every
// slice with make([]T, 0), so an empty array is [] and never null (I4).

package engine

// Engine modes (spec §22, §24). SERVING and BACKPRESSURED are both
// lifecycle READY.
const (
	EngineModeRecovering    = "RECOVERING"
	EngineModeServing       = "SERVING"
	EngineModeBackpressured = "BACKPRESSURED"
	EngineModeFailed        = "FAILED"
)

// WAL segment roles (spec §24).
const (
	WALRoleActive               = "ACTIVE"
	WALRoleImmutable            = "IMMUTABLE"
	WALRoleCoveredPendingDelete = "COVERED_PENDING_DELETE"
)

// Maintenance operations (spec §24).
const (
	MaintenanceOperationNone       = "NONE"
	MaintenanceOperationFlush      = "FLUSH"
	MaintenanceOperationCompaction = "COMPACTION"
)

// Maintenance phases (spec §24, CLAUDE.md §10-F8).
const (
	PhaseIdle            = "IDLE"
	PhaseCapture         = "CAPTURE"
	PhaseWriteOutput     = "WRITE_OUTPUT"
	PhaseSyncOutput      = "SYNC_OUTPUT"
	PhaseFinalizeOutput  = "FINALIZE_OUTPUT"
	PhasePublishManifest = "PUBLISH_MANIFEST"
	PhaseRetireInputs    = "RETIRE_INPUTS"
	PhaseCleanup         = "CLEANUP"
)

// Status is one internally consistent status snapshot (spec §24): the
// engine's part of GET /admin/v1/storage/status. Arrays are ordered by
// numeric ID.
//
// protocolVersion and stats are not here: the admin layer adds them to
// the body (internal/httpapi/admin.go, storageStatusBody), stats from the
// *stats.Counters it also resets.
//
// LastAcceptedSequence and LastDurableSequence feed partitions[0] of
// GET /admin/v1/status (§24); §24 lets a team add fields, so they ride in
// the same snapshot and both endpoints agree. LastAcceptedSequence is the
// highest sequence visible to readers, LastDurableSequence the highest in
// a synced WAL frame or a published SSTable; both are 0 in a new empty
// database.
//
// The rest of the GET /admin/v1/status envelope is built by the admin
// layer from this snapshot, not by the engine (internal/httpapi/admin.go,
// nodeStatusBody): nodeRole STORAGE, metadataRevision 0, metadataLeaderId
// null, partitions with exactly one entry (partitionId 0, role PRIMARY,
// epoch 0, ready = (Lifecycle == READY), the two sequences above) and
// standaloneStorage derived from the same fields. The engine knows no
// partitions (CLAUDE.md §1).
//
// Slices that must be built with make: WALSegments, SSTables,
// Maintenance.InputTableIDs and, when present,
// ImmutableMemtable.WalSegmentIDs.
type Status struct {
	NodeID               string                   `json:"nodeId"`
	Lifecycle            string                   `json:"lifecycle"`
	EngineMode           string                   `json:"engineMode"`
	WriteBackpressure    bool                     `json:"writeBackpressure"`
	BackpressuredWriters int64                    `json:"backpressuredWriters"`
	LastFatalError       *FatalErrorStatus        `json:"lastFatalError"`
	NextSequence         *int64                   `json:"nextSequence"` // null only after exhaustion (§6); before sequences are known: CLAUDE.md §11, question 4
	LastAcceptedSequence int64                    `json:"lastAcceptedSequence"`
	LastDurableSequence  int64                    `json:"lastDurableSequence"`
	ActiveMemtable       ActiveMemtableStatus     `json:"activeMemtable"`
	ImmutableMemtable    *ImmutableMemtableStatus `json:"immutableMemtable"` // null when there is none
	WALSegments          []WALSegmentStatus       `json:"walSegments"`       // ascending segmentId
	Manifest             ManifestStatus           `json:"manifest"`
	SSTables             []SSTableStatus          `json:"sstables"` // ascending tableId; len == Manifest.SSTableCount
	Maintenance          MaintenanceStatus        `json:"maintenance"`
}

// FatalErrorStatus is lastFatalError (§24): the stable category and a
// message without absolute paths (CLAUDE.md §10-G13).
type FatalErrorStatus struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ActiveMemtableStatus is activeMemtable (§24). EntryCount includes
// tombstones and empty values.
type ActiveMemtableStatus struct {
	MemtableGeneration int64  `json:"generation"`
	WalSegmentID       int64  `json:"walSegmentId"`
	EntryCount         int64  `json:"entryCount"`
	LogicalBytes       int64  `json:"logicalBytes"`
	MinSequence        *int64 `json:"minSequence"` // null when empty
	MaxSequence        *int64 `json:"maxSequence"` // null when empty
	RotationRequired   bool   `json:"rotationRequired"`
}

// ImmutableMemtableStatus is immutableMemtable when it exists (§24). An
// empty MemTable is never frozen, so the sequences are never null.
// WalSegmentIDs is ascending: a recovered generation can span several
// segments.
type ImmutableMemtableStatus struct {
	MemtableGeneration int64   `json:"generation"`
	EntryCount         int64   `json:"entryCount"`
	LogicalBytes       int64   `json:"logicalBytes"`
	MinSequence        int64   `json:"minSequence"`
	MaxSequence        int64   `json:"maxSequence"`
	WalSegmentIDs      []int64 `json:"walSegmentIds"`
}

// WALSegmentStatus is one walSegments entry (§24). Role is one of the
// WALRole constants.
type WALSegmentStatus struct {
	WalSegmentID int64  `json:"segmentId"`
	Role         string `json:"role"`
	MinSequence  *int64 `json:"minSequence"` // null for an empty segment
	MaxSequence  *int64 `json:"maxSequence"` // null for an empty segment
	SizeBytes    int64  `json:"sizeBytes"`
}

// ManifestStatus is the manifest object (§24).
type ManifestStatus struct {
	ManifestGeneration     int64 `json:"generation"`
	NextTableID            int64 `json:"nextTableId"`
	FlushedThroughSequence int64 `json:"flushedThroughSequence"`
	SSTableCount           int64 `json:"sstableCount"`
}

// SSTableStatus is one sstables entry (§24). Keys are ASCII (CLAUDE.md
// §6), so they are plain strings.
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

// MaintenanceStatus is the maintenance object (§24). Operation and Phase
// are MaintenanceOperation and Phase constants.
type MaintenanceStatus struct {
	Operation            string  `json:"operation"`
	Phase                string  `json:"phase"`
	TargetSequence       *int64  `json:"targetSequence"` // non-null only for flush
	InputTableIDs        []int64 `json:"inputTableIds"`  // non-empty only for compaction after selection
	AutoCompactionQueued bool    `json:"autoCompactionQueued"`
	LastError            string  `json:"lastError"`
}

// Status returns the engine's last published status snapshot. It never
// takes engineLock or maintenanceLock (CLAUDE.md §10-H3): it loads an
// atomically published, immutable snapshot, so a PAUSE inside a critical
// section cannot block the admin API. Every field comes from that one
// snapshot, so the response is internally consistent (§24: sstableCount
// == len(sstables)). The returned slices are shared with the snapshot and
// must not be modified. It answers in every lifecycle, but during recovery
// the ports show httpapi.PendingEngine instead (Recover); afterwards it
// reports the lifecycle Recover left: READY, FAILED, or RECOVERING after a
// cancelled ctx.
func (e *Engine) Status() Status {
	panic("engine: Status not implemented (task 3)")
}
