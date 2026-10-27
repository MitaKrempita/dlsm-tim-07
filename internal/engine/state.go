// Owner: Boki.
//
// state.go holds the status snapshot the engine publishes (spec §24), the
// names of its states (§22) and the one function that changes the state
// (transition). The admin API serves the snapshot as
// GET /admin/v1/storage/status and builds GET /admin/v1/status from it.
//
// JSON names are exactly those of §24 and are never renamed (CLAUDE.md
// §2). No field is omitempty (CLAUDE.md §10-I3), fields that §24 allows
// to be null are pointers (I5), and whoever fills a snapshot builds every
// slice with make([]T, 0), so an empty array is [] and never null (I4).

package engine

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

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
	return *e.status.Load()
}

// Codes of lastFatalError for a failure that is neither a *FatalError nor
// a categorized error (DESIGN.md, "Oporavak i politika oštećenja"): the
// PI §18.7 codes, not new category names.
const (
	codeStorageIO     = "STORAGE_IO"
	codeInternalError = "INTERNAL_ERROR"
)

// transition is the engine's only state change (§22, DESIGN.md lock rule
// 6). Allowed: RECOVERING→SERVING, SERVING⇄BACKPRESSURED and any mode
// except FAILED→FAILED. Staying in the same mode is accepted without
// effect, except in FAILED: nothing leaves FAILED and a second failure
// keeps the first lastFatalError. It reports whether the engine is now in
// mode to through this or an earlier call.
//
// On a change it closes writerWake, so every waiting writer rechecks
// (CLAUDE.md §10-C5); entering FAILED sets lastFatalError from cause and
// leaves the channel closed, any other change installs a fresh one. It
// publishes a copy of the last snapshot with the new state fields and
// reads nothing guarded by engineLock, so it works the same from a
// goroutine that holds engineLock and from one that does not (the
// maintenance worker). It takes stateMu itself; the log event is written
// after stateMu is released.
func (e *Engine) transition(to string, cause error) bool {
	var fatal FatalErrorStatus
	if to == EngineModeFailed {
		fatal = fatalStatus(e.cfg.DataDir, cause)
	}
	e.stateMu.Lock()
	from := e.engineMode
	if !transitionAllowed(from, to) {
		e.stateMu.Unlock()
		return false
	}
	if from == to {
		e.stateMu.Unlock()
		return true
	}
	e.engineMode = to
	close(e.writerWake)
	if to == EngineModeFailed {
		e.lastFatalError = &fatal
	} else {
		e.writerWake = make(chan struct{})
	}
	st := *e.status.Load()
	e.setStateFields(&st)
	e.status.Store(&st)
	e.stateMu.Unlock()

	e.logTransition(from, to, fatal, cause)
	return true
}

func transitionAllowed(from, to string) bool {
	switch {
	case from == EngineModeFailed:
		return false
	case to == EngineModeFailed, from == to:
		return true
	}
	return from == EngineModeRecovering && to == EngineModeServing ||
		from == EngineModeServing && to == EngineModeBackpressured ||
		from == EngineModeBackpressured && to == EngineModeServing
}

func lifecycleOf(mode string) string {
	switch mode {
	case EngineModeServing, EngineModeBackpressured:
		return LifecycleReady
	case EngineModeFailed:
		return LifecycleFailed
	}
	return LifecycleRecovering
}

// setStateFields copies the fields guarded by stateMu into st. The caller
// holds stateMu. lastFatalError is never changed once set, so the pointer
// is shared.
func (e *Engine) setStateFields(st *Status) {
	st.Lifecycle = lifecycleOf(e.engineMode)
	st.EngineMode = e.engineMode
	st.WriteBackpressure = e.engineMode == EngineModeBackpressured
	st.LastFatalError = e.lastFatalError
}

// logTransition writes the stable event of one mode change (CLAUDE.md
// §10-C6, I15). The full cause goes only here, never into the status.
func (e *Engine) logTransition(from, to string, fatal FatalErrorStatus, cause error) {
	attrs := []any{"lifecycle", lifecycleOf(to), "engineMode", to, "previousEngineMode", from}
	switch {
	case to == EngineModeFailed:
		attrs = append(attrs, "code", fatal.Code, "category", fatal.Code, "message", fatal.Message)
		if cause != nil {
			attrs = append(attrs, "error", cause.Error())
		}
		e.cfg.Logger.Error("engine.failed", attrs...)
	case to == EngineModeBackpressured:
		e.cfg.Logger.Warn("engine.backpressure.entered", attrs...)
	case from == EngineModeBackpressured:
		e.cfg.Logger.Info("engine.backpressure.exited", attrs...)
	default:
		e.cfg.Logger.Info("engine.lifecycle.changed", attrs...)
	}
}

// fatalStatus turns the cause of FAILED into lastFatalError. The code is,
// in this order: the Code of a *FatalError, the Category() of a
// categorized error (wal, manifest, sstable), STORAGE_IO for an error with
// StorageIO() or a raw *fs.PathError, *os.LinkError or *os.SyscallError in
// the chain (as classify in internal/httpapi), INTERNAL_ERROR otherwise
// (also for nil). The message of a
// *FatalError is kept; otherwise it never carries the text of an fs or os
// error, which holds absolute paths (CLAUDE.md §10-A15, G13): it names the
// operation and the path relative to dataDir instead. Any other text has
// dataDir replaced by ".".
func fatalStatus(dataDir string, err error) FatalErrorStatus {
	if err == nil {
		return FatalErrorStatus{Code: codeInternalError, Message: "unknown fatal error"}
	}
	var fatal *FatalError
	if errors.As(err, &fatal) {
		return FatalErrorStatus{Code: fatal.Code, Message: fatal.Message}
	}
	st := FatalErrorStatus{Code: codeInternalError, Message: safeMessage(dataDir, err)}
	var category categorized
	var storage interface{ StorageIO() bool }
	switch {
	case errors.As(err, &category) && category.Category() != "":
		st.Code = category.Category()
	case errors.As(err, &storage) && storage.StorageIO(), isOSError(err):
		st.Code = codeStorageIO
	}
	return st
}

// isOSError reports a raw file system error anywhere in err's chain. Like
// classify in internal/httpapi/store.go, it is a storage I/O failure even
// without StorageIO(), so lastFatalError and the HTTP code agree.
func isOSError(err error) bool {
	var path *fs.PathError
	var link *os.LinkError
	var syscall *os.SyscallError
	return errors.As(err, &path) || errors.As(err, &link) || errors.As(err, &syscall)
}

func safeMessage(dataDir string, err error) string {
	var link *os.LinkError
	var path *fs.PathError
	var syscall *os.SyscallError
	switch {
	case errors.As(err, &link):
		return relativePath(dataDir, link.Old) + " -> " + relativePath(dataDir, link.New) + ": " + link.Op + " failed"
	case errors.As(err, &path):
		return relativePath(dataDir, path.Path) + ": " + path.Op + " failed"
	case errors.As(err, &syscall):
		return syscall.Syscall + " failed"
	}
	return strings.ReplaceAll(err.Error(), dataDir, ".")
}

// relativePath is path relative to dataDir with forward slashes, or only
// its last element when it lies outside dataDir.
func relativePath(dataDir, path string) string {
	rel, err := filepath.Rel(dataDir, path)
	if err != nil || !filepath.IsLocal(rel) {
		return filepath.Base(path)
	}
	return filepath.ToSlash(rel)
}

// publishStatusLocked builds a full snapshot and publishes it. The caller
// holds engineLock for writing, or the engine is not shared yet (New,
// Recover). The engine part is read under that lock; stateMu is taken only
// to add the state fields and Store, so this publication and a concurrent
// transition (which copies the last snapshot) are ordered by stateMu and
// the last stored snapshot always carries the current state.
func (e *Engine) publishStatusLocked() {
	st := Status{
		NodeID:               e.cfg.NodeID,
		BackpressuredWriters: e.backpressuredWriters,
		WALSegments:          make([]WALSegmentStatus, 0, len(e.walSegments)),
		SSTables:             make([]SSTableStatus, 0),
		Maintenance:          cloneMaintenanceStatus(e.maintenanceStatus),
	}
	if !e.sequenceExhausted {
		next := e.nextSequence
		st.NextSequence = &next
	}
	if v := e.view; v != nil {
		st.LastAcceptedSequence = v.maxSequence()
		if v.active != nil {
			st.ActiveMemtable = ActiveMemtableStatus{
				MemtableGeneration: v.active.MemtableGeneration(),
				EntryCount:         v.active.EntryCount(),
				LogicalBytes:       v.active.LogicalBytes(),
				RotationRequired:   e.rotationRequiredLocked(),
			}
			st.ActiveMemtable.MinSequence, st.ActiveMemtable.MaxSequence = sequencePointers(v.active.SequenceRange())
		}
		if imm := v.immutable; imm != nil {
			minSequence, maxSequence, _ := imm.SequenceRange()
			st.ImmutableMemtable = &ImmutableMemtableStatus{
				MemtableGeneration: imm.MemtableGeneration(),
				EntryCount:         imm.EntryCount(),
				LogicalBytes:       imm.LogicalBytes(),
				MinSequence:        minSequence,
				MaxSequence:        maxSequence,
				WalSegmentIDs:      make([]int64, 0, 1),
			}
			for _, s := range e.walSegments {
				if s.role == WALRoleImmutable {
					st.ImmutableMemtable.WalSegmentIDs = append(st.ImmutableMemtable.WalSegmentIDs, s.walSegmentID)
				}
			}
		}
		st.Manifest = ManifestStatus{
			ManifestGeneration:     v.manifest.ManifestGeneration,
			NextTableID:            v.manifest.NextTableID,
			FlushedThroughSequence: v.manifest.FlushedThroughSequence,
			SSTableCount:           int64(len(v.manifest.SSTables)),
		}
		for _, t := range v.manifest.SSTables {
			st.SSTables = append(st.SSTables, SSTableStatus{
				TableID: t.TableID, File: t.File, MinKey: t.MinKey, MaxKey: t.MaxKey,
				MinSequence: t.MinSequence, MaxSequence: t.MaxSequence, EntryCount: t.EntryCount, SizeBytes: t.SizeBytes,
			})
		}
	}
	st.LastDurableSequence = max(e.lastDurableSequence, st.LastAcceptedSequence)
	if e.wal != nil {
		st.ActiveMemtable.WalSegmentID = e.wal.WalSegmentID()
	}
	for _, s := range e.walSegments {
		ws := WALSegmentStatus{WalSegmentID: s.walSegmentID, Role: s.role, SizeBytes: s.sizeBytes}
		ws.MinSequence, ws.MaxSequence = sequencePointers(s.minSequence, s.maxSequence, s.minSequence != 0)
		if s.role == WALRoleActive && e.wal != nil && e.wal.WalSegmentID() == s.walSegmentID {
			ws.MinSequence, ws.MaxSequence = sequencePointers(e.wal.SequenceRange())
			ws.SizeBytes = e.wal.SizeBytes()
		}
		st.WALSegments = append(st.WALSegments, ws)
	}

	e.stateMu.Lock()
	e.setStateFields(&st)
	e.status.Store(&st)
	e.stateMu.Unlock()
}

// sequencePointers turns a sequence range into the §24 pair, null when
// the source is empty.
func sequencePointers(minSequence, maxSequence int64, ok bool) (*int64, *int64) {
	if !ok {
		return nil, nil
	}
	return &minSequence, &maxSequence
}

func idleMaintenanceStatus() MaintenanceStatus {
	return MaintenanceStatus{Operation: MaintenanceOperationNone, Phase: PhaseIdle, InputTableIDs: make([]int64, 0)}
}

// cloneMaintenanceStatus copies the slice and the pointer, so a snapshot
// never shares them with the controller; nil InputTableIDs becomes [].
func cloneMaintenanceStatus(st MaintenanceStatus) MaintenanceStatus {
	st.InputTableIDs = append(make([]int64, 0, len(st.InputTableIDs)), st.InputTableIDs...)
	if st.TargetSequence != nil {
		target := *st.TargetSequence
		st.TargetSequence = &target
	}
	return st
}

// writerWakeLocked returns the channel a writer waits on under
// backpressure and the current engineMode, read together. The caller holds
// engineLock for writing; it takes stateMu itself. A writer waits only
// while the mode is BACKPRESSURED: it takes this channel, increments
// backpressuredWriters, releases engineLock, selects on the channel and
// ctx.Done(), takes engineLock again on every exit, decrements the count
// and rechecks FAILED, the deadline and backpressure (CLAUDE.md §10-C5).
// The channel is closed by every mode change and stays closed in FAILED.
func (e *Engine) writerWakeLocked() (wake <-chan struct{}, mode string) {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.writerWake, e.engineMode
}

// rotationRequiredLocked reports activeMemtable.rotationRequired: the
// active MemTable reached the threshold (§10, CLAUDE.md §10-C3). The
// caller holds engineLock, read or write.
func (e *Engine) rotationRequiredLocked() bool {
	v := e.view
	return v != nil && v.active != nil && v.active.LogicalBytes() >= e.cfg.MemtableMaxBytes
}
