package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"dlsm/internal/failpoint"
	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

const (
	MaintenanceNone       = "NONE"
	MaintenanceFlush      = "FLUSH"
	MaintenanceCompaction = "COMPACTION"
	PhaseIdle             = "IDLE"
	PhaseCapture          = "CAPTURE"
	PhaseWriteOutput      = "WRITE_OUTPUT"
	PhaseSyncOutput       = "SYNC_OUTPUT"
	PhaseFinalizeOutput   = "FINALIZE_OUTPUT"
	PhasePublishManifest  = "PUBLISH_MANIFEST"
	PhaseRetireInputs     = "RETIRE_INPUTS"
	PhaseCleanup          = "CLEANUP"
)

type Iterator interface {
	Next() (record.Record, bool, error)
	Close() error
}

type TableBuilder interface {
	Add(record.Record) error
	// Finalize reports the phase before file Sync and before rename, and syncs sst/ before returning.
	Finalize(context.Context, func(string)) (manifest.Table, error)
	Close() error
}

type TableIO interface {
	NewBuilder(ctx context.Context, tableID, expectedEntries int64) (TableBuilder, error)
	Open(manifest.Table) (Iterator, error)
}

type WALInput struct {
	WALSegmentID int64
	MaxSequence  int64
}

type FlushInput struct {
	MemtableGeneration int64
	EntryCount         int64
	MaxSequence        int64
	WALSegments        []WALInput
	OpenRecords        func() (Iterator, error)
}

type MaintenanceView struct {
	Lifecycle          string
	Manifest           manifest.Manifest
	MaxSequence        int64
	ActiveWALSegmentID int64
	Immutable          *FlushInput
}

type MaintenanceStatus struct {
	Operation, Phase     string
	TargetSequence       *int64
	InputTableIDs        []int64
	AutoCompactionQueued bool
	LastError            string
}

// Locked methods run under the host's engine lock; a failed view publication must leave the old view intact.
type MaintenanceHost interface {
	LockEngine()
	UnlockEngine()
	MaintenanceViewLocked() MaintenanceView
	RotateLocked(context.Context) error
	// A positive generation retires that immutable, marks its WAL covered, and wakes writers; zero is compaction.
	PublishMaintenanceLocked(next manifest.Manifest, flushedGeneration int64) error
	SetMaintenanceLocked(MaintenanceStatus)
	WALRemovedLocked(walSegmentID int64)
	FailLocked(error)
}

type MaintenanceConfig struct {
	DataDir   string
	Host      MaintenanceHost
	Tables    TableIO
	Allocator *manifest.Allocator
	Stats     *stats.Counters
	Logger    *slog.Logger
}

type FlushResult struct {
	TargetSequence         int64
	PublishedTableIDs      []int64
	ManifestGeneration     int64
	FlushedThroughSequence int64
}

type CompactResult struct {
	InputTableIDs      []int64
	OutputTableID      *int64
	ManifestGeneration int64
}

type maintenanceResult struct {
	flush   FlushResult
	compact CompactResult
	err     error
}

type maintenanceRequest struct {
	ctx       context.Context
	operation string
	done      chan maintenanceResult
}

type Maintenance struct {
	cfg             MaintenanceConfig
	maintenanceLock sync.Mutex
	// Engine lock may precede mu; no path holds mu while acquiring the engine lock.
	mu                                              sync.Mutex
	requests                                        []*maintenanceRequest
	flushPending, autoPending, autoRunning, stopped bool
	wake                                            chan struct{}
	done                                            chan struct{}
	ctx                                             context.Context
	cancel                                          context.CancelFunc
	status                                          atomic.Pointer[MaintenanceStatus]
}

func NewMaintenance(cfg MaintenanceConfig) (*Maintenance, error) {
	if cfg.DataDir == "" || cfg.Host == nil || cfg.Tables == nil || cfg.Allocator == nil || cfg.Stats == nil || cfg.Logger == nil {
		return nil, errors.New("maintenance: all dependencies are required")
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Maintenance{cfg: cfg, wake: make(chan struct{}, 1), done: make(chan struct{}), ctx: ctx, cancel: cancel}
	m.status.Store(&MaintenanceStatus{Operation: MaintenanceNone, Phase: PhaseIdle, InputTableIDs: []int64{}})
	go m.run()
	return m, nil
}

func (m *Maintenance) Status() MaintenanceStatus {
	st := *m.status.Load()
	st.InputTableIDs = slices.Clone(st.InputTableIDs)
	if st.TargetSequence != nil {
		n := *st.TargetSequence
		st.TargetSequence = &n
	}
	return st
}

func (m *Maintenance) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// NotifyFlush may be called while the engine lock is held, including a new backpressure arrival.
func (m *Maintenance) NotifyFlush() {
	m.mu.Lock()
	if !m.stopped {
		m.flushPending = true
	}
	m.mu.Unlock()
	m.signal()
}

// AfterRecovery is called after READY, without the engine lock held.
func (m *Maintenance) AfterRecovery() {
	m.cfg.Host.LockEngine()
	defer m.cfg.Host.UnlockEngine()
	v := m.cfg.Host.MaintenanceViewLocked()
	if v.Lifecycle != "READY" {
		return
	}
	if v.Immutable != nil {
		m.NotifyFlush()
	}
	m.queueCompactionLocked(len(v.Manifest.SSTables))
}

func (m *Maintenance) Flush(ctx context.Context) (FlushResult, error) {
	r := m.request(ctx, MaintenanceFlush)
	return r.flush, r.err
}

func (m *Maintenance) Compact(ctx context.Context) (CompactResult, error) {
	r := m.request(ctx, MaintenanceCompaction)
	return r.compact, r.err
}

func (m *Maintenance) request(ctx context.Context, operation string) maintenanceResult {
	if err := ctx.Err(); err != nil {
		return maintenanceResult{err: err}
	}
	r := &maintenanceRequest{ctx: ctx, operation: operation, done: make(chan maintenanceResult, 1)}
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return maintenanceResult{err: notReadyError{}}
	}
	m.requests = append(m.requests, r)
	m.mu.Unlock()
	m.signal()
	select {
	case result := <-r.done:
		return result
	case <-ctx.Done():
		return maintenanceResult{err: ctx.Err()}
	case <-m.done:
		return maintenanceResult{err: notReadyError{}}
	}
}

func (m *Maintenance) next() (*maintenanceRequest, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return nil, false
	}
	if len(m.requests) > 0 {
		r := m.requests[0]
		m.requests[0] = nil
		m.requests = m.requests[1:]
		return r, false
	}
	if m.flushPending {
		m.flushPending = false
		return &maintenanceRequest{ctx: m.ctx, operation: MaintenanceFlush}, true
	}
	if m.autoPending {
		m.autoPending, m.autoRunning = false, true
		return &maintenanceRequest{ctx: m.ctx, operation: MaintenanceCompaction}, true
	}
	return nil, false
}

func (m *Maintenance) run() {
	defer close(m.done)
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.wake:
		}
		for {
			r, automatic := m.next()
			if r == nil {
				break
			}
			result := m.execute(r, automatic)
			if r.done != nil {
				r.done <- result
			}
		}
	}
}

func (m *Maintenance) execute(r *maintenanceRequest, automatic bool) maintenanceResult {
	m.maintenanceLock.Lock()
	defer m.maintenanceLock.Unlock()
	if err := r.ctx.Err(); err != nil {
		return maintenanceResult{err: err}
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.ctx))
	stop := context.AfterFunc(m.ctx, cancel)
	defer func() { stop(); cancel() }()
	var result maintenanceResult
	if r.operation == MaintenanceFlush {
		result.flush, result.err = m.flush(ctx, automatic)
	} else {
		result.compact, result.err = m.compact(ctx, r.ctx, automatic)
	}
	m.cfg.Host.LockEngine()
	m.mu.Lock()
	if automatic && r.operation == MaintenanceCompaction {
		m.autoRunning = false
	}
	m.mu.Unlock()
	st := MaintenanceStatus{Operation: MaintenanceNone, Phase: PhaseIdle, InputTableIDs: []int64{}}
	if result.err != nil {
		st.LastError = strings.ReplaceAll(result.err.Error(), m.cfg.DataDir, ".")
		code := "INTERNAL_ERROR"
		var storage interface{ StorageIO() bool }
		var notReady interface{ NotReady() bool }
		switch {
		case errors.As(result.err, &storage) && storage.StorageIO():
			code = "STORAGE_IO"
		case errors.As(result.err, &notReady) && notReady.NotReady():
			code = "NODE_NOT_READY"
		case errors.Is(result.err, context.Canceled), errors.Is(result.err, context.DeadlineExceeded):
			code = "DEADLINE_EXCEEDED"
		}
		attrs := []any{"operation", r.operation, "code", code, "reason", st.LastError,
			"phase", m.Status().Phase, "manifestGeneration", m.cfg.Host.MaintenanceViewLocked().Manifest.ManifestGeneration}
		if requestID, ok := failpoint.RequestID(ctx); ok {
			attrs = append(attrs, "requestId", requestID)
		}
		m.cfg.Logger.ErrorContext(ctx, "maintenance.failed", attrs...)
	}
	m.setStatusLocked(st)
	if result.err == nil {
		v := m.cfg.Host.MaintenanceViewLocked()
		if v.Lifecycle == "READY" {
			m.queueCompactionLocked(len(v.Manifest.SSTables))
		}
	}
	m.cfg.Host.UnlockEngine()
	return result
}

func (m *Maintenance) setStatusLocked(st MaintenanceStatus) {
	m.mu.Lock()
	st.AutoCompactionQueued = m.autoPending
	m.mu.Unlock()
	st.InputTableIDs = slices.Clone(st.InputTableIDs)
	if st.InputTableIDs == nil {
		st.InputTableIDs = []int64{}
	}
	if st.TargetSequence != nil {
		n := *st.TargetSequence
		st.TargetSequence = &n
	}
	m.status.Store(&st)
	m.cfg.Host.SetMaintenanceLocked(m.Status())
}

func (m *Maintenance) phase(phase string) {
	m.cfg.Host.LockEngine()
	st := m.Status()
	st.Phase = phase
	m.setStatusLocked(st)
	m.cfg.Host.UnlockEngine()
}

func (m *Maintenance) queueCompactionLocked(count int) {
	m.mu.Lock()
	if count >= 4 && !m.autoPending && !m.autoRunning && !m.stopped {
		m.autoPending = true
	}
	m.mu.Unlock()
	m.setStatusLocked(m.Status())
	m.signal()
}

func (m *Maintenance) Close() error {
	m.mu.Lock()
	m.stopped = true
	m.requests = nil
	m.mu.Unlock()
	m.cancel()
	<-m.done
	return nil
}

func (m *Maintenance) publishLocked(ctx context.Context, next manifest.Manifest, flushedGeneration int64) error {
	if m.cfg.Host.MaintenanceViewLocked().Lifecycle != "READY" {
		return notReadyError{}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	st := m.Status()
	st.Phase = PhasePublishManifest
	m.setStatusLocked(st)
	if err := manifest.Publish(ctx, m.cfg.DataDir, next, m.cfg.Stats); err != nil {
		var pe *manifest.PublicationError
		if errors.As(err, &pe) && pe.Renamed {
			m.cfg.Host.FailLocked(storageError{err})
		}
		return storageError{err}
	}
	if err := m.cfg.Host.PublishMaintenanceLocked(next, flushedGeneration); err != nil {
		m.cfg.Host.FailLocked(storageError{err})
		return storageError{err}
	}
	if m.cfg.Host.MaintenanceViewLocked().Immutable != nil {
		m.NotifyFlush()
	}
	st = m.Status()
	st.Phase = PhaseRetireInputs
	m.setStatusLocked(st)
	m.queueCompactionLocked(len(next.SSTables))
	return nil
}

func (m *Maintenance) reserveLocked() (int64, error) {
	tableID, err := m.cfg.Allocator.Reserve()
	if err != nil {
		m.cfg.Host.FailLocked(err)
	}
	return tableID, err
}

func (m *Maintenance) build(ctx context.Context, tableID, expected int64, fill func(TableBuilder) error) (table manifest.Table, err error) {
	defer func() {
		if err == nil {
			return
		}
		if m.Status().Operation == MaintenanceFlush {
			m.fenceFlushRetry()
		}
		var input inputError
		if errors.As(err, &input) {
			m.cfg.Host.LockEngine()
			m.cfg.Host.FailLocked(storageError{err})
			m.cfg.Host.UnlockEngine()
		}
	}()
	m.phase(PhaseWriteOutput)
	b, err := m.cfg.Tables.NewBuilder(ctx, tableID, expected)
	if err != nil {
		return table, storageError{err}
	}
	defer func() {
		if closeErr := b.Close(); closeErr != nil {
			err = errors.Join(err, storageError{closeErr})
		}
	}()
	if err = fill(b); err != nil {
		return table, storageError{err}
	}
	m.phase(PhaseSyncOutput)
	table, err = b.Finalize(ctx, m.phase)
	if err != nil {
		return table, storageError{err}
	}
	if table.TableID != tableID || table.File != manifest.TableFileName(tableID) {
		return table, storageError{fmt.Errorf("maintenance: builder returned wrong table identity for %d", tableID)}
	}
	return table, nil
}

type storageError struct{ err error }

func (e storageError) Error() string { return e.err.Error() }
func (e storageError) Unwrap() error { return e.err }
func (storageError) StorageIO() bool { return true }

type inputError struct{ err error }

func (e inputError) Error() string { return e.err.Error() }
func (e inputError) Unwrap() error { return e.err }

func (m *Maintenance) fenceFlushRetry() {
	m.mu.Lock()
	m.flushPending = false
	m.mu.Unlock()
}

type notReadyError struct{}

func (notReadyError) Error() string  { return "maintenance: engine is not ready" }
func (notReadyError) NotReady() bool { return true }
