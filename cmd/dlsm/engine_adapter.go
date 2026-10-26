// Owner: Fića.
//
// engine_adapter.go joins internal/engine to the consumer-side interfaces of
// internal/httpapi (Engine in engine.go). There is no shared package for the
// status and maintenance types: the engine keeps engine.Status,
// engine.FlushResult, engine.CompactResult and engine.MaintenanceStatus,
// httpapi keeps StatusSnapshot, FlushResult, CompactResult and
// MaintenanceStatus, because the core must not import httpapi or net/http
// (CLAUDE.md §1, spec §2.1) and httpapi declares its interfaces on the
// consumer side. This file is the only place that translates between the
// two, field by field, so neither side renames anything.
//
// Flush and Compact reuse maintenanceAdapter (maintenance.go). Close closes
// only the engine: Engine.Close already stops the instance's maintenance
// worker, so closing the *engine.Maintenance as well would stop it twice.

package main

import (
	"context"

	"dlsm/internal/engine"
	"dlsm/internal/httpapi"
)

// engineAdapter is the Engine that openEngine returns once internal/engine
// has a constructor.
type engineAdapter struct {
	core *engine.Engine
	maintenanceAdapter
}

// newEngineAdapter wraps e and the *engine.Maintenance of the same instance
// (the one e closes in Close).
func newEngineAdapter(e *engine.Engine, m *engine.Maintenance) *engineAdapter {
	return &engineAdapter{core: e, maintenanceAdapter: maintenanceAdapter{maintenance: m}}
}

func (a *engineAdapter) Lifecycle() string { return a.core.Lifecycle() }

func (a *engineAdapter) Status() httpapi.StatusSnapshot { return statusFromEngine(a.core.Status()) }

func (a *engineAdapter) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	return a.core.Get(ctx, key)
}

func (a *engineAdapter) Put(ctx context.Context, key, value []byte) error {
	return a.core.Put(ctx, key, value)
}

func (a *engineAdapter) Delete(ctx context.Context, key []byte) error {
	return a.core.Delete(ctx, key)
}

func (a *engineAdapter) Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error {
	return a.core.Scan(ctx, start, end, limit, emit)
}

// Close stops the maintenance worker and releases LOCK; both are done by
// Engine.Close.
func (a *engineAdapter) Close() error { return a.core.Close() }

var _ Engine = (*engineAdapter)(nil)

// statusFromEngine converts one engine status snapshot. Engine.Status
// returns slices shared with the published snapshot, while
// httpapi.StatusSource hands the caller slices it owns, so every slice and
// pointer is copied here. A nil slice becomes an empty one (CLAUDE.md
// §10-I4); a nil pointer stays nil.
func statusFromEngine(s engine.Status) httpapi.StatusSnapshot {
	st := httpapi.StorageStatus{
		NodeID:               s.NodeID,
		Lifecycle:            s.Lifecycle,
		EngineMode:           s.EngineMode,
		WriteBackpressure:    s.WriteBackpressure,
		BackpressuredWriters: s.BackpressuredWriters,
		NextSequence:         copyInt64Ptr(s.NextSequence),
		ActiveMemtable: httpapi.ActiveMemtableStatus{
			MemtableGeneration: s.ActiveMemtable.MemtableGeneration,
			WALSegmentID:       s.ActiveMemtable.WalSegmentID,
			EntryCount:         s.ActiveMemtable.EntryCount,
			LogicalBytes:       s.ActiveMemtable.LogicalBytes,
			MinSequence:        copyInt64Ptr(s.ActiveMemtable.MinSequence),
			MaxSequence:        copyInt64Ptr(s.ActiveMemtable.MaxSequence),
			RotationRequired:   s.ActiveMemtable.RotationRequired,
		},
		Manifest: httpapi.ManifestStatus{
			ManifestGeneration:     s.Manifest.ManifestGeneration,
			NextTableID:            s.Manifest.NextTableID,
			FlushedThroughSequence: s.Manifest.FlushedThroughSequence,
			SSTableCount:           s.Manifest.SSTableCount,
		},
		WALSegments: make([]httpapi.WALSegmentStatus, 0, len(s.WALSegments)),
		SSTables:    make([]httpapi.SSTableStatus, 0, len(s.SSTables)),
		Maintenance: maintenanceHTTPStatus(s.Maintenance),
	}
	if f := s.LastFatalError; f != nil {
		st.LastFatalError = &httpapi.FatalError{Code: f.Code, Message: f.Message}
	}
	if im := s.ImmutableMemtable; im != nil {
		st.ImmutableMemtable = &httpapi.ImmutableMemtableStatus{
			MemtableGeneration: im.MemtableGeneration,
			EntryCount:         im.EntryCount,
			LogicalBytes:       im.LogicalBytes,
			MinSequence:        im.MinSequence,
			MaxSequence:        im.MaxSequence,
			WALSegmentIDs:      cloneInt64s(im.WalSegmentIDs),
		}
	}
	for _, w := range s.WALSegments {
		st.WALSegments = append(st.WALSegments, httpapi.WALSegmentStatus{
			SegmentID:   w.WalSegmentID,
			Role:        w.Role,
			MinSequence: copyInt64Ptr(w.MinSequence),
			MaxSequence: copyInt64Ptr(w.MaxSequence),
			SizeBytes:   w.SizeBytes,
		})
	}
	for _, t := range s.SSTables {
		st.SSTables = append(st.SSTables, httpapi.SSTableStatus{
			TableID:     t.TableID,
			File:        t.File,
			MinKey:      t.MinKey,
			MaxKey:      t.MaxKey,
			MinSequence: t.MinSequence,
			MaxSequence: t.MaxSequence,
			EntryCount:  t.EntryCount,
			SizeBytes:   t.SizeBytes,
		})
	}
	return httpapi.StatusSnapshot{
		Storage:              st,
		LastAcceptedSequence: s.LastAcceptedSequence,
		LastDurableSequence:  s.LastDurableSequence,
	}
}

// copyInt64Ptr returns nil for nil and a pointer to a copy otherwise.
func copyInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	n := *p
	return &n
}

// cloneInt64s returns a fresh slice that is empty, never nil.
func cloneInt64s(s []int64) []int64 {
	return append(make([]int64, 0, len(s)), s...)
}
