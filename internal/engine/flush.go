package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/manifest"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
)

var ErrManifestGenerationExhausted = errors.New("maintenance: manifest generation exhausted")

func (m *Maintenance) flush(ctx context.Context, automatic bool) (FlushResult, error) {
	result := FlushResult{PublishedTableIDs: []int64{}}
	m.cfg.Host.LockEngine()
	v := m.cfg.Host.MaintenanceViewLocked()
	if v.Lifecycle != "READY" {
		m.cfg.Host.UnlockEngine()
		return result, notReadyError{}
	}
	result.TargetSequence = v.MaxSequence
	if automatic {
		if v.Immutable == nil {
			m.cfg.Host.UnlockEngine()
			return result, nil
		}
		result.TargetSequence = v.Immutable.MaxSequence
	}
	m.setStatusLocked(MaintenanceStatus{Operation: MaintenanceOperationFlush, Phase: PhaseCapture, TargetSequence: &result.TargetSequence})
	m.cfg.Host.UnlockEngine()
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		m.cfg.Host.LockEngine()
		v = m.cfg.Host.MaintenanceViewLocked()
		result.ManifestGeneration, result.FlushedThroughSequence = v.Manifest.ManifestGeneration, v.Manifest.FlushedThroughSequence
		if v.Lifecycle != "READY" {
			m.cfg.Host.UnlockEngine()
			return result, notReadyError{}
		}
		if v.Manifest.FlushedThroughSequence >= result.TargetSequence {
			m.cfg.Host.UnlockEngine()
			return result, nil
		}
		if v.Immutable == nil {
			if err := m.cfg.Host.RotateLocked(ctx); err != nil {
				m.fenceFlushRetry()
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					m.cfg.Host.FailLocked(storageError{err})
				}
				m.cfg.Host.UnlockEngine()
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return result, err
				}
				return result, storageError{err}
			}
			v = m.cfg.Host.MaintenanceViewLocked()
		}
		if v.Immutable == nil || v.Immutable.MemtableGeneration < 1 || v.Immutable.EntryCount < 1 || v.Immutable.MaxSequence < 1 || v.Immutable.OpenRecords == nil || v.ActiveWALSegmentID < 1 {
			m.cfg.Host.UnlockEngine()
			return result, errors.New("maintenance: invalid immutable generation or active WAL")
		}
		input := *v.Immutable
		input.WALSegments = slices.Clone(input.WALSegments)
		m.cfg.Stats.Inc(stats.FlushAttempts)
		tableID, err := m.reserveLocked()
		m.cfg.Host.UnlockEngine()
		if err != nil {
			return result, err
		}
		table, err := m.build(ctx, tableID, input.EntryCount, func(b TableBuilder) error { return copyImmutable(ctx, input, b) })
		if err != nil {
			return result, err
		}
		if err := failpoint.Hit(ctx, "flush.after-sstable-finalize.before-manifest"); err != nil {
			return result, err
		}
		m.cfg.Host.LockEngine()
		v = m.cfg.Host.MaintenanceViewLocked()
		if v.Lifecycle != "READY" {
			m.cfg.Host.UnlockEngine()
			return result, notReadyError{}
		}
		if v.Immutable == nil || v.Immutable.MemtableGeneration != input.MemtableGeneration {
			m.cfg.Host.UnlockEngine()
			return result, errors.New("maintenance: immutable generation changed during flush")
		}
		next, err := m.nextManifestLocked(v.Manifest)
		if err == nil {
			next.SSTables = append(next.SSTables, table)
			next.FlushedThroughSequence = input.MaxSequence
			if next.FlushedThroughSequence < v.Manifest.FlushedThroughSequence {
				err = errors.New("maintenance: flush would lower high-water mark")
			}
		}
		if err == nil {
			err = m.publishLocked(ctx, next, input.MemtableGeneration)
		}
		if err == nil {
			m.cfg.Stats.Inc(stats.FlushPublications)
			result.PublishedTableIDs = append(result.PublishedTableIDs, tableID)
			result.ManifestGeneration, result.FlushedThroughSequence = next.ManifestGeneration, next.FlushedThroughSequence
		} else {
			m.fenceFlushRetry()
		}
		m.cfg.Host.UnlockEngine()
		if err != nil {
			return result, err
		}
		if err := failpoint.Hit(ctx, "flush.after-manifest-publish.before-wal-delete"); err != nil {
			return result, err
		}
		if err := m.removeCoveredWAL(ctx, input, next.FlushedThroughSequence); err != nil {
			return result, err
		}
	}
}

func copyImmutable(ctx context.Context, input FlushInput, b TableBuilder) (err error) {
	it, err := input.OpenRecords()
	if err != nil {
		return inputError{err}
	}
	defer func() {
		if closeErr := it.Close(); closeErr != nil {
			err = errors.Join(err, inputError{closeErr})
		}
	}()
	var previous []byte
	var count, maxSequence int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !it.Next() {
			if err := it.Err(); err != nil {
				return inputError{err}
			}
			break
		}
		r := it.Record()
		if err := validateRecord(r); err != nil {
			return inputError{err}
		}
		if previous != nil && bytes.Compare(previous, r.Key) >= 0 {
			return inputError{errors.New("maintenance: immutable keys are not strictly ordered")}
		}
		previous = append(previous[:0], r.Key...)
		if err := b.Add(r); err != nil {
			return err
		}
		count++
		maxSequence = max(maxSequence, r.MutationSequence)
	}
	if count != input.EntryCount || maxSequence != input.MaxSequence {
		return inputError{errors.New("maintenance: immutable metadata disagrees with records")}
	}
	return nil
}

func (m *Maintenance) nextManifestLocked(current manifest.Manifest) (manifest.Manifest, error) {
	if current.ManifestGeneration == math.MaxInt64 {
		err := ErrManifestGenerationExhausted
		m.cfg.Host.FailLocked(err)
		return manifest.Manifest{}, err
	}
	next := current
	next.ManifestGeneration++
	next.NextTableID = m.cfg.Allocator.Next()
	next.SSTables = slices.Clone(current.SSTables)
	return next, nil
}

func (m *Maintenance) removeCoveredWAL(ctx context.Context, input FlushInput, highWater int64) error {
	m.phase(PhaseCleanup)
	var cleanupErr error
	removed := false
	for _, segment := range input.WALSegments {
		m.cfg.Host.LockEngine()
		v := m.cfg.Host.MaintenanceViewLocked()
		if v.Lifecycle != "READY" {
			m.cfg.Host.UnlockEngine()
			return errors.Join(cleanupErr, notReadyError{})
		}
		if segment.WALSegmentID == v.ActiveWALSegmentID || segment.MaxSequence < 1 || segment.MaxSequence > highWater {
			m.cfg.Host.UnlockEngine()
			continue
		}
		if segment.WALSegmentID < 1 {
			m.cfg.Host.UnlockEngine()
			return errors.Join(cleanupErr, errors.New("maintenance: invalid WAL identifier"))
		}
		path := filepath.Join(m.cfg.DataDir, "lsm", "wal", wal.SegmentFileName(segment.WALSegmentID))
		if err := fsio.Remove(ctx, path, ""); err != nil {
			cleanupErr = errors.Join(cleanupErr, storageError{fmt.Errorf("remove covered WAL: %w", err)})
		} else {
			removed = true
			m.cfg.Host.WALRemovedLocked(segment.WALSegmentID)
		}
		m.cfg.Host.UnlockEngine()
	}
	if removed {
		if err := fsio.SyncDir(ctx, filepath.Join(m.cfg.DataDir, "lsm", "wal"), ""); err != nil {
			cleanupErr = errors.Join(cleanupErr, storageError{err})
		}
	}
	return cleanupErr
}
