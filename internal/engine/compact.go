package engine

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"math"
	"path/filepath"
	"slices"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

func (m *Maintenance) compact(ctx, requestCtx context.Context, automatic bool) (CompactResult, error) {
	result := CompactResult{InputTableIDs: []int64{}}
	for {
		if err := requestCtx.Err(); err != nil {
			return result, err
		}
		m.cfg.Host.LockEngine()
		v := m.cfg.Host.MaintenanceViewLocked()
		if v.Lifecycle != "READY" {
			m.cfg.Host.UnlockEngine()
			return result, notReadyError{}
		}
		inputs := slices.Clone(v.Manifest.SSTables)
		slices.SortFunc(inputs, func(a, b manifest.Table) int {
			if a.TableID < b.TableID {
				return -1
			}
			if a.TableID > b.TableID {
				return 1
			}
			return 0
		})
		result = CompactResult{TargetSequence: v.Manifest.FlushedThroughSequence, InputTableIDs: make([]int64, len(inputs)), ManifestGeneration: v.Manifest.ManifestGeneration}
		for i, input := range inputs {
			result.InputTableIDs[i] = input.TableID
		}
		if len(inputs) < 2 || automatic && len(inputs) < 4 {
			m.cfg.Host.UnlockEngine()
			return result, nil
		}
		m.setStatusLocked(MaintenanceStatus{Operation: MaintenanceOperationCompaction, Phase: PhaseCapture, InputTableIDs: result.InputTableIDs})
		tableID, err := m.reserveLocked()
		m.cfg.Host.UnlockEngine()
		if err != nil {
			return result, err
		}
		if err := failpoint.Hit(ctx, "compaction.after-selection.before-output"); err != nil {
			return result, err
		}
		var expected int64
		for _, input := range inputs {
			if input.EntryCount < 1 || expected > math.MaxInt64-input.EntryCount {
				return result, storageError{errors.New("maintenance: invalid compaction entry count")}
			}
			expected += input.EntryCount
		}
		m.cfg.Stats.Inc(stats.CompactionAttempts)
		table, err := m.build(ctx, tableID, expected, func(b TableBuilder) error { return m.merge(ctx, inputs, b) })
		if err != nil {
			return result, err
		}
		if err := failpoint.Hit(ctx, "compaction.after-output-finalize.before-manifest"); err != nil {
			return result, err
		}
		m.cfg.Host.LockEngine()
		v = m.cfg.Host.MaintenanceViewLocked()
		if v.Lifecycle != "READY" {
			m.cfg.Host.UnlockEngine()
			return result, notReadyError{}
		}
		if !containsInputs(v.Manifest, inputs) {
			m.cfg.Host.UnlockEngine()
			if automatic {
				return result, errors.New("maintenance: selected inputs changed; waiting for a new compaction trigger")
			}
			continue
		}
		next, err := m.nextManifestLocked(v.Manifest)
		if err == nil {
			next.SSTables = slices.DeleteFunc(next.SSTables, func(t manifest.Table) bool {
				return slices.ContainsFunc(inputs, func(input manifest.Table) bool { return input.TableID == t.TableID && input.File == t.File })
			})
			next.SSTables = append(next.SSTables, table)
			err = m.publishLocked(ctx, next, 0)
		}
		if err == nil {
			m.cfg.Stats.Inc(stats.CompactionPublications)
			result.OutputTableID = &tableID
			result.ManifestGeneration = next.ManifestGeneration
		}
		m.cfg.Host.UnlockEngine()
		if err != nil {
			return result, err
		}
		if err := failpoint.Hit(ctx, "compaction.after-manifest-publish.before-input-delete"); err != nil {
			return result, err
		}
		return result, m.removeInputs(ctx, inputs)
	}
}

func containsInputs(current manifest.Manifest, inputs []manifest.Table) bool {
	for _, input := range inputs {
		if !slices.ContainsFunc(current.SSTables, func(t manifest.Table) bool { return t.TableID == input.TableID && t.File == input.File }) {
			return false
		}
	}
	return true
}

type mergeCursor struct {
	it       record.Iterator
	record   record.Record
	previous []byte
}

func (c *mergeCursor) advance() (bool, error) {
	if !c.it.Next() {
		if err := c.it.Err(); err != nil {
			return false, inputError{err}
		}
		return false, nil
	}
	r := c.it.Record()
	if err := validateRecord(r); err != nil {
		return false, inputError{err}
	}
	if c.previous != nil && bytes.Compare(c.previous, r.Key) >= 0 {
		return false, inputError{errors.New("maintenance: SSTable keys are not strictly ordered")}
	}
	c.previous = append(c.previous[:0], r.Key...)
	c.record = r
	return true, nil
}

type cursorHeap []*mergeCursor

func (h cursorHeap) Len() int           { return len(h) }
func (h cursorHeap) Less(i, j int) bool { return bytes.Compare(h[i].record.Key, h[j].record.Key) < 0 }
func (h cursorHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *cursorHeap) Push(v any)        { *h = append(*h, v.(*mergeCursor)) }
func (h *cursorHeap) Pop() any          { old := *h; v := old[len(old)-1]; *h = old[:len(old)-1]; return v }

func (m *Maintenance) merge(ctx context.Context, inputs []manifest.Table, b TableBuilder) (err error) {
	var cursors []*mergeCursor
	defer func() {
		for _, c := range cursors {
			if closeErr := c.it.Close(); closeErr != nil {
				err = errors.Join(err, inputError{closeErr})
			}
		}
	}()
	var h cursorHeap
	for _, input := range inputs {
		it, err := m.cfg.Tables.Open(input)
		if err != nil {
			return inputError{err}
		}
		c := &mergeCursor{it: it}
		cursors = append(cursors, c)
		ok, err := c.advance()
		if err != nil {
			return err
		}
		if !ok {
			return inputError{errors.New("maintenance: published SSTable has no records")}
		}
		heap.Push(&h, c)
	}
	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		first := heap.Pop(&h).(*mergeCursor)
		group := []*mergeCursor{first}
		winner := first.record
		for h.Len() > 0 && bytes.Equal(h[0].record.Key, winner.Key) {
			c := heap.Pop(&h).(*mergeCursor)
			group = append(group, c)
			if c.record.MutationSequence > winner.MutationSequence {
				winner = c.record
			}
		}
		if err := b.Add(winner); err != nil {
			return err
		}
		for _, c := range group {
			ok, err := c.advance()
			if err != nil {
				return err
			}
			if ok {
				heap.Push(&h, c)
			}
		}
	}
	return nil
}

func (m *Maintenance) removeInputs(ctx context.Context, inputs []manifest.Table) error {
	m.phase(PhaseCleanup)
	var cleanupErr error
	removed := false
	m.cfg.Host.LockEngine()
	defer m.cfg.Host.UnlockEngine()
	if m.cfg.Host.MaintenanceViewLocked().Lifecycle != "READY" {
		return notReadyError{}
	}
	current := m.cfg.Host.MaintenanceViewLocked().Manifest
	for _, input := range inputs {
		if slices.ContainsFunc(current.SSTables, func(t manifest.Table) bool { return t.TableID == input.TableID || t.File == input.File }) {
			return errors.Join(cleanupErr, errors.New("maintenance: compaction input is still referenced"))
		}
		if err := fsio.Remove(ctx, filepath.Join(m.cfg.DataDir, "lsm", "sst", input.File), ""); err != nil {
			cleanupErr = errors.Join(cleanupErr, storageError{err})
		} else {
			removed = true
			m.cfg.Stats.Inc(stats.OrphanFilesRemoved)
		}
	}
	if removed {
		if err := fsio.SyncDir(ctx, filepath.Join(m.cfg.DataDir, "lsm", "sst"), ""); err != nil {
			cleanupErr = errors.Join(cleanupErr, storageError{err})
		}
	}
	return cleanupErr
}
