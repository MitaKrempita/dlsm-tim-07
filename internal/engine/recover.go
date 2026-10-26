// Owner: Boki.
//
// recover.go runs startup recovery (spec §21.1) as a sequence of steps
// with fixed boundaries. ctx is checked only at a boundary, never inside a
// step; every step survives a crash and a rerun (CLAUDE.md §10-G7). This
// part implements steps 1-6:
//
//	1-3 initializeVolume (init.go), one unit: LOCK, node.json and the
//	    directories, the manifest loaded (or the initial one published for
//	    a new database), then recovery.after-manifest-load. On an existing
//	    database nothing on disk has changed yet.
//	4   validateTables: every table the manifest references is opened and
//	    validated by streaming through openTable and compared with its
//	    entry (manifest.ValidateReferences). Nothing is removed before this
//	    step ends (§21.2 step 4, CLAUDE.md §10-G2).
//	5   classifyFiles: referenced, temporary, orphan and unrecognized files,
//	    the WAL candidates, the next walSegmentId and the next tableId, all
//	    computed before anything is removed (§18.3, CLAUDE.md §10-B17, E3).
//	6   removeUnreferenced: only temporary and orphan files are removed,
//	    then each directory that lost a file is synced. No WAL segment and
//	    no unrecognized name is touched (DESIGN.md, "Oporavak i politika
//	    oštećenja").
//	7   orderSegments: the final segments in lsm/wal by numeric ID, never
//	    by listing order or time (CLAUDE.md §10-B14).
//	8   validateSegments: every segment is scanned without applying
//	    anything; corruption, a torn tail before the last segment and a
//	    sequence that does not rise across segments are FAILED (§16.4,
//	    FORMAT.md). All segments are checked before any tail is cut.
//	9   truncateTail: only the torn tail of the last segment is cut and
//	    synced; then recovery.after-wal-tail-truncate, also when nothing was
//	    cut.
//	10  replaySegments: a second scan applies every frame above
//	    flushedThroughSequence to one private MemTable of generation 1,
//	    frozen if it received anything (§21.3). Nothing is appended to the
//	    WAL and no sequence is assigned.
//	11  computeNextSequence: max(flushedThroughSequence, every valid WAL
//	    sequence) + 1, FAILED if that leaves the range (§6); then
//	    recovery.after-wal-replay.before-ready.
//
// Steps 1-11 change nothing on disk except the cleanup of step 6 and the
// cut of step 9. A new or partially initialized volume has done steps 4-6
// inside initializeVolume already (its manifest has no tables), so only
// they are skipped; steps 7-11 see the empty segment init created. Steps
// 12-15 are not implemented yet.

package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/manifest"
	"dlsm/internal/memtable"
	"dlsm/internal/record"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
)

// manifestLoadFailpoint is reached once per start, right after §21.1 step
// 3 (§26.2): the authoritative manifest is known, cleanup and replay have
// not run.
const manifestLoadFailpoint = "recovery.after-manifest-load"

// walTailTruncateFailpoint is reached once per start when step 9 ends,
// whether or not a tail was cut (CLAUDE.md §11, question 3).
const walTailTruncateFailpoint = "recovery.after-wal-tail-truncate"

// walReplayFailpoint is reached once per start at the end of step 11: the
// valid WAL suffix and the next sequence exist only in memory (§26.2), and
// step 12, the first durable change after replay, has not run.
const walReplayFailpoint = "recovery.after-wal-replay.before-ready"

var errRecoverCalled = errors.New("engine: Recover already called")

// recoveryState is what the steps hand to the next ones.
type recoveryState struct {
	class volumeClass // step 3: the volume state and the manifest
	// tables are the referenced tables opened and validated in step 4, in
	// ascending tableId; step 14 builds the view from them.
	tables []Table
	files  manifest.Files // step 5
	// walSegmentIDs are the final segment names in lsm/wal, ascending; not
	// trusted until steps 7-8 scan them.
	walSegmentIDs    []int64
	nextWALSegmentID int64 // ID of the next new segment (step 12)
	nextTableID      int64 // = allocator.Next() at step 5
	allocator        *manifest.Allocator

	// scans are the step 8 results in walSegmentIDs order; after step 9 the
	// last one describes the segment as cut.
	scans []wal.ScanResult
	// immutable is the frozen recovered generation 1, nil when no frame was
	// above flushedThroughSequence (CLAUDE.md §10-G6).
	immutable *memtable.MemTable
	// immutableSegments are the old segments holding its records, role
	// IMMUTABLE, ascending; they stay until its flush is published.
	immutableSegments []walSegment
	// nextSequence and lastDurableSequence are set by step 11.
	nextSequence        int64
	lastDurableSequence int64
}

// closeTables closes the tables of step 4, once. They are opened read-only,
// so a close error loses nothing; it is returned for the log.
func (rs *recoveryState) closeTables() error {
	var errs []error
	for _, t := range rs.tables {
		errs = append(errs, t.Close())
	}
	rs.tables = nil
	return errors.Join(errs...)
}

// recoverThrough runs the steps up to and including last (3..11; tests
// stop earlier to simulate a crash after that step). Before every step it
// checks ctx: a cancelled ctx closes the tables, leaves RECOVERING and
// returns ctx.Err(). A failed step moves the engine to FAILED
// (recoveryFailed); the error is a *FatalError, or ErrLockHeld without any
// transition.
func (e *Engine) recoverThrough(ctx context.Context, last int) (*recoveryState, error) {
	rs := &recoveryState{}
	steps := []struct {
		step int
		run  func(context.Context, *recoveryState) error
	}{
		{3, e.recoverVolume},
		{4, e.validateTables},
		{5, func(_ context.Context, rs *recoveryState) error { return e.classifyFiles(rs) }},
		{6, func(ctx context.Context, rs *recoveryState) error { return e.removeUnreferenced(ctx, rs.files) }},
		{7, e.orderSegments},
		{8, e.validateSegments},
		{9, e.truncateTail},
		{10, e.replaySegments},
		{11, e.computeNextSequence},
	}
	for _, s := range steps {
		if s.step > last {
			break
		}
		if s.step >= 4 && s.step <= 6 && rs.class.state != volumeExisting {
			continue // initializeVolume did steps 4-6 of a volume without tables
		}
		if err := ctx.Err(); err != nil {
			e.closeRecoveryTables(rs)
			return nil, err
		}
		if err := s.run(ctx, rs); err != nil {
			e.closeRecoveryTables(rs)
			return nil, e.recoveryFailed(err)
		}
	}
	return rs, nil
}

// closeRecoveryTables closes the step 4 tables and logs a close error.
func (e *Engine) closeRecoveryTables(rs *recoveryState) {
	if err := rs.closeTables(); err != nil {
		e.cfg.Logger.Warn("engine.table.close.failed", "error", err.Error())
	}
}

// recoveryFailed ends recovery for err. LOCK held by another process is
// returned as it is: nothing was touched and the process exits (CLAUDE.md
// §11). Anything else moves the engine to FAILED, which sets
// lastFatalError and logs engine.failed with the category (fatalStatus,
// logTransition), and is returned as a *FatalError. Nothing is retried
// (CLAUDE.md §10-A7, G8).
func (e *Engine) recoveryFailed(err error) error {
	if errors.Is(err, ErrLockHeld) {
		return err
	}
	e.transition(EngineModeFailed, err)
	var fatal *FatalError
	if errors.As(err, &fatal) {
		return fatal
	}
	st := fatalStatus(e.cfg.DataDir, err)
	return &FatalError{Code: st.Code, Message: st.Message, Err: err}
}

// recoverVolume is steps 1-3.
func (e *Engine) recoverVolume(ctx context.Context, rs *recoveryState) error {
	class, err := e.initializeVolume(ctx)
	rs.class = class
	return err
}

// validateTables is step 4. The validator maps each referenced path back to
// its manifest entry, opens the table through openTable (streaming
// validation, CLAUDE.md §10-D11) and returns the metadata the table itself
// reports; ValidateReferences compares them with the entry (§18.2). Without
// an opener a referenced table is FAILED, never skipped. A manifest without
// tables calls nothing.
func (e *Engine) validateTables(_ context.Context, rs *recoveryState) error {
	m := rs.class.manifest
	entries := make(map[string]manifest.Table, len(m.SSTables))
	for _, t := range m.SSTables {
		entries[t.File] = t
	}
	validate := func(path string) (manifest.Table, error) {
		entry, ok := entries[filepath.Base(path)]
		if !ok {
			return manifest.Table{}, fmt.Errorf("engine: %s is not in the manifest", filepath.Base(path))
		}
		t, err := e.openTable(entry)
		if errors.Is(err, errTableOpenerUnavailable) {
			return manifest.Table{}, &FatalError{Code: codeInternalError, Err: err,
				Message: fmt.Sprintf("lsm/sst/%s: tableId %d: no SSTable validator configured", entry.File, entry.TableID)}
		} else if err != nil {
			return manifest.Table{}, err
		}
		rs.tables = append(rs.tables, t)
		return manifest.Table{
			TableID: t.TableID(), File: t.File(), MinKey: string(t.MinKey()), MaxKey: string(t.MaxKey()),
			MinSequence: t.MinSequence(), MaxSequence: t.MaxSequence(), EntryCount: t.EntryCount(), SizeBytes: t.SizeBytes(),
		}, nil
	}
	if err := manifest.ValidateReferences(e.cfg.DataDir, m, validate); err != nil {
		return err
	}
	slices.SortFunc(rs.tables, func(a, b Table) int { return cmp.Compare(a.TableID(), b.TableID()) })
	return nil
}

// classifyFiles is step 5, also used by initializeVolume. It only reads:
// manifest.Classify sorts sst/ and tmp/ against rs.class.manifest, the WAL
// candidates are the final segment names in wal/, and both allocators
// start above every syntactically valid ID in wal/, sst/ and tmp/ while
// the temporary files still exist (§16.1, §18.3). Unrecognized names are
// logged and left alone.
func (e *Engine) classifyFiles(rs *recoveryState) error {
	root := e.cfg.DataDir
	lsmDir := filepath.Join(root, "lsm")
	walDir, tmpDir := filepath.Join(lsmDir, "wal"), filepath.Join(lsmDir, "tmp")
	files, err := manifest.Classify(root, rs.class.manifest)
	if errors.Is(err, manifest.ErrTableIDExhausted) {
		return &FatalError{Code: CategoryRangeExhausted, Message: "tableId exhausted" + exhaustedTableFile(lsmDir), Err: err}
	} else if err != nil {
		return err
	}
	walSegmentID, err := wal.NextSegmentID(walDir, tmpDir)
	if errors.Is(err, wal.ErrSegmentIDExhausted) {
		return &FatalError{Code: CategoryRangeExhausted, Message: "walSegmentId exhausted", Err: err}
	} else if err != nil {
		return err
	}
	walSegmentIDs, unrecognizedWAL, err := walCandidates(walDir)
	if err != nil {
		return err
	}
	allocator, err := manifest.NewAllocator(files.NextTableID)
	if err != nil {
		return err
	}
	for _, rel := range append(slices.Clone(files.Unrecognized), unrecognizedWAL...) {
		e.cfg.Logger.Warn("recovery.file.unrecognized", "path", rel)
	}
	rs.files = files
	rs.walSegmentIDs = walSegmentIDs
	rs.nextWALSegmentID = walSegmentID
	rs.nextTableID = files.NextTableID
	rs.allocator = allocator
	return nil
}

// walCandidates lists walDir: the IDs of the final segment names, sorted by
// numeric ID, never by listing order or modification time (CLAUDE.md
// §10-B14), and every other name relative to DataDir. It only reads.
func walCandidates(walDir string) ([]int64, []string, error) {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return nil, nil, err
	}
	walSegmentIDs := make([]int64, 0, len(entries))
	var unrecognized []string
	for _, entry := range entries {
		if walSegmentID, ok := wal.ParseSegmentFileName(entry.Name()); ok {
			walSegmentIDs = append(walSegmentIDs, walSegmentID)
		} else {
			unrecognized = append(unrecognized, "lsm/wal/"+entry.Name())
		}
	}
	slices.Sort(walSegmentIDs)
	return walSegmentIDs, unrecognized, nil
}

// exhaustedTableFile names the first file in sst/ or tmp/ whose table ID
// is 2^63-1, as ": lsm/<dir>/<name>", for the RANGE_EXHAUSTED message
// (DESIGN.md); "" if it cannot be read.
func exhaustedTableFile(lsmDir string) string {
	for _, dir := range []string{"sst", "tmp"} {
		entries, err := os.ReadDir(filepath.Join(lsmDir, dir))
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if tableID, ok := manifest.ParseTableFileName(strings.TrimSuffix(entry.Name(), ".tmp")); ok && tableID == math.MaxInt64 {
				return ": lsm/" + dir + "/" + entry.Name()
			}
		}
	}
	return ""
}

// removeUnreferenced is step 6, also used by initializeVolume: it removes
// the temporary files (lsm/tmp) and the orphan tables (lsm/sst) that
// classifyFiles found, counting each one after it is actually removed
// (CLAUDE.md §10-G11), and syncs every directory that lost a file. A
// failure is returned at once and never retried; the next start classifies
// again against the unchanged manifest and reaches the same result
// (§21.2 step 6).
func (e *Engine) removeUnreferenced(ctx context.Context, files manifest.Files) error {
	root := e.cfg.DataDir
	for _, group := range []struct {
		rels    []string
		dir     string
		counter stats.Counter
	}{
		{files.Temporary, filepath.Join(root, "lsm", "tmp"), stats.TemporaryFilesRemoved},
		{files.Orphan, filepath.Join(root, "lsm", "sst"), stats.OrphanFilesRemoved},
	} {
		for _, rel := range group.rels {
			if err := fsio.Remove(ctx, filepath.Join(root, filepath.FromSlash(rel)), ""); err != nil {
				return err
			}
			e.cfg.Stats.Inc(group.counter)
		}
		if len(group.rels) > 0 {
			if err := fsio.SyncDir(ctx, group.dir, ""); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) walDir() string { return filepath.Join(e.cfg.DataDir, "lsm", "wal") }

// orderSegments is step 7. It lists wal/ again instead of trusting step 5,
// so a new volume, which skips step 5, sees the segment init created; wal/
// is unchanged since step 5 (step 6 never touches it).
func (e *Engine) orderSegments(_ context.Context, rs *recoveryState) error {
	walSegmentIDs, _, err := walCandidates(e.walDir())
	if err != nil {
		return err
	}
	rs.walSegmentIDs = walSegmentIDs
	return nil
}

// validateSegments is step 8: a read-only scan of every segment in ID
// order, applying nothing, so corrupt bytes never become state (§21.2 step
// 8). Fatal, in this order per segment:
//   - CORRUPT, with the scanner's category, segment and offset (FORMAT.md);
//   - TORN_TAIL in a segment that is not the last one: an incomplete frame
//     followed by more log is an interior frame (§16.4), WAL_FRAME at the
//     start of that frame (DESIGN.md, "Oporavak, koraci 7–11");
//   - a non-empty segment whose first sequence is not above the highest of
//     every earlier segment, WAL_SEQUENCE_ORDER at offset 24; an empty
//     segment does not move the bound (FORMAT.md).
//
// Nothing is sorted and nothing is truncated here: every segment is checked
// before step 9 may cut the last one.
func (e *Engine) validateSegments(_ context.Context, rs *recoveryState) error {
	rs.scans = make([]wal.ScanResult, 0, len(rs.walSegmentIDs))
	var highest int64
	for i, walSegmentID := range rs.walSegmentIDs {
		res, err := wal.ScanSegment(filepath.Join(e.walDir(), wal.SegmentFileName(walSegmentID)), nil)
		if err != nil {
			return err
		}
		if corrupt := res.Corruption(); corrupt != nil {
			return corrupt
		}
		if res.Status == wal.StatusTornTail && i != len(rs.walSegmentIDs)-1 {
			return wal.NewCorruption(walSegmentID, res.ValidEnd, wal.CategoryWALFrame, "incomplete frame before the last segment")
		}
		if res.Records > 0 {
			if res.FirstSequence <= highest {
				return wal.NewCorruption(walSegmentID, wal.HeaderSize, wal.CategoryWALSequenceOrder,
					fmt.Sprintf("first mutation sequence %d is not above %d of an earlier segment", res.FirstSequence, highest))
			}
			highest = res.LastSequence
		}
		rs.scans = append(rs.scans, res)
	}
	return nil
}

// truncateTail is step 9. Only a TORN_TAIL of the last segment is cut, to
// the start of the incomplete frame, and the file is synced
// (wal.TruncateTail); walTornTailsTruncated counts the cut after it
// succeeded (CLAUDE.md §10-G11). A rerun then scans the segment as VALID
// and cuts nothing more (CLAUDE.md §10-B13). The hook is reached every
// time the step ends.
func (e *Engine) truncateTail(ctx context.Context, rs *recoveryState) error {
	if n := len(rs.scans); n > 0 && rs.scans[n-1].Status == wal.StatusTornTail {
		res := rs.scans[n-1]
		if err := wal.TruncateTail(ctx, filepath.Join(e.walDir(), wal.SegmentFileName(res.WalSegmentID)), res); err != nil {
			return err
		}
		e.cfg.Stats.Inc(stats.WALTornTailsTruncated)
		e.cfg.Logger.Info("recovery.wal.tail.truncated", "walSegmentId", res.WalSegmentID,
			"offset", res.ValidEnd, "removedBytes", res.FileSize-res.ValidEnd)
		res.Status, res.FileSize = wal.StatusValid, res.ValidEnd
		rs.scans[n-1] = res
	}
	return failpoint.Hit(ctx, walTailTruncateFailpoint)
}

// replaySegments is step 10 (§21.3). A second scan of each segment that
// holds a frame above flushedThroughSequence applies those frames, in file
// order, to one private MemTable of generation 1; Apply keeps the highest
// sequence per key and copies the bytes, and a tombstone stays a tombstone
// (I8, CLAUDE.md §10-B15). The scan must see the segment exactly as step 8
// validated it (and step 9 cut it), otherwise nothing is used. The table
// is frozen and becomes rs.immutable only if it received a frame; the
// segments it came from protect it. Nothing is written to the WAL and no
// sequence is assigned (CLAUDE.md §10-B14). walRecordsReplayed counts every
// applied frame, overwritten ones included, once all segments are read.
func (e *Engine) replaySegments(_ context.Context, rs *recoveryState) error {
	flushed := rs.class.manifest.FlushedThroughSequence
	recovered := memtable.New(1)
	var applied int64
	for _, res := range rs.scans {
		if res.LastSequence <= flushed {
			continue // empty or fully covered by the published tables
		}
		again, err := wal.ScanSegment(filepath.Join(e.walDir(), wal.SegmentFileName(res.WalSegmentID)), func(f wal.Frame) error {
			if f.MutationSequence > flushed {
				recovered.Apply(record.Record{Key: f.Key, MutationSequence: f.MutationSequence, Kind: record.Kind(f.Kind), Value: f.Value})
				applied++
			}
			return nil
		})
		if err != nil {
			return err
		}
		if again.Status != wal.StatusValid || again.Records != res.Records || again.LastSequence != res.LastSequence || again.FileSize != res.FileSize {
			return fmt.Errorf("engine: wal segment %d changed between validation and replay", res.WalSegmentID)
		}
		rs.immutableSegments = append(rs.immutableSegments, walSegment{walSegmentID: res.WalSegmentID, role: WALRoleImmutable,
			minSequence: res.FirstSequence, maxSequence: res.LastSequence, sizeBytes: res.FileSize})
	}
	e.cfg.Stats.Add(stats.WALRecordsReplayed, applied)
	if applied == 0 {
		return nil
	}
	recovered.Freeze()
	rs.immutable = recovered
	e.cfg.Logger.Info("recovery.wal.replayed", "records", applied, "memtableGeneration", recovered.MemtableGeneration(),
		"walSegments", len(rs.immutableSegments))
	return nil
}

// computeNextSequence is step 11: max(flushedThroughSequence, the highest
// valid sequence of every segment) + 1. Every valid frame counts, also one
// overwritten in the recovered MemTable or covered by a table (CLAUDE.md
// §10-G5); a cut incomplete frame never counts, so its number may come back
// (§6, the 48 of §21.2). Before +1 the value is checked: 2^63-1 leaves no
// next sequence, the status shows nextSequence null and the engine is
// FAILED (§6, §24). Then the replay hook: everything rebuilt so far lives
// only in memory, and step 12 is the first durable change after replay.
func (e *Engine) computeNextSequence(ctx context.Context, rs *recoveryState) error {
	highest := rs.class.manifest.FlushedThroughSequence
	for _, res := range rs.scans {
		highest = max(highest, res.LastSequence)
	}
	if highest == math.MaxInt64 {
		e.engineLock.Lock()
		e.sequenceExhausted = true
		e.publishStatusLocked()
		e.engineLock.Unlock()
		return &FatalError{Code: CategoryRangeExhausted, Message: "mutationSequence exhausted"}
	}
	rs.nextSequence, rs.lastDurableSequence = highest+1, highest
	return failpoint.Hit(ctx, walReplayFailpoint)
}
