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
//
// A new or partially initialized volume has done steps 4-6 inside
// initializeVolume already (its manifest has no tables), so they are
// skipped. Steps 7-15 are not implemented yet.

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

	"dlsm/internal/fsio"
	"dlsm/internal/manifest"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
)

// manifestLoadFailpoint is reached once per start, right after §21.1 step
// 3 (§26.2): the authoritative manifest is known, cleanup and replay have
// not run.
const manifestLoadFailpoint = "recovery.after-manifest-load"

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

// recoverThrough runs the steps up to and including last (3..6; tests stop
// earlier to simulate a crash after that step). Before every step it checks
// ctx: a cancelled ctx closes the tables, leaves RECOVERING and returns
// ctx.Err(). A failed step moves the engine to FAILED (recoveryFailed);
// the error is a *FatalError, or ErrLockHeld without any transition.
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
	}
	for _, s := range steps {
		if s.step > last {
			break
		}
		if err := ctx.Err(); err != nil {
			e.closeRecoveryTables(rs)
			return nil, err
		}
		if err := s.run(ctx, rs); err != nil {
			e.closeRecoveryTables(rs)
			return nil, e.recoveryFailed(err)
		}
		if s.step == 3 && rs.class.state != volumeExisting {
			break // initializeVolume did steps 4-6 of a volume without tables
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
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return err
	}
	walSegmentIDs := make([]int64, 0, len(entries))
	unrecognized := slices.Clone(files.Unrecognized)
	for _, entry := range entries {
		if walSegmentID, ok := wal.ParseSegmentFileName(entry.Name()); ok {
			walSegmentIDs = append(walSegmentIDs, walSegmentID)
		} else {
			unrecognized = append(unrecognized, "lsm/wal/"+entry.Name())
		}
	}
	slices.Sort(walSegmentIDs) // by numeric ID, never by listing order (CLAUDE.md §10-B14)
	allocator, err := manifest.NewAllocator(files.NextTableID)
	if err != nil {
		return err
	}
	for _, rel := range unrecognized {
		e.cfg.Logger.Warn("recovery.file.unrecognized", "path", rel)
	}
	rs.files = files
	rs.walSegmentIDs = walSegmentIDs
	rs.nextWALSegmentID = walSegmentID
	rs.nextTableID = files.NextTableID
	rs.allocator = allocator
	return nil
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
