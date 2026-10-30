// Owner of the frame: Fića; each check serves the rows of its owner
// (mdl002_matrix.go) and is a proposal awaiting that owner.
//
// mdl002_checks.go holds the physical and lifecycle checks of the
// CP1-MDL-002 matrix rows (spec §29.6, "Obavezni fizički/lifecycle
// oracle"; Appendix A: which bytes may have reached storage, which
// manifest is authoritative, which WAL records replay, which files are
// temporary or orphan). Each check compares listings and statuses the
// campaign took at fixed points of a cycle:
//
//	s0, l0   status and listing just before arming, with the node idle
//	f1       the stopped directory right after the crash (for IO_ERROR
//	         maintenance rows: the listing right after the failure)
//	repeats  the stopped directory after each crash of a recovery hook
//	stopped  IO_ERROR maintenance rows: the stopped directory after the
//	         retry and the SIGKILL
//	last     the newest stopped listing before the final healthy start
//	s1       status right after READY, before any client operation
//	after    listing of the running directory after READY
//
// The checks state facts about files, the manifest and counters only;
// the logical outcome is the candidate model's (mdl002_model.go).

package scenarios

import (
	"errors"
	"fmt"
	"slices"

	"dlsm/test/harness"
)

// Check names (mdl002_matrix.go uses them).
const (
	chkInputsRetained            = "inputs-retained"
	chkWALAppendOnly             = "wal-append-only"
	chkWALBytes                  = "wal-bytes"
	chkManifestOld               = "manifest-old"
	chkManifestOldOrNew          = "manifest-old-or-new"
	chkManifestNewFlush          = "manifest-new-flush"
	chkManifestNewCompaction     = "manifest-new-compaction"
	chkTempSSTablePresent        = "temp-sstable-present"
	chkTempManifestPresent       = "temp-manifest-present"
	chkOrphanSSTablePresent      = "orphan-sstable-present"
	chkRotationNewSegment        = "rotation-new-segment"
	chkPrefixEvidence            = "prefix-evidence"
	chkNoRecoveryAppend          = "no-recovery-append"
	chkNextSequence              = "next-sequence"
	chkWALIDFresh                = "wal-id-fresh"
	chkTableIDFresh              = "table-id-fresh"
	chkUnreferencedCleaned       = "unreferenced-cleaned"
	chkManifestMonotonic         = "manifest-monotonic"
	chkReplayed                  = "replayed"
	chkReplaySkipsCovered        = "replay-skips-covered"
	chkTornTailTruncated         = "torn-tail-truncated"
	chkNoTornTail                = "no-torn-tail"
	chkRecoveryNeverReady        = "recovery-never-ready"
	chkRecoveryFilesUnchanged    = "recovery-files-unchanged"
	chkRecoveryManifestUnchanged = "recovery-manifest-unchanged"
	chkRecoveryWALNoAppend       = "recovery-wal-no-append"
	chkTailTruncatedExactly      = "tail-truncated-exactly"
)

// cycleCtx is what one cycle observed.
type cycleCtx struct {
	s0, s1      *harness.StorageStatus
	l0, f1      *dirState
	repeats     []*dirState
	stopped     *dirState // IO_ERROR maintenance: stopped after the retry
	after       *dirState
	confirmed   int64 // mutations confirmed after s0
	confFrames  int64 // their WAL frame bytes
	target      *mutation
	targetBytes int64 // bytes of the target frame the stop left in the WAL
	applied     bool  // the resolved candidate contains the target
	// appliedUnknown: with and without the target were the same state,
	// so the reads cannot tell whether its frame survived.
	appliedUnknown bool
	prefixBytes    int64
	trigger        *evidenceRecord
	neverReady     []error // per repeated recovery crash
	// E3: the tables in sst/ and tmp/ after the previous recovery, and
	// the greatest table ID the process started there may not allocate.
	liveTables   map[int64]bool
	tableIDFloor int64
}

// tableIDs is every table ID in sst/ and tmp/ of the listings and in the
// tables of the statuses.
func tableIDs(dirs []*dirState, sts ...*harness.StorageStatus) []int64 {
	var ids []int64
	for _, d := range dirs {
		if d == nil {
			continue
		}
		for id := range d.sstFiles() {
			ids = append(ids, id)
		}
		ids = append(ids, d.tmpTableIDs()...)
	}
	for _, st := range sts {
		if st == nil {
			continue
		}
		for _, t := range st.SSTables {
			ids = append(ids, t.TableID)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// tableIDFloor is the greatest table ID a process started on d may not
// allocate (§18.3): every ID in sst/ and tmp/ and every ID below the
// manifest's nextTableId.
func tableIDFloor(d *dirState) int64 {
	f := d.maxTableID()
	if d.Manifest != nil {
		f = max(f, d.Manifest.NextTableID-1)
	}
	return f
}

// last is the newest stopped listing before the final healthy start.
func (cc *cycleCtx) last() *dirState {
	switch {
	case len(cc.repeats) > 0:
		return cc.repeats[len(cc.repeats)-1]
	case cc.stopped != nil:
		return cc.stopped
	}
	return cc.f1
}

// checkFunc is one check; an error is the reason it failed.
type checkFunc func(cc *cycleCtx) error

var checkFuncs = map[string]checkFunc{
	// Appendix A: nothing protecting the old state is deleted before the
	// new state is durable, and a published SSTable never changes (I5).
	chkInputsRetained: func(cc *cycleCtx) error {
		for id, f := range cc.l0.sstFiles() {
			g, ok := cc.f1.sstFiles()[id]
			switch {
			case !ok:
				return fmt.Errorf("%s nestao pre trajne objave", sstRel(id))
			case g.SHA != f.SHA:
				return fmt.Errorf("%s promenjen na mestu", sstRel(id))
			}
		}
		for id := range cc.l0.walSegments() {
			if _, ok := cc.f1.walSegments()[id]; !ok {
				return fmt.Errorf("%s nestao pre trajne objave", walRel(id))
			}
		}
		return nil
	},
	// Every WAL file only grew by appending; new segments have new IDs.
	chkWALAppendOnly: func(cc *cycleCtx) error {
		old := cc.l0.walSegments()
		var maxOld int64
		for id, f := range old {
			maxOld = max(maxOld, id)
			g, ok := cc.f1.walSegments()[id]
			if !ok {
				continue // inputs-retained reports a missing segment
			}
			if g.Size < f.Size {
				return fmt.Errorf("%s skraćen sa %d na %d B pre oporavka", walRel(id), f.Size, g.Size)
			}
			ok, err := isPrefix(g, f)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%s: raniji bajtovi su promenjeni", walRel(id))
			}
		}
		for id := range cc.f1.walSegments() {
			if _, ok := old[id]; !ok && id <= maxOld {
				return fmt.Errorf("nov segment %s ima ID ≤ %d", walRel(id), maxOld)
			}
		}
		return nil
	},
	// The WAL grew by exactly the confirmed frames, the bytes of the target
	// frame the hook allows (0, prefixBytes or the whole frame) and one
	// header per new segment (spec §9.3; CLAUDE.md §6 WAL format).
	chkWALBytes: func(cc *cycleCtx) error {
		newSegs := 0
		for id := range cc.f1.walSegments() {
			if _, ok := cc.l0.walSegments()[id]; !ok {
				newSegs++
			}
		}
		want := cc.l0.walTotal() + cc.confFrames + cc.targetBytes + int64(newSegs)*walSegmentHeaderBytes
		if got := cc.f1.walTotal(); got != want {
			return fmt.Errorf("WAL ima %d B, očekivano %d (pre %d + potvrđeni okviri %d + cilj %d + %d novih zaglavlja)",
				got, want, cc.l0.walTotal(), cc.confFrames, cc.targetBytes, newSegs)
		}
		return nil
	},
	chkManifestOld: func(cc *cycleCtx) error {
		a, b := cc.l0.Files[pathManifest], cc.f1.Files[pathManifest]
		if a.SHA == "" || a.SHA != b.SHA {
			return fmt.Errorf("MANIFEST.json nije stari merodavni manifest (generacija pre %s, na disku %s)",
				genOf(cc.l0), genOf(cc.f1))
		}
		return nil
	},
	chkManifestOldOrNew: func(cc *cycleCtx) error {
		if cc.f1.Manifest == nil || cc.l0.Manifest == nil {
			return fmt.Errorf("MANIFEST.json nije kompletan: %v", cc.f1.ManifestErr)
		}
		old, cur := cc.l0.Manifest.Generation, cc.f1.Manifest.Generation
		if cur != old && cur != old+1 {
			return fmt.Errorf("generacija %d nije ni stara %d ni nova %d", cur, old, old+1)
		}
		return nil
	},
	chkManifestNewFlush: func(cc *cycleCtx) error {
		old, cur, err := bothManifests(cc)
		if err != nil {
			return err
		}
		added, removed := tableDiff(old, cur)
		switch {
		case cur.Generation != old.Generation+1:
			return fmt.Errorf("generacija %d, očekivana %d", cur.Generation, old.Generation+1)
		case cur.FlushedThrough <= old.FlushedThrough:
			return fmt.Errorf("flushedThroughSequence %d nije veći od %d", cur.FlushedThrough, old.FlushedThrough)
		case len(added) != 1 || len(removed) != 0:
			return fmt.Errorf("flush je dodao %v i uklonio %v; očekivana tačno jedna nova tabela", added, removed)
		}
		if _, ok := cc.f1.sstFiles()[added[0]]; !ok {
			return fmt.Errorf("objavljena tabela %d nema fajl", added[0])
		}
		return nil
	},
	chkManifestNewCompaction: func(cc *cycleCtx) error {
		old, cur, err := bothManifests(cc)
		if err != nil {
			return err
		}
		added, removed := tableDiff(old, cur)
		switch {
		case cur.Generation != old.Generation+1:
			return fmt.Errorf("generacija %d, očekivana %d", cur.Generation, old.Generation+1)
		case cur.FlushedThrough != old.FlushedThrough:
			return fmt.Errorf("compaction je promenio flushedThroughSequence %d → %d", old.FlushedThrough, cur.FlushedThrough)
		case len(added) != 1 || len(removed) < 2:
			return fmt.Errorf("compaction je dodao %v i uklonio %v; očekivan jedan izlaz i ≥ 2 ulaza", added, removed)
		}
		for _, id := range removed {
			if _, ok := cc.f1.sstFiles()[id]; !ok {
				return fmt.Errorf("ulaz %d obrisan pre brisanja posle objave", id)
			}
		}
		return nil
	},
	chkTempSSTablePresent: func(cc *cycleCtx) error {
		next := int64(0)
		if cc.l0.Manifest != nil {
			next = cc.l0.Manifest.NextTableID
		}
		for _, id := range cc.f1.tmpTableIDs() {
			if id >= next {
				return nil
			}
		}
		return fmt.Errorf("u tmp/ nema privremenog izlaza sa ID ≥ %d (tmp: %v)", next, cc.f1.tmpFiles())
	},
	chkTempManifestPresent: func(cc *cycleCtx) error {
		for _, g := range cc.f1.tmpManifestGenerations() {
			if cc.l0.Manifest != nil && g > cc.l0.Manifest.Generation {
				return nil
			}
		}
		return fmt.Errorf("u tmp/ nema privremenog manifesta sledeće generacije (tmp: %v)", cc.f1.tmpFiles())
	},
	chkOrphanSSTablePresent: func(cc *cycleCtx) error {
		if len(cc.f1.unreferencedTables()) == 0 {
			return errors.New("u sst/ nema nereferenciranog fajla, a granica ga traži")
		}
		return nil
	},
	chkRotationNewSegment: func(cc *cycleCtx) error {
		var fresh []int64
		for id, f := range cc.f1.walSegments() {
			if _, ok := cc.l0.walSegments()[id]; !ok {
				if f.Size != walSegmentHeaderBytes {
					return fmt.Errorf("nov segment %s ima %d B, a prazan ima %d", walRel(id), f.Size, walSegmentHeaderBytes)
				}
				fresh = append(fresh, id)
			}
		}
		if len(fresh) != 1 {
			return fmt.Errorf("očekivan tačno jedan nov prazan segment, ima ih %d", len(fresh))
		}
		return nil
	},
	chkPrefixEvidence: func(cc *cycleCtx) error {
		t := cc.trigger
		if t == nil || t.PrefixBytes == nil || t.FrameLength == nil {
			return errors.New("dokaz failpoint-a nema prefixBytes i frameLength (spec §26.1)")
		}
		if *t.PrefixBytes != cc.prefixBytes {
			return fmt.Errorf("upisan prefiks %d, zadat %d", *t.PrefixBytes, cc.prefixBytes)
		}
		if cc.target != nil && *t.FrameLength != walFrameLength(*cc.target) {
			return fmt.Errorf("frameLength %d, a okvir cilja ima %d B", *t.FrameLength, walFrameLength(*cc.target))
		}
		return nil
	},
	// spec §21.1, I6: recovery appends no frame and assigns no sequence.
	chkNoRecoveryAppend: func(cc *cycleCtx) error {
		st := cc.s1.Stats
		if st == nil {
			return errors.New("status nema stats")
		}
		if st.WalAppendAttempts != 0 || st.WalBytesWritten != 0 {
			return fmt.Errorf("posle oporavka walAppendAttempts=%d walBytesWritten=%d pre ijedne mutacije",
				st.WalAppendAttempts, st.WalBytesWritten)
		}
		return nil
	},
	// spec §21.1 step 11: max(flushed, last valid WAL seq) + 1. Every
	// mutation before s0 and every confirmed one after it is durable; the
	// target counts only when it survived.
	chkNextSequence: func(cc *cycleCtx) error {
		if cc.s0.NextSequence == nil || cc.s1.NextSequence == nil {
			return errors.New("nextSequence je null")
		}
		want := *cc.s0.NextSequence + cc.confirmed
		if cc.applied {
			want++
		}
		got := *cc.s1.NextSequence
		if cc.appliedUnknown && (got == want || got == want+1) {
			return nil
		}
		if got != want {
			return fmt.Errorf("nextSequence %d, očekivano %d (pre %d + potvrđene %d + cilj %v)",
				got, want, *cc.s0.NextSequence, cc.confirmed, cc.applied)
		}
		return nil
	},
	// B17: the new active segment's ID is above every ID on disk.
	chkWALIDFresh: func(cc *cycleCtx) error {
		if cc.s1.ActiveMemtable == nil {
			return errors.New("status nema activeMemtable")
		}
		if got, top := cc.s1.ActiveMemtable.WalSegmentID, cc.last().maxWALID(); got <= top {
			return fmt.Errorf("aktivni WAL %d nije iznad najvećeg ID-ja na disku %d", got, top)
		}
		return nil
	},
	// E3, spec §18.3. The status serves the durable manifest's
	// nextTableId, which §18.2 puts above the IDs reserved before that
	// manifest only: an orphan or temporary output of an interrupted flush
	// or compaction may sit at it, and recovery's allocator goes past it.
	// So a collision is checked on tables, per process: a table the
	// crashed process made (not live after the previous recovery) is above
	// that recovery's floor, and a table the recovered process made (not
	// in the stopped manifest) is above the floor of the stopped
	// directory. A deleted orphan's ID may come back after a later restart,
	// since no file holds it any more.
	chkTableIDFresh: func(cc *cycleCtx) error {
		if cc.s1.Manifest == nil {
			return errors.New("status nema manifest")
		}
		got := cc.s1.Manifest.NextTableID
		if m := cc.last().Manifest; m != nil && got < m.NextTableID {
			return fmt.Errorf("nextTableId %d manji od %d u manifestu", got, m.NextTableID)
		}
		for _, t := range cc.s1.SSTables {
			if t.TableID >= got {
				return fmt.Errorf("nextTableId %d nije iznad objavljene tabele %d", got, t.TableID)
			}
		}
		for _, id := range tableIDs(append([]*dirState{cc.l0, cc.f1, cc.stopped}, cc.repeats...), cc.s0) {
			if !cc.liveTables[id] && id <= cc.tableIDFloor {
				return fmt.Errorf("tabela %d pre pada nije iznad praga prethodnog oporavka %d", id, cc.tableIDFloor)
			}
		}
		// Recovery keeps only the stopped manifest's tables; a table at the
		// ID of a temporary or orphan file it removed is a collision.
		last := cc.last()
		if last.Manifest == nil {
			return fmt.Errorf("zaustavljen MANIFEST.json nije čitljiv: %v", last.ManifestErr)
		}
		floor := tableIDFloor(last)
		for _, id := range tableIDs([]*dirState{cc.after}, cc.s1) {
			if !slices.Contains(manifestIDs(last.Manifest), id) && id <= floor {
				return fmt.Errorf("tabela %d posle oporavka nije iznad najvećeg ID-ja zaustavljenog direktorijuma %d", id, floor)
			}
		}
		return nil
	},
	// I4: unreferenced and temporary outputs never become live and are
	// removed by recovery (G3, G11: the counters count real removals).
	chkUnreferencedCleaned: func(cc *cycleCtx) error {
		last := cc.last()
		orphans, temps := last.unreferencedTables(), last.tmpFiles()
		live := map[int64]bool{}
		for _, t := range cc.s1.SSTables {
			live[t.TableID] = true
		}
		for _, id := range append(slices.Clone(orphans), last.tmpTableIDs()...) {
			if live[id] {
				return fmt.Errorf("nereferenciran izlaz %d je postao merodavan", id)
			}
		}
		for _, id := range orphans {
			if _, ok := cc.after.sstFiles()[id]; ok {
				return fmt.Errorf("orphan %s nije uklonjen", sstRel(id))
			}
		}
		for _, id := range last.tmpTableIDs() {
			if _, ok := cc.after.Files[fmt.Sprintf("%s/sst-%020d.sst.tmp", dirTmp, id)]; ok {
				return fmt.Errorf("privremeni izlaz %d nije uklonjen", id)
			}
		}
		st := cc.s1.Stats
		if st == nil {
			return errors.New("status nema stats")
		}
		if st.OrphanFilesRemoved < int64(len(orphans)) || st.TemporaryFilesRemoved < int64(len(temps)) {
			return fmt.Errorf("orphanFilesRemoved=%d (na disku %d), temporaryFilesRemoved=%d (na disku %d)",
				st.OrphanFilesRemoved, len(orphans), st.TemporaryFilesRemoved, len(temps))
		}
		return nil
	},
	// The manifest recovery accepts is the one on disk; nothing moves back.
	chkManifestMonotonic: func(cc *cycleCtx) error {
		m := cc.last().Manifest
		if m == nil || cc.s1.Manifest == nil {
			return fmt.Errorf("manifest nedostaje (%v)", cc.last().ManifestErr)
		}
		if cc.s1.Manifest.ManifestGeneration < m.Generation || cc.s1.Manifest.FlushedThroughSequence < m.FlushedThrough {
			return fmt.Errorf("posle oporavka generacija %d i flushedThrough %d, na disku %d i %d",
				cc.s1.Manifest.ManifestGeneration, cc.s1.Manifest.FlushedThroughSequence, m.Generation, m.FlushedThrough)
		}
		return nil
	},
	chkReplayed: func(cc *cycleCtx) error {
		if cc.s1.Stats == nil || cc.s1.Stats.WalRecordsReplayed < 1 {
			return errors.New("walRecordsReplayed = 0, a nepokriven trajni zapis postoji")
		}
		return nil
	},
	chkReplaySkipsCovered: func(cc *cycleCtx) error {
		if cc.s1.Stats == nil || cc.s1.Stats.WalRecordsReplayed != 0 {
			return fmt.Errorf("pokriveni zapisi su ponovo primenjeni (walRecordsReplayed=%v)", replayed(cc.s1))
		}
		return nil
	},
	chkTornTailTruncated: func(cc *cycleCtx) error {
		if cc.s1.Stats == nil || cc.s1.Stats.WalTornTailsTruncated != 1 {
			return fmt.Errorf("walTornTailsTruncated=%v, očekivano 1", torn(cc.s1))
		}
		return nil
	},
	chkNoTornTail: func(cc *cycleCtx) error {
		if cc.s1.Stats == nil || cc.s1.Stats.WalTornTailsTruncated != 0 {
			return fmt.Errorf("walTornTailsTruncated=%v, očekivano 0", torn(cc.s1))
		}
		return nil
	},
	chkRecoveryNeverReady: func(cc *cycleCtx) error {
		return errors.Join(cc.neverReady...)
	},
	// recovery.after-manifest-load comes before cleanup and replay: an
	// interrupted start changed nothing.
	chkRecoveryFilesUnchanged: func(cc *cycleCtx) error {
		prev := cc.f1
		for i, cur := range cc.repeats {
			if err := sameFiles(prev, cur); err != nil {
				return fmt.Errorf("pad %d: %w", i+1, err)
			}
			prev = cur
		}
		return nil
	},
	chkRecoveryManifestUnchanged: func(cc *cycleCtx) error {
		want := cc.f1.Files[pathManifest].SHA
		for i, cur := range cc.repeats {
			if cur.Files[pathManifest].SHA != want {
				return fmt.Errorf("pad %d: oporavak je promenio MANIFEST.json", i+1)
			}
		}
		return nil
	},
	// Repeated recovery never appends: an existing WAL file never grows
	// or changes (the first recovery of a torn tail may cut it, checked by
	// tail-truncated-exactly); a new segment holds only its header.
	chkRecoveryWALNoAppend: func(cc *cycleCtx) error {
		prev := cc.f1
		for i, cur := range cc.repeats {
			for id, g := range cur.walSegments() {
				f, ok := prev.walSegments()[id]
				if !ok {
					if g.Size > walSegmentHeaderBytes {
						return fmt.Errorf("pad %d: nov segment %s ima %d B (zapisi su dopisani)", i+1, walRel(id), g.Size)
					}
					continue
				}
				if g.SHA == f.SHA {
					continue
				}
				truncated, err := isPrefix(f, g)
				if err != nil {
					return err
				}
				if !truncated || g.Size >= f.Size {
					return fmt.Errorf("pad %d: %s promenjen (%d → %d B)", i+1, walRel(id), f.Size, g.Size)
				}
				if i > 0 {
					return fmt.Errorf("pad %d: %s ponovo skraćen (%d → %d B): odsečen kompletan okvir", i+1, walRel(id), f.Size, g.Size)
				}
			}
			prev = cur
		}
		return nil
	},
	// The first recovery cut the torn tail exactly at the start of the
	// target frame: the WAL holds what it held before the target.
	chkTailTruncatedExactly: func(cc *cycleCtx) error {
		if len(cc.repeats) == 0 {
			return errors.New("nema zaustavljenog stanja posle oporavka")
		}
		first := cc.repeats[0]
		for id, f := range cc.l0.walSegments() {
			g, ok := first.walSegments()[id]
			if !ok {
				return fmt.Errorf("%s nestao", walRel(id))
			}
			if g.Size != f.Size {
				return fmt.Errorf("%s ima %d B posle odsecanja, a pre ciljnog okvira je imao %d B", walRel(id), g.Size, f.Size)
			}
			if g.SHA != f.SHA {
				return fmt.Errorf("%s: raniji kompletni okviri su promenjeni", walRel(id))
			}
		}
		return nil
	},
}

func genOf(d *dirState) string {
	if d.Manifest == nil {
		return "?"
	}
	return fmt.Sprint(d.Manifest.Generation)
}

func bothManifests(cc *cycleCtx) (*manifestFile, *manifestFile, error) {
	if cc.l0.Manifest == nil || cc.f1.Manifest == nil {
		return nil, nil, fmt.Errorf("manifest nedostaje ili nije kompletan (%v, %v)", cc.l0.ManifestErr, cc.f1.ManifestErr)
	}
	return cc.l0.Manifest, cc.f1.Manifest, nil
}

// tableDiff returns the table IDs added and removed from old to cur.
func tableDiff(old, cur *manifestFile) (added, removed []int64) {
	o, c := old.tableIDs(), cur.tableIDs()
	for _, id := range c {
		if !slices.Contains(o, id) {
			added = append(added, id)
		}
	}
	for _, id := range o {
		if !slices.Contains(c, id) {
			removed = append(removed, id)
		}
	}
	return added, removed
}

func replayed(st *harness.StorageStatus) any {
	if st.Stats == nil {
		return nil
	}
	return st.Stats.WalRecordsReplayed
}

func torn(st *harness.StorageStatus) any {
	if st.Stats == nil {
		return nil
	}
	return st.Stats.WalTornTailsTruncated
}

// runChecks runs the named checks and records each result; it returns the
// first failure.
func runChecks(names []string, cc *cycleCtx, rec *cycleRecord) error {
	var first error
	for _, name := range names {
		fn, ok := checkFuncs[name]
		if !ok {
			return fmt.Errorf("unknown check %q", name)
		}
		err := fn(cc)
		r := checkRecord{Name: name, Passed: err == nil}
		if err != nil {
			r.Detail = err.Error()
			if first == nil {
				first = fmt.Errorf("%s: %w", name, err)
			}
		}
		rec.Checks = append(rec.Checks, r)
	}
	return first
}
