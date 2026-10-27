// Owner: Boki.
//
// mdl001_restart.go holds the restarts of CP1-MDL-001 (spec §29.6; docs/tim/boki.md,
// task 9): the planned SIGKILL restarts with the physical oracle after
// each one, and the final offline inspectors. Nothing here decodes WAL
// frames or SSTables: the oracle reads the status, the file names and
// MANIFEST.json (mdl002_disk.go) and the inspectors' output (CLAUDE.md
// §0.9).

package scenarios

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
	"dlsm/test/model"
)

// mdl001Seen holds the largest mutationSequence, walSegmentId, tableId and
// manifest generation the run has seen in any status, maintenance
// response or stopped directory (spec §29.6: sequence numbers and file IDs
// never collide, the manifest never goes back). nextSequence and
// nextTableId are not themselves seen IDs: they are what a restart is
// checked against. TableID is the largest published table ID (a manifest,
// the status, a maintenance response); ReservedTableID the largest table
// ID of a file in sst/ or tmp/ of a stopped directory, orphans and
// temporary outputs included. The status serves the durable manifest's
// nextTableId, which covers only the IDs reserved before that manifest
// (spec §18), so a restart compares it with TableID; ReservedTableID
// bounds the tables published after the restart (newTablesAbove).
type mdl001Seen struct {
	Sequence           int64 `json:"sequence"`
	WALSegmentID       int64 `json:"walSegmentId"`
	TableID            int64 `json:"tableId"`
	ReservedTableID    int64 `json:"reservedTableId"`
	ManifestGeneration int64 `json:"manifestGeneration"`
}

// newTablesAbove requires every table ID not in known to be above floor,
// the largest table ID seen before the last restart, and adds it to
// known: a table published after a restart never reuses an orphan, a
// temporary output or an earlier table (spec §29.6, CLAUDE.md §10-E3).
func newTablesAbove(known map[int64]bool, floor int64, ids []int64) error {
	for _, id := range ids {
		if known[id] {
			continue
		}
		if id <= floor {
			return fmt.Errorf("nova tabela %d nije veća od tableId %d viđenog pre restarta (sudar ID-jeva)", id, floor)
		}
		known[id] = true
	}
	return nil
}

func maxPtr(m *int64, p *int64) {
	if p != nil {
		*m = max(*m, *p)
	}
}

// addStatus takes every sequence and ID a storage status shows.
func (s *mdl001Seen) addStatus(st *harness.StorageStatus) {
	if a := st.ActiveMemtable; a != nil {
		s.WALSegmentID = max(s.WALSegmentID, a.WalSegmentID)
		maxPtr(&s.Sequence, a.MaxSequence)
	}
	if im := st.ImmutableMemtable; im != nil {
		maxPtr(&s.Sequence, im.MaxSequence)
		for _, id := range im.WalSegmentIDs {
			s.WALSegmentID = max(s.WALSegmentID, id)
		}
	}
	for _, w := range st.WALSegments {
		s.WALSegmentID = max(s.WALSegmentID, w.SegmentID)
		maxPtr(&s.Sequence, w.MaxSequence)
	}
	if m := st.Manifest; m != nil {
		s.ManifestGeneration = max(s.ManifestGeneration, m.ManifestGeneration)
		s.Sequence = max(s.Sequence, m.FlushedThroughSequence)
	}
	for _, t := range st.SSTables {
		s.TableID = max(s.TableID, t.TableID)
		s.Sequence = max(s.Sequence, t.MaxSequence)
	}
	if m := st.Maintenance; m != nil {
		s.addTables(m.InputTableIDs...)
	}
}

// addDir takes the IDs of a stopped directory: WAL segments in wal/ and
// tmp/ (B17), tables in sst/ and tmp/ as reserved (E3), and the manifest
// with its published tables.
func (s *mdl001Seen) addDir(d *dirState) {
	s.WALSegmentID = max(s.WALSegmentID, d.maxWALID())
	s.ReservedTableID = max(s.ReservedTableID, d.maxTableID())
	if m := d.Manifest; m != nil {
		s.ManifestGeneration = max(s.ManifestGeneration, m.Generation)
		s.Sequence = max(s.Sequence, m.FlushedThrough)
		s.addTables(m.tableIDs()...)
	}
}

// addTables takes table IDs from a maintenance response or the status.
func (s *mdl001Seen) addTables(ids ...int64) {
	for _, id := range ids {
		s.TableID = max(s.TableID, id)
	}
}

// checkRestartIDs checks the first status after a restart's READY against
// everything seen before it: nextSequence above every sequence, a new
// ACTIVE WAL segment above every segment ID, nextTableId above every
// published table ID, and a manifest generation that did not go back.
func checkRestartIDs(seen mdl001Seen, st *harness.StorageStatus) error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if st.Lifecycle != harness.LifecycleReady {
		bad("lifecycle %s, očekivano READY", st.Lifecycle)
	}
	switch {
	case st.NextSequence == nil:
		bad("nextSequence je null")
	case *st.NextSequence <= seen.Sequence:
		bad("nextSequence %d nije veći od viđenog sequence %d", *st.NextSequence, seen.Sequence)
	}
	if st.ActiveMemtable == nil {
		bad("status bez activeMemtable")
	} else {
		active := st.ActiveMemtable.WalSegmentID
		if active <= seen.WALSegmentID {
			bad("aktivni WAL segment %d nije veći od viđenog ID-ja %d", active, seen.WALSegmentID)
		}
		var roles []int64
		for _, w := range st.WALSegments {
			if w.Role == "ACTIVE" {
				roles = append(roles, w.SegmentID)
			}
		}
		if len(roles) != 1 || roles[0] != active {
			bad("walSegments sa ulogom ACTIVE %v, activeMemtable.walSegmentId %d", roles, active)
		}
	}
	if st.Manifest == nil {
		bad("status bez manifest")
	} else {
		if st.Manifest.NextTableID <= seen.TableID {
			bad("nextTableId %d nije veći od viđenog tableId %d", st.Manifest.NextTableID, seen.TableID)
		}
		if st.Manifest.ManifestGeneration < seen.ManifestGeneration {
			bad("generacija manifesta %d manja od viđene %d", st.Manifest.ManifestGeneration, seen.ManifestGeneration)
		}
	}
	return errors.Join(errs...)
}

// checkManifestRefs validates the parts of a listed manifest the oracle
// can see without production code (spec §18.2, CLAUDE.md §10-E9): every
// required field present, file = sst-<tableId, 20 digits>.sst without a
// path, no duplicate ID, nextTableId above every ID, and every referenced
// file present in sst/.
func checkManifestRefs(d *dirState) error {
	if d.Manifest == nil {
		if d.ManifestErr != nil {
			return d.ManifestErr
		}
		return errors.New("MANIFEST.json ne postoji")
	}
	m := d.Manifest
	ids := map[int64]bool{}
	for _, t := range m.Tables {
		if want := strings.TrimPrefix(sstRel(t.TableID), dirSST+"/"); t.File != want {
			return fmt.Errorf("manifest: tabela %d ima fajl %q, očekivano %q", t.TableID, t.File, want)
		}
		if ids[t.TableID] {
			return fmt.Errorf("manifest: tableId %d dva puta", t.TableID)
		}
		ids[t.TableID] = true
		if t.TableID >= m.NextTableID {
			return fmt.Errorf("manifest: nextTableId %d nije veći od tableId %d", m.NextTableID, t.TableID)
		}
		if _, ok := d.Files[sstRel(t.TableID)]; !ok {
			return fmt.Errorf("manifest generacije %d referencira %s, a fajla nema", m.Generation, t.File)
		}
	}
	return nil
}

// checkStoppedDir validates the manifest of a directory stopped by
// SIGKILL and returns its orphan tables (in sst/, not referenced) and its
// temporary files: none of them may become authoritative after recovery.
func checkStoppedDir(d *dirState, seen mdl001Seen) (orphans []int64, tmp []string, err error) {
	if err := checkManifestRefs(d); err != nil {
		return nil, nil, fmt.Errorf("zaustavljen direktorijum: %w", err)
	}
	if d.Manifest.Generation < seen.ManifestGeneration {
		return nil, nil, fmt.Errorf("zaustavljen direktorijum: generacija manifesta %d manja od viđene %d",
			d.Manifest.Generation, seen.ManifestGeneration)
	}
	orphans, tmp = d.unreferencedTables(), d.tmpFiles()
	if orphans == nil {
		orphans = []int64{}
	}
	if tmp == nil {
		tmp = []string{}
	}
	return orphans, tmp, nil
}

// checkRecoveredDir compares an idle running directory after recovery
// with the stopped one before it and with the idle status st: the
// manifest is valid and is what the status serves, its generation did not
// go back, every orphan and temporary file of the stopped directory is
// gone and none of their IDs is referenced, and tmp/ is empty.
func checkRecoveredDir(stopped, running *dirState, st *harness.StorageStatus) error {
	if err := checkManifestRefs(running); err != nil {
		return fmt.Errorf("posle oporavka: %w", err)
	}
	m := running.Manifest
	if st.Manifest == nil || st.Manifest.ManifestGeneration != m.Generation {
		return fmt.Errorf("status ne služi MANIFEST.json generacije %d: %+v", m.Generation, st.Manifest)
	}
	served := make([]int64, 0, len(st.SSTables))
	for _, t := range st.SSTables {
		served = append(served, t.TableID)
	}
	slices.Sort(served)
	if !slices.Equal(served, m.tableIDs()) {
		return fmt.Errorf("status služi tabele %v, manifest referencira %v", served, m.tableIDs())
	}
	if stopped.Manifest != nil && m.Generation < stopped.Manifest.Generation {
		return fmt.Errorf("generacija manifesta %d posle oporavka manja od %d pre restarta", m.Generation, stopped.Manifest.Generation)
	}
	ref := map[int64]bool{}
	for _, id := range m.tableIDs() {
		ref[id] = true
	}
	for _, id := range stopped.unreferencedTables() {
		if ref[id] {
			return fmt.Errorf("orphan tabela %d iz zaustavljenog direktorijuma postala merodavna", id)
		}
		if _, ok := running.Files[sstRel(id)]; ok {
			return fmt.Errorf("orphan %s nije uklonjen oporavkom", sstRel(id))
		}
	}
	for _, id := range stopped.tmpTableIDs() {
		if ref[id] {
			return fmt.Errorf("tableId %d privremenog izlaza postao merodavan", id)
		}
	}
	if tmp := running.tmpFiles(); len(tmp) > 0 {
		return fmt.Errorf("tmp/ u mirovanju posle oporavka nije prazan: %v", tmp)
	}
	return nil
}

// checkInspectManifest compares "inspect manifest" with MANIFEST.json of
// the stopped directory d.
func checkInspectManifest(stdout string, d *dirState) error {
	in, err := parseManifest([]byte(stdout))
	if err != nil {
		return fmt.Errorf("inspect manifest: %w", err)
	}
	want := d.Manifest
	byID := func(a, b manifestTable) int { return cmp.Compare(a.TableID, b.TableID) }
	got, exp := slices.Clone(in.Tables), slices.Clone(want.Tables)
	slices.SortFunc(got, byID)
	slices.SortFunc(exp, byID)
	if in.FormatVersion != want.FormatVersion || in.Generation != want.Generation || in.NextTableID != want.NextTableID ||
		in.FlushedThrough != want.FlushedThrough || !slices.Equal(got, exp) {
		return fmt.Errorf("inspect manifest prikazuje %+v, MANIFEST.json je %+v", *in, *want)
	}
	return nil
}

// checkWALInspection requires one VALID segment per WAL file of d, with
// its size, valid to its end: the final stop interrupts no mutation, so
// there is no torn tail to tolerate.
func checkWALInspection(w *walInspect, d *dirState) error {
	files := d.walSegments()
	got := make([]int64, 0, len(w.Segments))
	for _, s := range w.Segments {
		got = append(got, s.SegmentID)
		f, ok := files[s.SegmentID]
		switch {
		case !ok:
			return fmt.Errorf("inspect wal: segment %d nema fajl u wal/", s.SegmentID)
		case s.Status != "VALID":
			return fmt.Errorf("inspect wal: segment %d je %s, očekivano VALID", s.SegmentID, s.Status)
		case s.FileSize != f.Size || s.ValidEnd != f.Size:
			return fmt.Errorf("inspect wal: segment %d fileSize %d, validEnd %d, fajl %d B", s.SegmentID, s.FileSize, s.ValidEnd, f.Size)
		}
	}
	slices.Sort(got)
	if want := sortedIDs(files); !slices.Equal(got, want) {
		return fmt.Errorf("inspect wal prikazuje segmente %v, wal/ ima %v", got, want)
	}
	return nil
}

// checkSSTInspection requires "inspect sstable id" to be VALID for that
// table with the size of its file in d.
func checkSSTInspection(in *sstInspection, id int64, d *dirState) error {
	f, ok := d.Files[sstRel(id)]
	switch {
	case !ok:
		return fmt.Errorf("inspect sstable %d: fajla nema", id)
	case in.Status != "VALID":
		return fmt.Errorf("inspect sstable %d: %s, očekivano VALID", id, in.Status)
	case in.TableID != id:
		return fmt.Errorf("inspect sstable %d prikazuje tableId %d", id, in.TableID)
	case in.FileSize != f.Size:
		return fmt.Errorf("inspect sstable %d: fileSize %d, fajl %d B", id, in.FileSize, f.Size)
	}
	return nil
}

// --- run ---

// mdl001RestartRecord is one restart in the report.
type mdl001RestartRecord struct {
	Index                     int        `json:"index"`
	Boundary                  int        `json:"boundary"`
	Exit                      string     `json:"exit"`
	PreNextSequence           *int64     `json:"preNextSequence"`
	PreManifestGeneration     *int64     `json:"preManifestGeneration"`
	StoppedManifestGeneration int64      `json:"stoppedManifestGeneration"`
	OrphanTableIDs            []int64    `json:"orphanTableIds"`
	TempFiles                 []string   `json:"tempFiles"`
	Seen                      mdl001Seen `json:"seenBefore"`
	TableIDFloor              int64      `json:"tableIdFloor"` // every table published after this restart is above it
	ReadyMs                   int64      `json:"readyMs"`
	ResetEpoch                int64      `json:"resetEpoch"`
	NextSequence              int64      `json:"nextSequence"`
	ActiveWalSegmentID        int64      `json:"activeWalSegmentId"`
	NextTableID               int64      `json:"nextTableId"`
	ManifestGeneration        int64      `json:"manifestGeneration"`
	IdleManifestGeneration    int64      `json:"idleManifestGeneration"`
	Gets                      int        `json:"gets"`
	Scans                     int        `json:"scans"`
	DurationMs                int64      `json:"durationMs"`
}

// mdl001InspectRecord is one final inspector run.
type mdl001InspectRecord struct {
	Kind     string `json:"kind"`
	Target   string `json:"target,omitempty"`
	ExitCode int    `json:"exitCode"`
	Status   string `json:"status"`
}

// kill stops the node with SIGKILL, never an orderly stop (CLAUDE.md
// §10-K2), and requires the harness's kill to have ended it.
func (r *mdl001Run) kill() error {
	if err := r.node.Kill(); err != nil {
		return err
	}
	exit, err := harness.WaitExit(r.ctx, r.node)
	if err != nil {
		return err
	}
	if exit.Kind != harness.ExitKindKilled {
		return &harness.UnexpectedExitError{Exit: exit, Want: harness.ExitKindKilled}
	}
	return nil
}

// restart is one planned restart between operations: SIGKILL, a new
// process over the same directory, READY within mdlReadyWait, the
// physical oracle, and every key and scan compared with the model (spec
// §29.6 "posle svakog restarta").
func (r *mdl001Run) restart(boundary int) error {
	began := time.Now()
	rec := mdl001RestartRecord{Index: len(r.rep.Restarts), Boundary: boundary}
	phase := fmt.Sprintf("restart-%02d", rec.Index)
	r.env.Phase(phase)
	r.where = fmt.Sprintf("restart %d (granica %d)", rec.Index, boundary)
	pre, err := r.readStatus("pre SIGKILL-a")
	if err != nil {
		return r.fail(phase, nil, "status pre restarta: %v", err)
	}
	rec.PreNextSequence = pre.NextSequence
	if pre.Manifest != nil {
		g := pre.Manifest.ManifestGeneration
		rec.PreManifestGeneration = &g
	}
	if err := r.kill(); err != nil {
		return r.fail(phase+"/kill", nil, "SIGKILL: %v", err)
	}
	rec.Exit = harness.ExitKindKilled
	stopped, err := readDirState(r.node.DataDir(), false)
	if err != nil {
		return r.fail(phase+"/stopped", nil, "%v", err)
	}
	if rec.OrphanTableIDs, rec.TempFiles, err = checkStoppedDir(stopped, r.seen); err != nil {
		return r.fail(phase+"/stopped", nil, "%v", err)
	}
	rec.StoppedManifestGeneration = stopped.Manifest.Generation
	// Tables published after the last status and before the kill are new
	// to the run: they are bounded by the floor of the previous restart.
	if err := newTablesAbove(r.knownTables, r.tableFloor, stopped.Manifest.tableIDs()); err != nil {
		return r.fail(phase+"/stopped", nil, "zaustavljen manifest: %v", err)
	}
	r.seen.addDir(stopped)
	r.tableFloor = max(r.seen.TableID, r.seen.ReservedTableID)
	rec.Seen, rec.TableIDFloor = r.seen, r.tableFloor

	r.env.Phase(phase + "/ready")
	readyFrom := time.Now()
	if err := r.startReady(); err != nil {
		return r.fail(phase+"/ready", nil, "restart ne dostiže READY za %s: %v", mdlReadyWait, err)
	}
	rec.ReadyMs = time.Since(readyFrom).Milliseconds()
	st, _, err := r.cl.StorageStatus(r.ctx)
	if err != nil {
		return r.fail(phase+"/ids", nil, "status posle READY: %v", err)
	}
	if err := checkRestartIDs(r.seen, st); err != nil {
		r.lastStatus, r.lastStatusAt = st, r.where+": prvi status posle READY"
		return r.fail(phase+"/ids", nil, "%v", err)
	}
	if st.Stats == nil {
		return r.fail(phase+"/ids", nil, "status posle READY bez brojača")
	}
	// A new process counts from its own start: its resetEpoch becomes the
	// measured interval, and the automatic compactions counted so far are
	// kept apart from what this process will count.
	r.epoch, r.autoBase, r.manualCompactions = st.Stats.ResetEpoch, r.rep.AutoCompaction.Published, 0
	rec.ResetEpoch, rec.NextSequence = r.epoch, *st.NextSequence
	rec.ActiveWalSegmentID, rec.NextTableID = st.ActiveMemtable.WalSegmentID, st.Manifest.NextTableID
	rec.ManifestGeneration = st.Manifest.ManifestGeneration
	r.env.RecordID("activeWalSegmentId", strconv.FormatInt(rec.ActiveWalSegmentID, 10))
	r.env.RecordID("nextSequence", strconv.FormatInt(rec.NextSequence, 10))
	r.observe(st, r.where+": prvi status posle READY")

	r.env.Phase(phase + "/files")
	idle, err := r.waitIdle("posle restarta")
	if err != nil {
		return r.fail(phase+"/files", nil, "održavanje se posle restarta ne vraća u mirovanje: %v", err)
	}
	if idle.Maintenance.Phase != "IDLE" {
		return r.fail(phase+"/files", nil, "maintenance.phase %s u mirovanju posle restarta, očekivano IDLE", idle.Maintenance.Phase)
	}
	running, err := readDirState(r.node.DataDir(), true)
	if err != nil {
		return r.fail(phase+"/files", nil, "%v", err)
	}
	if err := checkRecoveredDir(stopped, running, idle); err != nil {
		return r.fail(phase+"/files", nil, "%v", err)
	}
	rec.IdleManifestGeneration = running.Manifest.Generation

	if rec.Gets, rec.Scans, err = r.readAll(phase); err != nil {
		return err
	}
	rec.DurationMs = time.Since(began).Milliseconds()
	r.rep.Restarts = append(r.rep.Restarts, rec)
	r.rep.Counters.Restarts++
	r.env.OraclePassed(fmt.Sprintf("MDL-001: restart %d na granici %d: READY za %d ms, ID-jevi novi, manifest validan, orphan/tmp nisu merodavni, mirovanje, %d GET i %d SCAN jednaki modelu",
		rec.Index, boundary, rec.ReadyMs, rec.Gets, rec.Scans))
	return nil
}

// readAll compares GET of every key of the space and the scans by parts
// and over the whole range with the model.
func (r *mdl001Run) readAll(phase string) (gets, scans int, err error) {
	for _, k := range r.keys {
		d := mdl001OpDesc{Index: -1, Kind: "GET", Key: k}
		res := r.call(d, harness.GetRequest(k))
		gets++
		if err := checkGetResult(res, r.m, k); err != nil {
			return gets, scans, r.failCall(phase+"/get", d, res, err)
		}
	}
	ranges := append(scanParts(r.keys, mdl001ScanPart), [2]string{r.keys[0], model.ScanCeiling})
	for _, p := range ranges {
		d := mdl001OpDesc{Index: -1, Kind: "SCAN", Start: p[0], End: p[1], Limit: model.MaxScanLimit}
		res := r.call(d, harness.ScanRequest(d.Start, d.End, d.Limit))
		scans++
		if err := checkScanResult(res, r.m, d.Start, d.End, d.Limit); err != nil {
			return gets, scans, r.failCall(phase+"/scan", d, res, err)
		}
	}
	return gets, scans, nil
}

// finalInspect stops the node and runs the offline inspectors over the
// stopped directory: inspect manifest, inspect wal and inspect sstable for
// every table of the manifest must all report valid files (spec §25,
// §29.6 "završni offline inspector-i").
func (r *mdl001Run) finalInspect() error {
	const phase = "final-inspect"
	r.env.Phase(phase)
	r.where = "završni inspect"
	if _, err := r.readStatus("pre zaustavljanja"); err != nil {
		return r.fail(phase, nil, "status: %v", err)
	}
	if err := r.kill(); err != nil {
		return r.fail(phase, nil, "SIGKILL: %v", err)
	}
	d, err := readDirState(r.node.DataDir(), false)
	if err != nil {
		return r.fail(phase, nil, "%v", err)
	}
	if err := checkManifestRefs(d); err != nil {
		return r.fail(phase, nil, "%v", err)
	}
	run := func(kind, target string) (harness.InspectResult, error) {
		res, err := r.c.Inspect(r.ctx, r.sub, kind, target)
		rec := mdl001InspectRecord{Kind: kind, Target: target, ExitCode: res.ExitCode}
		var s struct {
			Status string `json:"status"`
		}
		if json.Unmarshal([]byte(res.Stdout), &s) == nil {
			rec.Status = s.Status
		}
		r.rep.Inspect = append(r.rep.Inspect, rec)
		if err == nil && res.ExitCode != 0 {
			err = fmt.Errorf("izlaz %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if err != nil {
			return res, fmt.Errorf("inspect %s %s: %w", kind, target, err)
		}
		return res, nil
	}
	res, err := run("manifest", "")
	if err == nil {
		err = checkInspectManifest(res.Stdout, d)
	}
	if err != nil {
		return r.fail(phase+"/manifest", nil, "%v", err)
	}
	if res, err = run("wal", ""); err == nil {
		var w walInspect
		if err = json.Unmarshal([]byte(res.Stdout), &w); err == nil {
			err = checkWALInspection(&w, d)
		}
	}
	if err != nil {
		return r.fail(phase+"/wal", nil, "%v", err)
	}
	for _, id := range d.Manifest.tableIDs() {
		target := strconv.FormatInt(id, 10)
		if res, err = run("sstable", target); err == nil {
			var in sstInspection
			if err = json.Unmarshal([]byte(res.Stdout), &in); err == nil {
				err = checkSSTInspection(&in, id, d)
			}
		}
		if err != nil {
			return r.fail(phase+"/sstable-"+target, nil, "%v", err)
		}
	}
	r.env.OraclePassed(fmt.Sprintf("MDL-001: inspect manifest (generacija %d), inspect wal (%d segmenata) i inspect sstable za %d tabela prijavljuju važeće fajlove",
		d.Manifest.Generation, len(d.walSegments()), len(d.Manifest.Tables)))
	return nil
}
