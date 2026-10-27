package scenarios

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"dlsm/test/harness"
)

func sstName(id int64) string { return fmt.Sprintf("sst-%020d.sst", id) }

// testDir is a stopped directory: manifest generation 4 over tables 3 and
// 6, orphan table 7, a temporary table 9, a temporary manifest and WAL
// segments 2 and 4.
func testDir() *dirState {
	d := &dirState{Files: map[string]fileState{
		pathNodeJSON: {Size: 10, SHA: "n"},
		pathManifest: {Size: 100, SHA: "m"},
		sstRel(3):    {Size: 300, SHA: "s3"},
		sstRel(6):    {Size: 600, SHA: "s6"},
		sstRel(7):    {Size: 700, SHA: "s7"},
		walRel(2):    {Size: 24, SHA: "w2"},
		walRel(4):    {Size: 124, SHA: "w4"},
		dirTmp + "/" + fmt.Sprintf("sst-%020d.sst.tmp", 9):  {Size: 9, SHA: "t9"},
		dirTmp + "/" + fmt.Sprintf("MANIFEST-%020d.tmp", 5): {Size: 5, SHA: "t5"},
	}}
	d.Manifest = &manifestFile{FormatVersion: 1, Generation: 4, NextTableID: 8, FlushedThrough: 20,
		Tables: []manifestTable{{TableID: 3, File: sstName(3)}, {TableID: 6, File: sstName(6)}}}
	return d
}

// testRecovered is the same directory after recovery and one flush:
// orphan and temporary files removed, generation 5 adds table 10.
func testRecovered() (*dirState, *harness.StorageStatus) {
	d := &dirState{Files: map[string]fileState{
		pathNodeJSON: {Size: 10, SHA: "n"},
		pathManifest: {Size: 120, SHA: "m2"},
		sstRel(3):    {Size: 300, SHA: "s3"},
		sstRel(6):    {Size: 600, SHA: "s6"},
		sstRel(10):   {Size: 1000, SHA: "s10"},
		walRel(11):   {Size: 24, SHA: "w11"},
	}}
	d.Manifest = &manifestFile{FormatVersion: 1, Generation: 5, NextTableID: 11, FlushedThrough: 25,
		Tables: []manifestTable{{TableID: 3, File: sstName(3)}, {TableID: 6, File: sstName(6)}, {TableID: 10, File: sstName(10)}}}
	st := &harness.StorageStatus{Lifecycle: harness.LifecycleReady,
		Manifest: &harness.ManifestStatus{ManifestGeneration: 5, NextTableID: 11, FlushedThroughSequence: 25, SSTableCount: 3},
		SSTables: []harness.SSTableStatus{{TableID: 3}, {TableID: 6}, {TableID: 10}}}
	return d, st
}

func TestMDL001SeenTracksLargest(t *testing.T) {
	var s mdl001Seen
	a5, a7, i3 := int64(5), int64(7), int64(3)
	s.addStatus(&harness.StorageStatus{
		NextSequence:      harness.Int64(8),
		ActiveMemtable:    &harness.MemtableStatus{WalSegmentID: 3, MaxSequence: &a7},
		ImmutableMemtable: &harness.ImmutableMemtableStatus{WalSegmentIDs: []int64{2}, MaxSequence: &a5},
		WALSegments:       []harness.WALSegmentStatus{{SegmentID: 2, MaxSequence: &a5}, {SegmentID: 3, MaxSequence: &a7}},
		Manifest:          &harness.ManifestStatus{ManifestGeneration: 6, FlushedThroughSequence: 3, NextTableID: 5},
		SSTables:          []harness.SSTableStatus{{TableID: 4, MaxSequence: i3}},
		Maintenance:       &harness.MaintenanceStatus{InputTableIDs: []int64{4}},
	})
	if want := (mdl001Seen{Sequence: 7, WALSegmentID: 3, TableID: 4, ManifestGeneration: 6}); s != want {
		t.Fatalf("after status: %+v, want %+v", s, want)
	}
	// An immutable MemTable's own WAL IDs and an input table count too.
	s.addStatus(&harness.StorageStatus{
		ImmutableMemtable: &harness.ImmutableMemtableStatus{WalSegmentIDs: []int64{9}},
		Maintenance:       &harness.MaintenanceStatus{InputTableIDs: []int64{12}},
	})
	if s.WALSegmentID != 9 || s.TableID != 12 {
		t.Fatalf("immutable WAL and inputs not seen: %+v", s)
	}
	s.addDir(testDir()) // tables 3 and 6 < 12, WAL 4 < 9, generation 4 < 6
	if s.TableID != 12 || s.ReservedTableID != 9 || s.WALSegmentID != 9 || s.ManifestGeneration != 6 {
		t.Fatalf("a smaller directory lowered a maximum: %+v", s)
	}
	// Published IDs come only from the manifest; orphan 7 and temporary 9
	// are reserved, not published (spec §18: nextTableId covers the IDs
	// reserved before that manifest, not after it).
	var d mdl001Seen
	d.addDir(testDir())
	if want := (mdl001Seen{Sequence: 20, WALSegmentID: 4, TableID: 6, ReservedTableID: 9, ManifestGeneration: 4}); d != want {
		t.Fatalf("from directory: %+v, want %+v (published 6, temporary table 9, flushedThrough 20)", d, want)
	}
	d.addTables(15, 2)
	if d.TableID != 15 {
		t.Fatalf("addTables: %+v", d)
	}
	// A status without optional parts changes nothing.
	before := d
	d.addStatus(&harness.StorageStatus{})
	if d != before {
		t.Fatalf("empty status changed %+v to %+v", before, d)
	}
}

func goodRestartStatus() *harness.StorageStatus {
	return &harness.StorageStatus{
		Lifecycle:      harness.LifecycleReady,
		NextSequence:   harness.Int64(11),
		ActiveMemtable: &harness.MemtableStatus{WalSegmentID: 4},
		WALSegments:    []harness.WALSegmentStatus{{SegmentID: 2, Role: "IMMUTABLE"}, {SegmentID: 4, Role: "ACTIVE"}},
		Manifest:       &harness.ManifestStatus{ManifestGeneration: 6, NextTableID: 6},
	}
}

func TestMDL001CheckRestartIDs(t *testing.T) {
	seen := mdl001Seen{Sequence: 10, WALSegmentID: 3, TableID: 5, ManifestGeneration: 6}
	if err := checkRestartIDs(seen, goodRestartStatus()); err != nil {
		t.Fatalf("good status: %v", err)
	}
	for name, edit := range map[string]func(*harness.StorageStatus){
		"nextSequence reused":   func(s *harness.StorageStatus) { s.NextSequence = harness.Int64(10) },
		"nextSequence null":     func(s *harness.StorageStatus) { s.NextSequence = nil },
		"active WAL reused":     func(s *harness.StorageStatus) { s.ActiveMemtable.WalSegmentID = 3; s.WALSegments[1].SegmentID = 3 },
		"ACTIVE role elsewhere": func(s *harness.StorageStatus) { s.WALSegments[1].SegmentID = 5 },
		"no ACTIVE segment":     func(s *harness.StorageStatus) { s.WALSegments = s.WALSegments[:1] },
		"two ACTIVE segments":   func(s *harness.StorageStatus) { s.WALSegments[0].Role = "ACTIVE" },
		"nextTableId reused":    func(s *harness.StorageStatus) { s.Manifest.NextTableID = 5 },
		"generation backwards":  func(s *harness.StorageStatus) { s.Manifest.ManifestGeneration = 5 },
		"not READY":             func(s *harness.StorageStatus) { s.Lifecycle = harness.LifecycleFailed },
		"no manifest":           func(s *harness.StorageStatus) { s.Manifest = nil },
		"no active MemTable":    func(s *harness.StorageStatus) { s.ActiveMemtable = nil },
	} {
		st := goodRestartStatus()
		edit(st)
		if err := checkRestartIDs(seen, st); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// A SIGKILL during a flush or compaction leaves tmp/sst-9.sst.tmp (and
// orphan 7) under a manifest with nextTableId 8. Recovery moves its
// allocator past 9, but the status serves the durable manifest until the
// next publication: nextTableId 8 is correct there.
func TestMDL001RestartIgnoresReservedTableIDs(t *testing.T) {
	var seen mdl001Seen
	seen.addDir(testDir())
	st := &harness.StorageStatus{
		Lifecycle:      harness.LifecycleReady,
		NextSequence:   harness.Int64(21),
		ActiveMemtable: &harness.MemtableStatus{WalSegmentID: 5},
		WALSegments:    []harness.WALSegmentStatus{{SegmentID: 5, Role: "ACTIVE"}},
		Manifest:       &harness.ManifestStatus{ManifestGeneration: 4, NextTableID: 8},
	}
	if err := checkRestartIDs(seen, st); err != nil {
		t.Fatalf("durable nextTableId 8 over reserved 9: %v", err)
	}
	st.Manifest.NextTableID = 6
	if err := checkRestartIDs(seen, st); err == nil {
		t.Fatal("nextTableId 6 at published table 6: accepted")
	}
}

// After a restart every newly published table must be above every ID seen
// before it, reserved ones included: the IDs never collide (spec §29.6).
func TestMDL001NewTablesAbove(t *testing.T) {
	known := map[int64]bool{3: true, 6: true}
	if err := newTablesAbove(known, 9, []int64{3, 6, 10}); err != nil {
		t.Fatalf("known 3, 6 and new 10 over floor 9: %v", err)
	}
	if !known[10] {
		t.Fatal("new table 10 not remembered")
	}
	if err := newTablesAbove(known, 9, []int64{10}); err != nil {
		t.Fatalf("table 10 seen again: %v", err)
	}
	for _, id := range []int64{9, 7, 1} { // the temporary ID, the orphan, an ID below both
		if err := newTablesAbove(known, 9, []int64{id}); err == nil {
			t.Errorf("new table %d at or below floor 9: accepted", id)
		}
	}
	if err := newTablesAbove(map[int64]bool{}, 0, []int64{1, 2}); err != nil {
		t.Fatalf("first tables without a restart: %v", err)
	}
}

func TestMDL001CheckStoppedDir(t *testing.T) {
	orphans, tmp, err := checkStoppedDir(testDir(), mdl001Seen{ManifestGeneration: 4})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(orphans) != "[7]" {
		t.Errorf("orphans %v, want [7]", orphans)
	}
	wantTmp := []string{fmt.Sprintf("MANIFEST-%020d.tmp", 5), fmt.Sprintf("sst-%020d.sst.tmp", 9)}
	if fmt.Sprint(tmp) != fmt.Sprint(wantTmp) {
		t.Errorf("tmp %v, want %v", tmp, wantTmp)
	}
	for name, c := range map[string]struct {
		edit func(*dirState)
		seen mdl001Seen
	}{
		"manifest unreadable":   {func(d *dirState) { d.Manifest, d.ManifestErr = nil, fmt.Errorf("bad JSON") }, mdl001Seen{}},
		"manifest missing":      {func(d *dirState) { d.Manifest = nil; delete(d.Files, pathManifest) }, mdl001Seen{}},
		"referenced missing":    {func(d *dirState) { delete(d.Files, sstRel(6)) }, mdl001Seen{}},
		"file name of other id": {func(d *dirState) { d.Manifest.Tables[1].File = sstName(7) }, mdl001Seen{}},
		"file with a path":      {func(d *dirState) { d.Manifest.Tables[1].File = "sst/" + sstName(6) }, mdl001Seen{}},
		"duplicate table":       {func(d *dirState) { d.Manifest.Tables = append(d.Manifest.Tables, d.Manifest.Tables[0]) }, mdl001Seen{}},
		"nextTableId too small": {func(d *dirState) { d.Manifest.NextTableID = 6 }, mdl001Seen{}},
		"generation backwards":  {func(d *dirState) {}, mdl001Seen{ManifestGeneration: 5}},
	} {
		d := testDir()
		c.edit(d)
		if _, _, err := checkStoppedDir(d, c.seen); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestMDL001CheckRecoveredDir(t *testing.T) {
	d, st := testRecovered()
	if err := checkRecoveredDir(testDir(), d, st); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*dirState, *harness.StorageStatus){
		"orphan not removed": func(d *dirState, _ *harness.StorageStatus) { d.Files[sstRel(7)] = fileState{Size: 700} },
		"temp table remains": func(d *dirState, _ *harness.StorageStatus) {
			d.Files[dirTmp+"/"+fmt.Sprintf("sst-%020d.sst.tmp", 9)] = fileState{}
		},
		"new temp file": func(d *dirState, _ *harness.StorageStatus) { d.Files[dirTmp+"/x"] = fileState{} },
		"orphan referenced": func(d *dirState, s *harness.StorageStatus) {
			d.Files[sstRel(7)] = fileState{}
			d.Manifest.Tables = append(d.Manifest.Tables, manifestTable{TableID: 7, File: sstName(7)})
			s.SSTables = append(s.SSTables, harness.SSTableStatus{TableID: 7})
		},
		"temp id referenced": func(d *dirState, s *harness.StorageStatus) {
			d.Files[sstRel(9)] = fileState{}
			d.Manifest.Tables = append(d.Manifest.Tables, manifestTable{TableID: 9, File: sstName(9)})
			s.SSTables = append(s.SSTables, harness.SSTableStatus{TableID: 9})
		},
		"status tables differ": func(_ *dirState, s *harness.StorageStatus) { s.SSTables = s.SSTables[:2] },
		"status generation":    func(_ *dirState, s *harness.StorageStatus) { s.Manifest.ManifestGeneration = 6 },
		"generation backwards": func(d *dirState, s *harness.StorageStatus) {
			d.Manifest.Generation = 3
			s.Manifest.ManifestGeneration = 3
		},
		"referenced missing":  func(d *dirState, _ *harness.StorageStatus) { delete(d.Files, sstRel(10)) },
		"manifest unreadable": func(d *dirState, _ *harness.StorageStatus) { d.Manifest, d.ManifestErr = nil, fmt.Errorf("x") },
	} {
		d, st := testRecovered()
		edit(d, st)
		if err := checkRecoveredDir(testDir(), d, st); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestMDL001CheckInspectManifest(t *testing.T) {
	d := testDir()
	out := func(edit func(map[string]any)) string {
		m := map[string]any{"formatVersion": 1, "generation": 4, "nextTableId": 8, "flushedThroughSequence": 20,
			"sstables": []map[string]any{{"tableId": 6, "file": sstName(6)}, {"tableId": 3, "file": sstName(3)}}}
		edit(m)
		b, _ := json.Marshal(m)
		return string(b)
	}
	if err := checkInspectManifest(out(func(map[string]any) {}), d); err != nil {
		t.Fatalf("same manifest in another table order: %v", err)
	}
	for name, edit := range map[string]func(map[string]any){
		"generation":  func(m map[string]any) { m["generation"] = 5 },
		"nextTableId": func(m map[string]any) { m["nextTableId"] = 9 },
		"flushed":     func(m map[string]any) { m["flushedThroughSequence"] = 19 },
		"tables":      func(m map[string]any) { m["sstables"] = []map[string]any{{"tableId": 3, "file": sstName(3)}} },
		"missing":     func(m map[string]any) { delete(m, "sstables") },
	} {
		if err := checkInspectManifest(out(edit), d); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := checkInspectManifest("not json", d); err == nil {
		t.Error("non-JSON accepted")
	}
}

func TestMDL001CheckWALInspection(t *testing.T) {
	d := testDir()
	good := func() *walInspect {
		return &walInspect{Segments: []walInspectSegment{
			{SegmentID: 2, Status: "VALID", FileSize: 24, ValidEnd: 24},
			{SegmentID: 4, Status: "VALID", FileSize: 124, ValidEnd: 124, RecordCount: 2},
		}}
	}
	if err := checkWALInspection(good(), d); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*walInspect){
		"torn tail": func(w *walInspect) { w.Segments[1].Status = "TORN_TAIL" },
		"corrupt":   func(w *walInspect) { w.Segments[0].Status = "CORRUPT" },
		"missing":   func(w *walInspect) { w.Segments = w.Segments[1:] },
		"extra":     func(w *walInspect) { w.Segments = append(w.Segments, walInspectSegment{SegmentID: 5, Status: "VALID"}) },
		"size":      func(w *walInspect) { w.Segments[1].FileSize = 100 },
		"validEnd":  func(w *walInspect) { w.Segments[1].ValidEnd = 100 },
	} {
		w := good()
		edit(w)
		if err := checkWALInspection(w, d); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestMDL001CheckSSTInspection(t *testing.T) {
	d := testDir()
	good := func() *sstInspection { return &sstInspection{TableID: 6, Status: "VALID", FileSize: 600} }
	if err := checkSSTInspection(good(), 6, d); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*sstInspection){
		"corrupt": func(s *sstInspection) { s.Status = "CORRUPT" },
		"id":      func(s *sstInspection) { s.TableID = 3 },
		"size":    func(s *sstInspection) { s.FileSize = 599 },
	} {
		s := good()
		edit(s)
		if err := checkSSTInspection(s, 6, d); err == nil || !strings.Contains(err.Error(), "6") {
			t.Errorf("%s: err %v", name, err)
		}
	}
}
