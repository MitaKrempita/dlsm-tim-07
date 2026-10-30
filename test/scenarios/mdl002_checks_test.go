package scenarios

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"dlsm/test/harness"
)

const testManifest = `{"formatVersion":1,"generation":3,"nextTableId":7,"flushedThroughSequence":12,
"sstables":[{"tableId":3,"file":"sst-00000000000000000003.sst"}]}`

// tree writes files under a new directory and returns its listing.
func tree(t *testing.T, files map[string][]byte) *dirState {
	t.Helper()
	dir := t.TempDir()
	for rel, data := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	d, err := readDirState(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func n(size int, b byte) []byte { return bytes.Repeat([]byte{b}, size) }

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

var header = n(walSegmentHeaderBytes, 'h')

func TestReadDirState(t *testing.T) {
	d := tree(t, map[string][]byte{
		pathNodeJSON: []byte(`{"formatVersion":1,"nodeId":"standalone"}`),
		pathManifest: []byte(testManifest),
		walRel(1):    cat(header, n(31, 'a')),
		walRel(2):    header,
		sstRel(3):    n(100, 's'),
		sstRel(5):    n(50, 'o'),
		dirTmp + "/sst-00000000000000000007.sst.tmp":  n(10, 't'),
		dirTmp + "/MANIFEST-00000000000000000004.tmp": []byte("{}"),
		dirTmp + "/wal-00000000000000000009.log.tmp":  header,
		dirWAL + "/not-a-segment":                     n(3, 'x'),
	})
	if d.Manifest == nil || d.Manifest.Generation != 3 || d.Manifest.NextTableID != 7 || !slices.Equal(d.Manifest.tableIDs(), []int64{3}) {
		t.Fatalf("manifest %+v (%v)", d.Manifest, d.ManifestErr)
	}
	if got := sortedIDs(d.walSegments()); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("wal %v", got)
	}
	if got := d.unreferencedTables(); !slices.Equal(got, []int64{5}) {
		t.Fatalf("unreferenced %v", got)
	}
	if !slices.Equal(d.tmpTableIDs(), []int64{7}) || !slices.Equal(d.tmpManifestGenerations(), []int64{4}) {
		t.Fatalf("tmp %v %v", d.tmpTableIDs(), d.tmpManifestGenerations())
	}
	if d.maxWALID() != 9 || d.maxTableID() != 7 || d.walTotal() != 24+31+24 {
		t.Fatalf("max wal %d max table %d total %d", d.maxWALID(), d.maxTableID(), d.walTotal())
	}
	if len(d.tmpFiles()) != 3 {
		t.Fatalf("tmp files %v", d.tmpFiles())
	}
	if d.walSegments()[1].data == nil {
		t.Fatal("WAL bytes not kept")
	}
}

func TestParseManifestNeedsEveryField(t *testing.T) {
	for _, bad := range []string{
		`{"formatVersion":1,"generation":0,"nextTableId":1,"flushedThroughSequence":0}`,
		`{"formatVersion":1,"generation":0,"nextTableId":1,"sstables":[]}`,
		`{"formatVersion":1,"generation":0,"nextTableId":1,"flushedThroughSequence":0,"sstables":[{"file":"x"}]}`,
		`{"formatVersion":1,`,
	} {
		if _, err := parseManifest([]byte(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	m, err := parseManifest([]byte(`{"formatVersion":1,"generation":0,"nextTableId":1,"flushedThroughSequence":0,"sstables":[]}`))
	if err != nil || m.Tables == nil || len(m.Tables) != 0 {
		t.Fatalf("%+v %v", m, err)
	}
}

func TestWALChecks(t *testing.T) {
	frame := n(35, 'f')
	l0 := tree(t, map[string][]byte{walRel(4): cat(header, n(31, 'a'))})
	f1 := tree(t, map[string][]byte{walRel(4): cat(header, n(31, 'a'), frame), walRel(5): header})
	cc := &cycleCtx{l0: l0, f1: f1, targetBytes: 35}
	for _, name := range []string{chkWALAppendOnly, chkWALBytes, chkInputsRetained} {
		if err := checkFuncs[name](cc); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	cc.targetBytes = 0 // a crash before the append left 35 bytes
	if err := checkFuncs[chkWALBytes](cc); err == nil {
		t.Fatal("extra target bytes accepted")
	}
	cc.targetBytes, cc.confFrames = 20, 15 // confirmed frames count too
	if err := checkFuncs[chkWALBytes](cc); err != nil {
		t.Fatal(err)
	}

	changed := tree(t, map[string][]byte{walRel(4): cat(header, n(30, 'a'), []byte("b"), frame)})
	if err := checkFuncs[chkWALAppendOnly](&cycleCtx{l0: l0, f1: changed}); err == nil {
		t.Fatal("rewritten WAL bytes accepted")
	}
	older := tree(t, map[string][]byte{walRel(4): cat(header, n(31, 'a')), walRel(3): header})
	if err := checkFuncs[chkWALAppendOnly](&cycleCtx{l0: l0, f1: older}); err == nil {
		t.Fatal("new segment with an old ID accepted")
	}
	gone := tree(t, map[string][]byte{walRel(5): header})
	if err := checkFuncs[chkInputsRetained](&cycleCtx{l0: l0, f1: gone}); err == nil {
		t.Fatal("deleted WAL accepted")
	}
	if err := checkFuncs[chkRotationNewSegment](cc); err != nil {
		t.Fatal(err)
	}
}

func TestManifestChecks(t *testing.T) {
	m := func(gen, flushed int, tables ...int) []byte {
		var parts []string
		for _, id := range tables {
			parts = append(parts, `{"tableId":`+itoa(id)+`,"file":"sst-`+pad(id)+`.sst"}`)
		}
		return []byte(`{"formatVersion":1,"generation":` + itoa(gen) + `,"nextTableId":20,"flushedThroughSequence":` +
			itoa(flushed) + `,"sstables":[` + strings.Join(parts, ",") + `]}`)
	}
	l0 := tree(t, map[string][]byte{pathManifest: m(3, 10, 1, 2), sstRel(1): n(1, 1), sstRel(2): n(1, 2)})
	flushed := tree(t, map[string][]byte{pathManifest: m(4, 15, 1, 2, 9), sstRel(1): n(1, 1), sstRel(2): n(1, 2), sstRel(9): n(1, 9)})
	compacted := tree(t, map[string][]byte{pathManifest: m(4, 10, 9), sstRel(1): n(1, 1), sstRel(2): n(1, 2), sstRel(9): n(1, 9)})
	same := tree(t, map[string][]byte{pathManifest: m(3, 10, 1, 2), sstRel(1): n(1, 1), sstRel(2): n(1, 2), sstRel(9): n(1, 9)})

	ok := func(name string, f1 *dirState) {
		t.Helper()
		if err := checkFuncs[name](&cycleCtx{l0: l0, f1: f1}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	bad := func(name string, f1 *dirState) {
		t.Helper()
		if err := checkFuncs[name](&cycleCtx{l0: l0, f1: f1}); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	ok(chkManifestNewFlush, flushed)
	bad(chkManifestNewFlush, compacted)
	ok(chkManifestNewCompaction, compacted)
	bad(chkManifestNewCompaction, flushed)
	ok(chkManifestOld, same)
	bad(chkManifestOld, flushed)
	ok(chkManifestOldOrNew, flushed)
	ok(chkManifestOldOrNew, same)
	ok(chkOrphanSSTablePresent, same)
	bad(chkOrphanSSTablePresent, flushed)
	ok(chkOrphanSSTablePresent, compacted) // inputs 1 and 2 are now orphans
}

func itoa(i int) string { return strconv.Itoa(i) }

func pad(i int) string { return fmt.Sprintf("%020d", i) }

func TestRecoveryChecks(t *testing.T) {
	last := tree(t, map[string][]byte{
		pathManifest: []byte(testManifest), sstRel(3): n(1, 3), sstRel(5): n(1, 5),
		dirTmp + "/sst-00000000000000000007.sst.tmp": n(1, 7),
		walRel(8): header,
	})
	after := tree(t, map[string][]byte{pathManifest: []byte(testManifest), sstRel(3): n(1, 3)})
	s1 := &harness.StorageStatus{
		NextSequence:   harness.Int64(13),
		ActiveMemtable: &harness.MemtableStatus{WalSegmentID: 9},
		Manifest:       &harness.ManifestStatus{ManifestGeneration: 3, NextTableID: 8, FlushedThroughSequence: 12},
		SSTables:       []harness.SSTableStatus{{TableID: 3}},
		Stats:          &harness.Stats{OrphanFilesRemoved: 1, TemporaryFilesRemoved: 1},
	}
	cc := &cycleCtx{f1: last, after: after, s1: s1,
		s0: &harness.StorageStatus{NextSequence: harness.Int64(10)}, confirmed: 2, applied: true}
	for _, name := range commonRecoveryChecks {
		if err := checkFuncs[name](cc); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	cc.applied = false
	if err := checkFuncs[chkNextSequence](cc); err == nil {
		t.Error("nextSequence one above the durable state accepted")
	}
	cc.appliedUnknown = true
	if err := checkFuncs[chkNextSequence](cc); err != nil {
		t.Errorf("unobservable target: %v", err)
	}

	s1.Stats.OrphanFilesRemoved = 0
	if err := checkFuncs[chkUnreferencedCleaned](cc); err == nil {
		t.Error("orphan not counted, accepted")
	}
	s1.Stats.OrphanFilesRemoved = 1
	s1.SSTables = append(s1.SSTables, harness.SSTableStatus{TableID: 5})
	if err := checkFuncs[chkUnreferencedCleaned](cc); err == nil {
		t.Error("orphan became live, accepted")
	}
	s1.SSTables = s1.SSTables[:1]
	s1.ActiveMemtable.WalSegmentID = 8
	if err := checkFuncs[chkWALIDFresh](cc); err == nil {
		t.Error("reused WAL segment ID accepted")
	}
	// The status serves the durable manifest's nextTableId 7; the
	// temporary output 7 is above it only for recovery's allocator (§18.3).
	s1.Manifest.NextTableID = 7
	cc.liveTables, cc.tableIDFloor = map[int64]bool{3: true}, 3
	if err := checkFuncs[chkTableIDFresh](cc); err != nil {
		t.Errorf("nextTableId of the durable manifest: %v", err)
	}
	s1.Manifest.NextTableID = 6
	if err := checkFuncs[chkTableIDFresh](cc); err == nil {
		t.Error("nextTableId below the stopped manifest's accepted")
	}
	s1.Manifest.NextTableID = 3
	cc.last().Manifest.NextTableID = 3
	if err := checkFuncs[chkTableIDFresh](cc); err == nil {
		t.Error("nextTableId at a published table accepted")
	}
	s1.Manifest.NextTableID, cc.last().Manifest.NextTableID = 7, 7
	cc.tableIDFloor = 5 // the previous recovery's floor
	if err := checkFuncs[chkTableIDFresh](cc); err == nil {
		t.Error("a table of the crashed process at the previous floor accepted")
	}
	cc.liveTables[5], cc.liveTables[7] = true, true
	if err := checkFuncs[chkTableIDFresh](cc); err != nil {
		t.Errorf("tables live after the previous recovery: %v", err)
	}
	// The recovered process: above the stopped directory's tmp/ 7.
	running := cc.after
	cc.after = tree(t, map[string][]byte{pathManifest: []byte(testManifest), sstRel(3): n(1, 3), sstRel(7): n(1, 7)})
	if err := checkFuncs[chkTableIDFresh](cc); err == nil {
		t.Error("a table of the recovered process at a temporary output's ID accepted")
	}
	cc.after = tree(t, map[string][]byte{pathManifest: []byte(testManifest), sstRel(3): n(1, 3), sstRel(8): n(1, 8)})
	if err := checkFuncs[chkTableIDFresh](cc); err != nil {
		t.Errorf("a table of the recovered process above the stopped directory: %v", err)
	}
	cc.after = running
	s1.Stats.WalAppendAttempts = 1
	if err := checkFuncs[chkNoRecoveryAppend](cc); err == nil {
		t.Error("an append during recovery accepted")
	}
}

func TestRepeatedRecoveryChecks(t *testing.T) {
	torn := cat(header, n(31, 'a'), n(5, 'p'))
	whole := cat(header, n(31, 'a'))
	l0 := tree(t, map[string][]byte{walRel(1): whole, pathManifest: []byte(testManifest)})
	f1 := tree(t, map[string][]byte{walRel(1): torn, pathManifest: []byte(testManifest)})
	cut := tree(t, map[string][]byte{walRel(1): whole, pathManifest: []byte(testManifest)})
	again := tree(t, map[string][]byte{walRel(1): whole, walRel(2): header, pathManifest: []byte(testManifest)})
	cc := &cycleCtx{l0: l0, f1: f1, repeats: []*dirState{cut, again}}
	for _, name := range []string{chkTailTruncatedExactly, chkRecoveryWALNoAppend, chkRecoveryManifestUnchanged} {
		if err := checkFuncs[name](cc); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := checkFuncs[chkRecoveryFilesUnchanged](cc); err == nil {
		t.Error("files changed by recovery accepted as unchanged")
	}
	cutMore := tree(t, map[string][]byte{walRel(1): cat(header, n(10, 'a')), pathManifest: []byte(testManifest)})
	if err := checkFuncs[chkRecoveryWALNoAppend](&cycleCtx{f1: f1, repeats: []*dirState{cut, cutMore}}); err == nil {
		t.Error("a second cut of a complete frame accepted")
	}
	if err := checkFuncs[chkTailTruncatedExactly](&cycleCtx{l0: l0, f1: f1, repeats: []*dirState{cutMore}}); err == nil {
		t.Error("a cut past the target frame accepted")
	}
	appended := tree(t, map[string][]byte{walRel(1): whole, walRel(2): cat(header, n(31, 'r')), pathManifest: []byte(testManifest)})
	if err := checkFuncs[chkRecoveryWALNoAppend](&cycleCtx{f1: cut, repeats: []*dirState{appended}}); err == nil {
		t.Error("frames appended by recovery accepted")
	}
	if err := checkFuncs[chkRecoveryNeverReady](&cycleCtx{neverReady: []error{nil, os.ErrInvalid}}); err == nil {
		t.Error("readiness during an interrupted start accepted")
	}
}

func TestSameFiles(t *testing.T) {
	a := tree(t, map[string][]byte{"node.json": []byte("1"), "x": []byte("2")})
	b := tree(t, map[string][]byte{"node.json": []byte("1"), "x": []byte("2")})
	if err := sameFiles(a, b); err != nil {
		t.Fatal(err)
	}
	c := tree(t, map[string][]byte{"node.json": []byte("1"), "y": []byte("2")})
	err := sameFiles(a, c)
	if err == nil || !strings.Contains(err.Error(), "x uklonjen") || !strings.Contains(err.Error(), "y nastao") {
		t.Fatalf("diff %v", err)
	}
}

func TestRetryFreshIDs(t *testing.T) {
	// The failed attempt reserved tableId 7 (nextTableId) and the engine
	// removed its abandoned output at once: nothing with ID 7 is on disk.
	failed := tree(t, map[string][]byte{pathManifest: []byte(testManifest), sstRel(3): n(100, 's')})
	status := func(ids ...int64) *harness.StorageStatus {
		st := &harness.StorageStatus{}
		for _, id := range ids {
			st.SSTables = append(st.SSTables, harness.SSTableStatus{TableID: id})
		}
		return st
	}
	if err := retryFreshIDs(failed, status(3, 7)); err == nil {
		t.Error("retry reused the reserved tableId 7 and passed")
	}
	if err := retryFreshIDs(failed, status(3, 8)); err != nil {
		t.Errorf("fresh tableId 8: %v", err)
	}
	if err := retryFreshIDs(failed, status(3)); err == nil {
		t.Error("retry without a new table passed")
	}
	left := tree(t, map[string][]byte{pathManifest: []byte(testManifest), sstRel(3): n(100, 's'),
		dirTmp + "/sst-00000000000000000009.sst.tmp": n(10, 't')})
	if err := retryFreshIDs(left, status(3, 9)); err == nil {
		t.Error("retry published the abandoned tableId 9 and passed")
	}
}

func TestCorruptionCodesFollowFormat(t *testing.T) {
	// One changed byte of the WAL segment header is always CHECKSUM
	// (FORMAT.md "Zaglavlje segmenta").
	if got := corruptionCodes[corruptWALHeader]; !slices.Equal(got, []string{"CHECKSUM"}) {
		t.Errorf("WAL header categories %v", got)
	}
	for _, c := range []string{corruptWALRecord, corruptWALHeader, corruptManifest, corruptSSTMissing, corruptSSTRegion} {
		if len(corruptionCodes[c]) == 0 {
			t.Errorf("%s accepts any category", c)
		}
	}
}

func TestCheckSSTTruncateTo(t *testing.T) {
	for _, tc := range []struct {
		length int64
		ok     bool
	}{{0, true}, {99, true}, {100, false}, {150, false}, {-1, false}} {
		if err := checkSSTTruncateTo(tc.length, sstRel(3), 100); (err == nil) != tc.ok {
			t.Errorf("length %d: %v", tc.length, err)
		}
	}
}

func TestMaintenanceIdle(t *testing.T) {
	seq := int64(5)
	idle := func() *harness.StorageStatus {
		return &harness.StorageStatus{
			Lifecycle:      harness.LifecycleReady,
			Maintenance:    &harness.MaintenanceStatus{Operation: "NONE", Phase: "IDLE"},
			Manifest:       &harness.ManifestStatus{SSTableCount: 3},
			ActiveMemtable: &harness.MemtableStatus{},
			NextSequence:   &seq,
		}
	}
	cases := []struct {
		name   string
		mutate func(*harness.StorageStatus)
		want   bool
	}{
		{"idle", func(*harness.StorageStatus) {}, true},
		{"automatic compaction queued", func(st *harness.StorageStatus) { st.Maintenance.AutoCompactionQueued = true }, false},
		{"four tables", func(st *harness.StorageStatus) { st.Manifest.SSTableCount = 4 }, false},
		{"operation running", func(st *harness.StorageStatus) { st.Maintenance.Operation = "COMPACTION" }, false},
		{"immutable memtable", func(st *harness.StorageStatus) { st.ImmutableMemtable = &harness.ImmutableMemtableStatus{} }, false},
		{"not ready", func(st *harness.StorageStatus) { st.Lifecycle = harness.LifecycleRecovering }, false},
		{"no maintenance object", func(st *harness.StorageStatus) { st.Maintenance = nil }, false},
	}
	for _, c := range cases {
		st := idle()
		c.mutate(st)
		got, state := maintenanceIdle(st)
		if got != c.want {
			t.Errorf("%s: idle = %v, want %v (%s)", c.name, got, c.want, state)
		}
	}
	queued := idle()
	queued.Maintenance.AutoCompactionQueued = true
	if _, state := maintenanceIdle(queued); !strings.Contains(state, "autoCompactionQueued=true") {
		t.Errorf("wait log hides the queued compaction: %q", state)
	}
}

// Every damage and every startup guard over a clone requires a named
// category; an empty list would accept no FAILED at all.
func TestEveryCloneFailureHasCategories(t *testing.T) {
	for _, kind := range corruptionKinds {
		if len(corruptionCodes[kind]) == 0 {
			t.Errorf("corruption %s: no categories", kind)
		}
	}
	for _, kind := range guardKinds {
		if kind == guardDirsOnly || kind == guardSecondProcess {
			continue // initializes, or fails on LOCK without a status
		}
		if len(guardCodes[kind]) == 0 {
			t.Errorf("guard %s: no categories", kind)
		}
	}
	for kind, want := range map[string]string{guardNoNodeJSON: "LAYOUT_INCOMPLETE", guardBadNodeJSON: "NODE_IDENTITY",
		guardOtherNodeID: "NODE_IDENTITY", guardNoManifest: "LAYOUT_INCOMPLETE"} {
		if !slices.Equal(guardCodes[kind], []string{want}) {
			t.Errorf("guard %s: categories %v, want [%s] (DESIGN.md)", kind, guardCodes[kind], want)
		}
	}
}
