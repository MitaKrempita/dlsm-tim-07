// Owner: Boki.
//
// init_test.go checks first initialization and startup protection (spec
// §14, §14.1, §14.2, §21.1 steps 1-3, §21.4): LOCK, the classification of
// the volume before any change, the five steps of a new database, the
// three allowed partial states and the FAILED categories of every other
// state (DESIGN.md, "Oporavak i politika oštećenja"). Every case runs on
// its own temporary directory. File system results count only in the Linux
// container (CLAUDE.md §10-A19).

package engine

import (
	"bytes"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"dlsm/internal/manifest"
	"dlsm/internal/wal"
)

const (
	wantNodeJSON        = `{"formatVersion":1,"nodeId":"standalone"}`
	wantInitialManifest = `{"formatVersion":1,"generation":0,"nextTableId":1,"flushedThroughSequence":0,"sstables":[]}`
	// tableManifest references one table; Decode checks only its structure.
	tableManifest = `{"formatVersion":1,"generation":1,"nextTableId":2,"flushedThroughSequence":3,"sstables":[` +
		`{"tableId":1,"file":"sst-00000000000000000001.sst","minKey":"a","maxKey":"b","minSequence":1,"maxSequence":3,"entryCount":2,"sizeBytes":10}]}`
)

var tempManifest0 = "lsm/tmp/" + manifest.TempManifestFileName(0)

// volume builds one prepared state under root. Every non-empty volume has
// LOCK, as after any earlier start, so "unchanged" covers LOCK too.
type volume struct {
	dirs  []string          // relative, created in order
	files map[string]string // relative path -> content
}

func (v volume) build(t *testing.T, root string) {
	t.Helper()
	mustMkdir(t, root)
	writeFile(t, root, "LOCK", "")
	for _, d := range v.dirs {
		mustMkdir(t, filepath.Join(root, filepath.FromSlash(d)))
	}
	for rel, content := range v.files {
		writeFile(t, root, rel, content)
	}
}

func mustMkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.Mkdir(path, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		t.Fatal(err)
	}
}

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(rel)), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

var allDirs = []string{"lsm", "lsm/wal", "lsm/sst", "lsm/tmp"}

func files(kv ...string) map[string]string {
	m := make(map[string]string, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return m
}

// treeSnapshot maps every path under root to "dir" or "file:<bytes>".
func treeSnapshot(t *testing.T, root string) map[string]string {
	t.Helper()
	tree := map[string]string{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == root {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		switch {
		case d.IsDir():
			tree[rel] = "dir"
		case d.Type().IsRegular():
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			tree[rel] = "file:" + string(b)
		default:
			tree[rel] = "other"
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return tree
}

// freshTree is the exact final layout of §14 after first initialization
// with active segment walSegmentID.
func freshTree(walSegmentID int64) map[string]string {
	return map[string]string{
		"LOCK":              "file:",
		"node.json":         "file:" + wantNodeJSON,
		"lsm":               "dir",
		"lsm/MANIFEST.json": "file:" + wantInitialManifest,
		"lsm/wal":           "dir",
		"lsm/wal/" + wal.SegmentFileName(walSegmentID): "file:" + string(wal.EncodeHeader(walSegmentID)),
		"lsm/sst": "dir",
		"lsm/tmp": "dir",
	}
}

func newInitEngine(t *testing.T, dataDir string, logBuf *bytes.Buffer) *Engine {
	t.Helper()
	cfg := testConfig(t)
	cfg.DataDir = dataDir
	if logBuf != nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(logBuf, nil))
	}
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// assertInitialized checks the files and the engine after steps 1-5:
// §14.2 initial values, one ACTIVE segment, lifecycle still RECOVERING
// (READY is Recover's step 15).
func assertInitialized(t *testing.T, e *Engine, walSegmentID, nextTableID int64) {
	t.Helper()
	if got, want := treeSnapshot(t, e.cfg.DataDir), freshTree(walSegmentID); !reflect.DeepEqual(got, want) {
		t.Fatalf("layout:\n got %v\nwant %v", got, want)
	}
	st := e.Status()
	if st.Lifecycle != LifecycleRecovering || st.EngineMode != EngineModeRecovering || st.LastFatalError != nil {
		t.Errorf("state = %s/%s %v, want RECOVERING without fatal error", st.Lifecycle, st.EngineMode, st.LastFatalError)
	}
	if st.NextSequence == nil || *st.NextSequence != 1 {
		t.Errorf("nextSequence = %v, want 1", st.NextSequence)
	}
	am := st.ActiveMemtable
	if am.MemtableGeneration != 1 || am.EntryCount != 0 || am.LogicalBytes != 0 || am.MinSequence != nil || am.MaxSequence != nil || am.WalSegmentID != walSegmentID {
		t.Errorf("activeMemtable = %+v, want empty generation 1 on segment %d", am, walSegmentID)
	}
	if st.ImmutableMemtable != nil {
		t.Errorf("immutableMemtable = %+v, want null", st.ImmutableMemtable)
	}
	wantSegs := []WALSegmentStatus{{WalSegmentID: walSegmentID, Role: WALRoleActive, SizeBytes: wal.HeaderSize}}
	if !reflect.DeepEqual(st.WALSegments, wantSegs) {
		t.Errorf("walSegments = %+v, want %+v", st.WALSegments, wantSegs)
	}
	if want := (ManifestStatus{NextTableID: 1}); st.Manifest != want {
		t.Errorf("manifest = %+v, want %+v", st.Manifest, want)
	}
	if len(st.SSTables) != 0 || st.LastAcceptedSequence != 0 || st.LastDurableSequence != 0 {
		t.Errorf("sstables %v, sequences %d/%d, want none and 0/0", st.SSTables, st.LastAcceptedSequence, st.LastDurableSequence)
	}
	if e.nextWALSegmentID != walSegmentID+1 {
		t.Errorf("nextWALSegmentID = %d, want %d", e.nextWALSegmentID, walSegmentID+1)
	}
	if e.allocator == nil || e.allocator.Next() != nextTableID {
		t.Errorf("allocator = %v, want next tableId %d", e.allocator, nextTableID)
	}
	if e.lockFile == nil {
		t.Error("LOCK is not held")
	}
}

func TestInitNewVolume(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, root string)
	}{
		{"data directory missing", func(*testing.T, string) {}},
		{"empty data directory", func(t *testing.T, root string) { mustMkdir(t, root) }},
		{"only LOCK", func(t *testing.T, root string) { volume{}.build(t, root) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			tc.setup(t, root)
			e := newInitEngine(t, root, nil)
			class, err := e.initializeVolume(testContext(t))
			if err != nil {
				t.Fatal(err)
			}
			if class.state != volumeNew {
				t.Errorf("state = %v, want %v", class.state, volumeNew)
			}
			assertInitialized(t, e, 1, 1)
			if n := e.cfg.Stats.Snapshot().TemporaryFilesRemoved; n != 0 {
				t.Errorf("temporaryFilesRemoved = %d, want 0", n)
			}
		})
	}
}

func TestInitResumesAllowedPartialStates(t *testing.T) {
	nodeAndDirs := func(extra ...string) volume {
		return volume{dirs: allDirs, files: files(append([]string{"node.json", wantNodeJSON}, extra...)...)}
	}
	for _, tc := range []struct {
		name         string
		v            volume
		want         volumeState
		walSegmentID int64
		nextTableID  int64
		removed      int64
	}{
		{"(a) lsm only", volume{dirs: []string{"lsm"}}, volumePartialDirs, 1, 1, 0},
		{"(a) lsm and wal", volume{dirs: []string{"lsm", "lsm/wal"}}, volumePartialDirs, 1, 1, 0},
		{"(a) all directories", volume{dirs: allDirs}, volumePartialDirs, 1, 1, 0},
		{"(a) leftover node.json.tmp", volume{dirs: allDirs, files: files("lsm/tmp/node.json.tmp", "{")}, volumePartialDirs, 1, 1, 1},
		{"(b) node.json, no manifest", nodeAndDirs(), volumePartialIdentity, 1, 1, 0},
		{"(b) leftover temporary metadata", nodeAndDirs(tempManifest0, `{"formatVersion":1`, "lsm/tmp/node.json.tmp", "x"), volumePartialIdentity, 1, 1, 2},
		{"(c) empty manifest, no WAL", nodeAndDirs("lsm/MANIFEST.json", wantInitialManifest), volumePartialManifest, 1, 1, 0},
		{"(c) leftover temporary segment", nodeAndDirs("lsm/MANIFEST.json", wantInitialManifest,
			"lsm/tmp/"+wal.TempSegmentFileName(1), string(wal.EncodeHeader(1))), volumePartialManifest, 2, 1, 1},
		{"(c) leftover temporary table", nodeAndDirs("lsm/MANIFEST.json", wantInitialManifest,
			"lsm/tmp/"+manifest.TableFileName(5)+".tmp", "partial"), volumePartialManifest, 1, 6, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			tc.v.build(t, root)
			e := newInitEngine(t, root, nil)
			class, err := e.initializeVolume(testContext(t))
			if err != nil {
				t.Fatal(err)
			}
			if class.state != tc.want {
				t.Errorf("state = %v, want %v", class.state, tc.want)
			}
			assertInitialized(t, e, tc.walSegmentID, tc.nextTableID)
			if n := e.cfg.Stats.Snapshot().TemporaryFilesRemoved; n != tc.removed {
				t.Errorf("temporaryFilesRemoved = %d, want %d", n, tc.removed)
			}
		})
	}
}

func TestInitRejectsDisallowedStates(t *testing.T) {
	node := func(content string, extra ...string) volume {
		return volume{dirs: allDirs, files: files(append([]string{"node.json", content}, extra...)...)}
	}
	walFile := "lsm/wal/" + wal.SegmentFileName(1)
	sstFile := "lsm/sst/" + manifest.TableFileName(1)
	for _, tc := range []struct {
		name string
		v    volume
		code string
	}{
		{"manifest without node.json", volume{dirs: allDirs, files: files("lsm/MANIFEST.json", wantInitialManifest)}, CategoryLayoutIncomplete},
		{"WAL without node.json or manifest", volume{dirs: allDirs, files: files(walFile, string(wal.EncodeHeader(1)))}, CategoryLayoutIncomplete},
		{"SSTable without node.json or manifest", volume{dirs: allDirs, files: files(sstFile, "table")}, CategoryLayoutIncomplete},
		{"WAL without manifest", node(wantNodeJSON, walFile, string(wal.EncodeHeader(1))), CategoryLayoutIncomplete},
		{"SSTable without manifest", node(wantNodeJSON, sstFile, "table"), CategoryLayoutIncomplete},
		{"lsm is a file, no node.json", volume{files: files("lsm", "x")}, CategoryLayoutIncomplete},
		{"lsm/sst is a file, no node.json", volume{dirs: []string{"lsm", "lsm/wal"}, files: files("lsm/sst", "x")}, CategoryLayoutIncomplete},
		{"node.json invalid JSON", node("{"), CategoryNodeIdentity},
		{"node.json empty", node(""), CategoryNodeIdentity},
		{"node.json not an object", node("[]"), CategoryNodeIdentity},
		{"node.json null field", node(`{"formatVersion":1,"nodeId":null}`), CategoryNodeIdentity},
		{"node.json missing nodeId", node(`{"formatVersion":1}`), CategoryNodeIdentity},
		{"node.json missing formatVersion", node(`{"nodeId":"standalone"}`), CategoryNodeIdentity},
		{"node.json trailing content", node(wantNodeJSON + `{}`), CategoryNodeIdentity},
		{"node.json wrong type", node(`{"formatVersion":"1","nodeId":"standalone"}`), CategoryNodeIdentity},
		{"node.json case alias", node(`{"formatVersion":1,"NodeId":"standalone"}`), CategoryNodeIdentity},
		{"node.json unsupported version", node(`{"formatVersion":2,"nodeId":"standalone"}`), CategoryNodeIdentity},
		{"node.json other nodeId", node(`{"formatVersion":1,"nodeId":"node-2"}`), CategoryNodeIdentity},
		{"node.json is a directory", volume{dirs: append([]string{"node.json"}, allDirs...)}, CategoryNodeIdentity},
		{"lsm missing after node.json", volume{files: files("node.json", wantNodeJSON)}, CategoryLayoutIncomplete},
		{"lsm/wal missing after node.json", volume{dirs: []string{"lsm", "lsm/sst", "lsm/tmp"}, files: files("node.json", wantNodeJSON)}, CategoryLayoutIncomplete},
		{"lsm/tmp is a file after node.json", volume{dirs: []string{"lsm", "lsm/wal", "lsm/sst"}, files: files("node.json", wantNodeJSON, "lsm/tmp", "x")}, CategoryLayoutIncomplete},
		{"manifest invalid", node(wantNodeJSON, "lsm/MANIFEST.json", "{}"), CategoryManifestInvalid},
		{"manifest is a directory", volume{dirs: append(allDirs, "lsm/MANIFEST.json"), files: files("node.json", wantNodeJSON)}, CategoryManifestInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			tc.v.build(t, root)
			before := treeSnapshot(t, root)
			e := newInitEngine(t, root, nil)
			_, err := e.initializeVolume(testContext(t))
			var fatal *FatalError
			if !errors.As(err, &fatal) || fatal.Code != tc.code {
				t.Fatalf("err = %v, want *FatalError %s", err, tc.code)
			}
			if st := fatalStatus(root, err); st.Code != tc.code || strings.Contains(st.Message, root) || st.Message == "" {
				t.Errorf("lastFatalError = %+v, want code %s and a message without the absolute path", st, tc.code)
			}
			if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
				t.Errorf("volume changed:\nbefore %v\n after %v", before, after)
			}
			if e.view != nil || e.wal != nil || len(e.walSegments) != 0 {
				t.Error("engine state built for a rejected volume")
			}
		})
	}
}

func TestInitLeavesExistingDatabaseToRecovery(t *testing.T) {
	walFile := "lsm/wal/" + wal.SegmentFileName(3)
	for _, tc := range []struct {
		name string
		v    volume
	}{
		{"empty manifest and a final segment", volume{dirs: allDirs, files: files("node.json", wantNodeJSON,
			"lsm/MANIFEST.json", wantInitialManifest, walFile, string(wal.EncodeHeader(3)))}},
		{"manifest with a table", volume{dirs: allDirs, files: files("node.json", wantNodeJSON,
			"lsm/MANIFEST.json", tableManifest, "lsm/sst/"+manifest.TableFileName(1), "table")}},
		{"leftover node.json.tmp is not adopted", volume{dirs: allDirs, files: files("node.json", wantNodeJSON,
			"lsm/MANIFEST.json", tableManifest, "lsm/tmp/node.json.tmp", `{"formatVersion":1,"nodeId":"other"}`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			tc.v.build(t, root)
			before := treeSnapshot(t, root)
			e := newInitEngine(t, root, nil)
			class, err := e.initializeVolume(testContext(t))
			if err != nil {
				t.Fatal(err)
			}
			if class.state != volumeExisting {
				t.Errorf("state = %v, want %v", class.state, volumeExisting)
			}
			want, err := manifest.Decode([]byte(tc.v.files["lsm/MANIFEST.json"]))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(class.manifest, want) {
				t.Errorf("manifest = %+v, want %+v", class.manifest, want)
			}
			if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
				t.Errorf("volume changed:\nbefore %v\n after %v", before, after)
			}
			if e.view != nil || e.wal != nil || e.lockFile == nil {
				t.Error("want LOCK held and no state built: recovery (task 5) continues")
			}
		})
	}
}

// holdLock takes LOCK of root through a separate open file description, as
// a second process would, until the test ends.
func holdLock(t *testing.T, root string) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(root, "LOCK"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
}

func TestInitLockHeld(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    volume
	}{
		{"empty volume", volume{}},
		{"partial directories", volume{dirs: allDirs}},
		{"existing database", volume{dirs: allDirs, files: files("node.json", wantNodeJSON, "lsm/MANIFEST.json", wantInitialManifest,
			"lsm/tmp/node.json.tmp", "x", "lsm/wal/"+wal.SegmentFileName(1), string(wal.EncodeHeader(1)))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			tc.v.build(t, root)
			holdLock(t, root)
			before := treeSnapshot(t, root)
			var logBuf bytes.Buffer
			e := newInitEngine(t, root, &logBuf)
			if _, err := e.initializeVolume(testContext(t)); !errors.Is(err, ErrLockHeld) {
				t.Fatalf("err = %v, want ErrLockHeld", err)
			}
			if after := treeSnapshot(t, root); !reflect.DeepEqual(after, before) {
				t.Errorf("volume changed:\nbefore %v\n after %v", before, after)
			}
			if e.lockFile != nil || e.view != nil || e.wal != nil {
				t.Error("engine kept a lock handle or built state")
			}
			if log := logBuf.String(); !strings.Contains(log, `"msg":"engine.lock.held"`) || !strings.Contains(log, `"path":"LOCK"`) {
				t.Errorf("log = %q, want event engine.lock.held with path LOCK", log)
			}
		})
	}
}

func TestInitHoldsLockUntilClose(t *testing.T) {
	root := filepath.Join(t.TempDir(), "data")
	first := newInitEngine(t, root, nil)
	if _, err := first.initializeVolume(testContext(t)); err != nil {
		t.Fatal(err)
	}
	second := newInitEngine(t, root, nil)
	if _, err := second.initializeVolume(testContext(t)); !errors.Is(err, ErrLockHeld) {
		t.Fatalf("second engine: err = %v, want ErrLockHeld", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	third := newInitEngine(t, root, nil)
	class, err := third.initializeVolume(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	// The segment of the first start is final now; only recovery may
	// classify it (§21.1 step 13), never a new first initialization.
	if class.state != volumeExisting {
		t.Errorf("restart: state = %v, want %v", class.state, volumeExisting)
	}
}

func TestInitLeftoverTempNeverAdopted(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    volume
		want volumeState
	}{
		{"(a) valid node.json.tmp of another node", volume{dirs: allDirs,
			files: files("lsm/tmp/node.json.tmp", `{"formatVersion":1,"nodeId":"other"}`)}, volumePartialDirs},
		{"(b) valid temporary manifest", volume{dirs: allDirs, files: files("node.json", wantNodeJSON,
			tempManifest0, `{"formatVersion":1,"generation":0,"nextTableId":7,"flushedThroughSequence":0,"sstables":[]}`)}, volumePartialIdentity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "data")
			tc.v.build(t, root)
			e := newInitEngine(t, root, nil)
			class, err := e.initializeVolume(testContext(t))
			if err != nil {
				t.Fatal(err)
			}
			if class.state != tc.want {
				t.Errorf("state = %v, want %v", class.state, tc.want)
			}
			// node.json and MANIFEST.json carry §14.2 values, not the leftover.
			assertInitialized(t, e, 1, 1)
		})
	}
}

func TestClassifyVolume(t *testing.T) {
	dir := func(s volumeSnapshot) volumeSnapshot {
		s.lsm, s.wal, s.sst, s.tmp = entryDir, entryDir, entryDir, entryDir
		return s
	}
	withNode := func(s volumeSnapshot, content string) volumeSnapshot {
		s.nodeJSON, s.nodeJSONBytes = entryFile, []byte(content)
		return s
	}
	withManifest := func(s volumeSnapshot, content string) volumeSnapshot {
		s.manifest, s.manifestBytes = entryFile, []byte(content)
		return s
	}
	valid := withNode(dir(volumeSnapshot{}), wantNodeJSON)
	mod := func(s volumeSnapshot, f func(*volumeSnapshot)) volumeSnapshot {
		f(&s)
		return s
	}
	walFile := func(s *volumeSnapshot) { s.walFiles = []string{wal.SegmentFileName(1)} }
	sstFile := func(s *volumeSnapshot) { s.sstFiles = []string{manifest.TableFileName(1)} }
	for _, tc := range []struct {
		name string
		s    volumeSnapshot
		want volumeState
		code string
	}{
		{"nothing", volumeSnapshot{}, volumeNew, ""},
		{"lsm only", volumeSnapshot{lsm: entryDir}, volumePartialDirs, ""},
		{"all directories", dir(volumeSnapshot{}), volumePartialDirs, ""},
		{"wal is a file", volumeSnapshot{lsm: entryDir, wal: entryFile}, 0, CategoryLayoutIncomplete},
		{"manifest without node.json", withManifest(dir(volumeSnapshot{}), wantInitialManifest), 0, CategoryLayoutIncomplete},
		{"segment without node.json", mod(dir(volumeSnapshot{}), walFile), 0, CategoryLayoutIncomplete},
		{"node.json other node", withNode(dir(volumeSnapshot{}), `{"formatVersion":1,"nodeId":"n2"}`), 0, CategoryNodeIdentity},
		{"node.json not regular", mod(dir(volumeSnapshot{}), func(s *volumeSnapshot) { s.nodeJSON = entryOther }), 0, CategoryNodeIdentity},
		{"valid node.json, sst missing", mod(valid, func(s *volumeSnapshot) { s.sst = entryAbsent }), 0, CategoryLayoutIncomplete},
		{"valid node.json", valid, volumePartialIdentity, ""},
		{"table without manifest", mod(valid, sstFile), 0, CategoryLayoutIncomplete},
		{"empty manifest", withManifest(valid, wantInitialManifest), volumePartialManifest, ""},
		{"empty manifest and a segment", mod(withManifest(valid, wantInitialManifest), walFile), volumeExisting, ""},
		{"empty manifest and an orphan table", mod(withManifest(valid, wantInitialManifest), sstFile), volumeExisting, ""},
		{"manifest with a table", withManifest(valid, tableManifest), volumeExisting, ""},
		{"manifest invalid", withManifest(valid, `{"formatVersion":2}`), 0, CategoryManifestInvalid},
		{"manifest not regular", mod(valid, func(s *volumeSnapshot) { s.manifest = entryDir }), 0, CategoryManifestInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			class, err := classifyVolume(tc.s, "standalone")
			if tc.code != "" {
				var fatal *FatalError
				if !errors.As(err, &fatal) || fatal.Code != tc.code {
					t.Fatalf("err = %v, want *FatalError %s", err, tc.code)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if class.state != tc.want {
				t.Errorf("state = %v, want %v", class.state, tc.want)
			}
		})
	}
}

func TestDecodeNodeJSON(t *testing.T) {
	for _, tc := range []struct {
		name    string
		in      string
		ok      bool
		message string
	}{
		{"minimal", wantNodeJSON, true, ""},
		{"whitespace and newline", "{ \"formatVersion\": 1, \"nodeId\": \"standalone\" }\n", true, ""},
		{"unknown field is ignored", `{"formatVersion":1,"nodeId":"standalone","note":"x"}`, true, ""},
		{"invalid JSON", "{", false, "node.json: field $: "},
		{"null nodeId", `{"formatVersion":1,"nodeId":null}`, false, "node.json: field nodeId: missing or null"},
		{"missing formatVersion", `{"nodeId":"standalone"}`, false, "node.json: field formatVersion: missing or null"},
		{"fractional formatVersion", `{"formatVersion":1.5,"nodeId":"standalone"}`, false, "node.json: field formatVersion: "},
		{"unsupported version", `{"formatVersion":3,"nodeId":"standalone"}`, false, "node.json: field formatVersion: unsupported version 3"},
		{"nodeId not a string", `{"formatVersion":1,"nodeId":7}`, false, "node.json: field nodeId: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, err := decodeNodeJSON([]byte(tc.in))
			if tc.ok {
				if err != nil || id.nodeID != "standalone" || id.formatVersion != 1 {
					t.Fatalf("decode = %+v, %v", id, err)
				}
				return
			}
			var fatal *FatalError
			if !errors.As(err, &fatal) || fatal.Code != CategoryNodeIdentity || !strings.HasPrefix(fatal.Message, tc.message) {
				t.Fatalf("err = %v, want NODE_IDENTITY with message prefix %q", err, tc.message)
			}
		})
	}
}
