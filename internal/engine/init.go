// Owner: Boki.
//
// init.go is the start of every Recover: it takes LOCK (§14.1, §21.1 step
// 1), classifies the volume before changing anything and either creates a
// new database in the five steps of §14.2, resumes one of the three
// partial states §14.2 allows, rejects every other state as FAILED, or
// hands an existing database to recovery (task 5). A new database is
// written in this order, each step a durable publication:
//
//  1. lsm/, lsm/wal, lsm/sst, lsm/tmp, one at a time; sync DataDir and lsm/;
//  2. node.json through lsm/tmp/node.json.tmp;
//  3. the empty manifest of generation 0 through lsm/tmp/MANIFEST-<gen>.tmp;
//  4. the first WAL segment (wal.CreateSegment, §16.1);
//  5. an empty active MemTable of generation 1.
//
// The initial manifest is written here with the same four steps as
// manifest.Publish but without the manifest.* failpoints: their effects in
// §26.1 assume maintenance and an old manifest that stays authoritative,
// and at initialization there is neither (DESIGN.md, "Prva
// inicijalizacija").

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"syscall"

	"dlsm/internal/fsio"
	"dlsm/internal/manifest"
	"dlsm/internal/memtable"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
)

const (
	lockFileName     = "LOCK"
	nodeFileName     = "node.json"
	nodeTempFileName = "node.json.tmp"
	manifestFileName = "MANIFEST.json"
	// nodeFormatVersion is the only node.json version (FORMAT.md).
	nodeFormatVersion = 1
)

// volumeState is what classifyVolume found on disk.
type volumeState int

const (
	// volumeNew: no node.json and no lsm/; start at §14.2 step 1.
	volumeNew volumeState = iota + 1
	// volumePartialDirs is §14.2 state (a): directories, no node.json and
	// no metadata or data; start again at step 1.
	volumePartialDirs
	// volumePartialIdentity is state (b): valid node.json and directories,
	// no manifest, no WAL or SSTable; continue at step 3.
	volumePartialIdentity
	// volumePartialManifest is state (c): valid node.json, a manifest
	// without tables and no final WAL segment or SSTable; continue at step
	// 4 with a segment ID above every one found.
	volumePartialManifest
	// volumeExisting: a valid manifest with tables or final WAL segments.
	// Recovery (§21.1 steps 4-15) continues; nothing was changed here.
	volumeExisting
)

func (s volumeState) String() string {
	switch s {
	case volumeNew:
		return "NEW"
	case volumePartialDirs:
		return "PARTIAL_DIRECTORIES"
	case volumePartialIdentity:
		return "PARTIAL_NODE_IDENTITY"
	case volumePartialManifest:
		return "PARTIAL_MANIFEST"
	case volumeExisting:
		return "EXISTING"
	}
	return fmt.Sprintf("volumeState(%d)", int(s))
}

// entryKind is what Lstat found at one fixed path.
type entryKind int

const (
	entryAbsent entryKind = iota
	entryDir
	entryFile  // regular file
	entryOther // symlink, device, socket, ...
)

// volumeSnapshot is everything classifyVolume looks at, read without any
// change (readVolume). LOCK, the contents of tmp/ and names in wal/ or
// sst/ that are not final names are not in it: tmp/ is never a source of
// published state (§14), and unrecognized names are left alone (DESIGN.md,
// "Oporavak i politika oštećenja").
type volumeSnapshot struct {
	nodeJSON           entryKind
	nodeJSONBytes      []byte
	lsm, wal, sst, tmp entryKind
	manifest           entryKind
	manifestBytes      []byte
	walFiles           []string // final segment names in lsm/wal
	sstFiles           []string // canonical table names in lsm/sst
}

// volumeClass is the result of the classification: the state and, for
// volumePartialManifest and volumeExisting, the decoded manifest.
type volumeClass struct {
	state    volumeState
	manifest manifest.Manifest
}

// nodeIdentity is node.json version 1 (FORMAT.md). It holds no LSM state
// (§14).
type nodeIdentity struct {
	formatVersion int64
	nodeID        string
}

// initializeVolume runs §21.1 steps 1-3 and, for a new or partially
// initialized volume, §14.2 steps 1-5. It returns:
//   - an error matching ErrLockHeld when another process owns LOCK;
//     nothing was touched;
//   - a *FatalError for a state §14.2 does not allow; nothing was touched;
//   - volumeExisting with the decoded manifest: LOCK is held, nothing else
//     was changed, and recovery continues at step 4;
//   - any other state: the database exists on disk and the engine holds
//     the active pair (MemTable generation 1, the new segment), the view of
//     the manifest, nextSequence 1 and the tableId allocator. Lifecycle is
//     still RECOVERING; READY is Recover's step 15.
//
// A storage error is returned as it is (STORAGE_IO in lastFatalError) and
// never retried (CLAUDE.md §10-A7); Recover moves the engine to FAILED.
// Every step survives a crash: the next start classifies what it finds
// again. The engine is not shared yet, so no lock other than for step 5 is
// needed.
func (e *Engine) initializeVolume(ctx context.Context) (volumeClass, error) {
	if err := e.acquireLock(ctx); err != nil {
		return volumeClass{}, err
	}
	snap, err := readVolume(e.cfg.DataDir)
	if err != nil {
		return volumeClass{}, err
	}
	class, err := classifyVolume(snap, e.cfg.NodeID)
	if err != nil {
		return volumeClass{}, err
	}
	e.cfg.Logger.Info("engine.init.classified", "state", class.state.String())
	if class.state == volumeExisting {
		return class, nil
	}

	root := e.cfg.DataDir
	lsmDir := filepath.Join(root, "lsm")
	tmpDir := filepath.Join(lsmDir, "tmp")
	if class.state == volumeNew || class.state == volumePartialDirs {
		// Step 1. classifyVolume accepted only directories at these paths,
		// so an existing one is the resumed state (a), not an error.
		for _, dir := range []string{lsmDir, filepath.Join(lsmDir, "wal"), filepath.Join(lsmDir, "sst"), tmpDir} {
			if err := fsio.Mkdir(ctx, dir, ""); err != nil && !errors.Is(err, fs.ErrExist) {
				return volumeClass{}, err
			}
		}
		if err := fsio.SyncDir(ctx, root, ""); err != nil {
			return volumeClass{}, err
		}
		if err := fsio.SyncDir(ctx, lsmDir, ""); err != nil {
			return volumeClass{}, err
		}
		// Step 2. A leftover temporary file is never adopted: it is
		// removed and node.json is written from the configuration.
		data, err := json.Marshal(struct {
			FormatVersion int64  `json:"formatVersion"`
			NodeID        string `json:"nodeId"`
		}{nodeFormatVersion, e.cfg.NodeID})
		if err != nil {
			return volumeClass{}, err
		}
		tmpPath := filepath.Join(tmpDir, nodeTempFileName)
		if err := e.removeLeftover(ctx, tmpPath); err != nil {
			return volumeClass{}, err
		}
		if err := publishSmallFile(ctx, tmpPath, filepath.Join(root, nodeFileName), root, data); err != nil {
			return volumeClass{}, err
		}
	}
	if class.state != volumePartialManifest {
		// Step 3: the initial manifest of §14.2.
		class.manifest = manifest.Manifest{FormatVersion: 1, NextTableID: 1, SSTables: make([]manifest.Table, 0)}
		if err := manifest.Validate(class.manifest); err != nil {
			return volumeClass{}, err
		}
		data, err := json.Marshal(class.manifest)
		if err != nil {
			return volumeClass{}, err
		}
		tmpPath := filepath.Join(tmpDir, manifest.TempManifestFileName(class.manifest.ManifestGeneration))
		if err := e.removeLeftover(ctx, tmpPath); err != nil {
			return volumeClass{}, err
		}
		if err := publishSmallFile(ctx, tmpPath, filepath.Join(lsmDir, manifestFileName), lsmDir, data); err != nil {
			return volumeClass{}, err
		}
	}

	// Step 4. Both allocators read their IDs before any temporary file is
	// removed, so an ID left only in tmp/ is never reused (§16.1, §18.3,
	// CLAUDE.md §10-B17, E3).
	files, err := manifest.Classify(root, class.manifest)
	if errors.Is(err, manifest.ErrTableIDExhausted) {
		return volumeClass{}, &FatalError{Code: CategoryRangeExhausted, Message: "tableId exhausted", Err: err}
	} else if err != nil {
		return volumeClass{}, err
	}
	walSegmentID, err := wal.NextSegmentID(filepath.Join(lsmDir, "wal"), tmpDir)
	if errors.Is(err, wal.ErrSegmentIDExhausted) {
		return volumeClass{}, &FatalError{Code: CategoryRangeExhausted, Message: "walSegmentId exhausted", Err: err}
	} else if err != nil {
		return volumeClass{}, err
	}
	for _, rel := range files.Unrecognized {
		e.cfg.Logger.Warn("recovery.file.unrecognized", "path", rel)
	}
	if err := e.removeTemporary(ctx, root, tmpDir, files.Temporary); err != nil {
		return volumeClass{}, err
	}
	f, err := wal.CreateSegment(ctx, lsmDir, walSegmentID)
	if err != nil {
		return volumeClass{}, err
	}
	writer, err := wal.NewWriter(f, walSegmentID, e.cfg.Stats)
	if err != nil {
		f.Close()
		return volumeClass{}, err
	}
	allocator, err := manifest.NewAllocator(files.NextTableID)
	if err != nil {
		writer.Close()
		return volumeClass{}, err
	}

	// Step 5.
	e.engineLock.Lock()
	defer e.engineLock.Unlock()
	e.setViewLocked(&view{active: memtable.New(1), tables: make([]Table, 0), manifest: class.manifest})
	e.wal = writer
	e.walSegments = []walSegment{{walSegmentID: walSegmentID, role: WALRoleActive}}
	e.nextSequence = 1
	// 0 means no ID is left for the next rotation; walSegmentID itself is
	// valid (1..2^63-1).
	if walSegmentID < math.MaxInt64 {
		e.nextWALSegmentID = walSegmentID + 1
	}
	e.allocator = allocator
	e.publishStatusLocked()
	e.cfg.Logger.Info("engine.init.completed", "state", class.state.String(),
		"walSegmentId", walSegmentID, "manifestGeneration", class.manifest.ManifestGeneration)
	return class, nil
}

// acquireLock takes LOCK (§14.1). DataDir may not exist yet on a new
// volume; it is created as one level (never MkdirAll) and its parent is
// synced. LOCK is opened without O_EXCL, because it outlives the process,
// and is never deleted: it is the one file not created through fsio
// (DESIGN.md, "internal/fsio"). The handle lives in e.lockFile until
// Close; the OS releases the flock when the process ends. If another
// process holds it, nothing else is touched and the error matches
// ErrLockHeld (CLAUDE.md §10-G12).
func (e *Engine) acquireLock(ctx context.Context) error {
	root := e.cfg.DataDir
	if _, err := os.Lstat(root); errors.Is(err, fs.ErrNotExist) {
		if err := fsio.Mkdir(ctx, root, ""); err != nil {
			return err
		}
		if err := fsio.SyncDir(ctx, filepath.Dir(root), ""); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(root, lockFileName), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			e.cfg.Logger.Error("engine.lock.held", "path", lockFileName)
			return ErrLockHeld
		}
		return os.NewSyscallError("flock", err)
	}
	e.lockFile = f
	return nil
}

// readVolume reads what classifyVolume needs and changes nothing.
func readVolume(root string) (volumeSnapshot, error) {
	var s volumeSnapshot
	var err error
	lsmDir := filepath.Join(root, "lsm")
	if s.nodeJSON, err = kindOf(filepath.Join(root, nodeFileName)); err != nil {
		return s, err
	}
	if s.nodeJSON == entryFile {
		if s.nodeJSONBytes, err = os.ReadFile(filepath.Join(root, nodeFileName)); err != nil {
			return s, err
		}
	}
	if s.lsm, err = kindOf(lsmDir); err != nil || s.lsm != entryDir {
		return s, err
	}
	for _, d := range []struct {
		name string
		kind *entryKind
	}{{"wal", &s.wal}, {"sst", &s.sst}, {"tmp", &s.tmp}} {
		if *d.kind, err = kindOf(filepath.Join(lsmDir, d.name)); err != nil {
			return s, err
		}
	}
	if s.manifest, err = kindOf(filepath.Join(lsmDir, manifestFileName)); err != nil {
		return s, err
	}
	if s.manifest == entryFile {
		if s.manifestBytes, err = os.ReadFile(filepath.Join(lsmDir, manifestFileName)); err != nil {
			return s, err
		}
	}
	if s.wal == entryDir {
		if s.walFiles, err = finalNames(filepath.Join(lsmDir, "wal"), func(name string) bool {
			_, ok := wal.ParseSegmentFileName(name)
			return ok
		}); err != nil {
			return s, err
		}
	}
	if s.sst == entryDir {
		if s.sstFiles, err = finalNames(filepath.Join(lsmDir, "sst"), func(name string) bool {
			tableID, ok := manifest.ParseTableFileName(name)
			return ok && name == manifest.TableFileName(tableID)
		}); err != nil {
			return s, err
		}
	}
	return s, nil
}

func kindOf(path string) (entryKind, error) {
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return entryAbsent, nil
	case err != nil:
		return entryAbsent, err
	case info.IsDir():
		return entryDir, nil
	case info.Mode().IsRegular():
		return entryFile, nil
	}
	return entryOther, nil
}

// finalNames lists the entries of dir whose name is final, in ReadDir
// (name) order. Any object counts, regular or not: a final name is
// evidence that the volume is not new.
func finalNames(dir string, final func(string) bool) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		if final(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

// classifyVolume decides from s alone, without I/O, which state §14.2 the
// volume is in (DESIGN.md, "Prva inicijalizacija"). Every state §14.2
// does not allow is a *FatalError with the agreed category; a volume with
// metadata or data is never treated as new.
func classifyVolume(s volumeSnapshot, nodeID string) (volumeClass, error) {
	dirs := []struct {
		rel  string
		kind entryKind
	}{{"lsm", s.lsm}, {"lsm/wal", s.wal}, {"lsm/sst", s.sst}, {"lsm/tmp", s.tmp}}
	evidence := ""
	switch {
	case s.manifest != entryAbsent:
		evidence = "lsm/" + manifestFileName
	case len(s.walFiles) > 0:
		evidence = "lsm/wal/" + s.walFiles[0]
	case len(s.sstFiles) > 0:
		evidence = "lsm/sst/" + s.sstFiles[0]
	}

	if s.nodeJSON == entryAbsent {
		if evidence != "" {
			return volumeClass{}, &FatalError{Code: CategoryLayoutIncomplete,
				Message: "node.json: missing on a non-empty volume (found " + evidence + ")"}
		}
		for _, d := range dirs {
			if d.kind != entryAbsent && d.kind != entryDir {
				return volumeClass{}, layoutError(d.rel, "not a directory")
			}
		}
		if s.lsm == entryAbsent {
			return volumeClass{state: volumeNew}, nil
		}
		return volumeClass{state: volumePartialDirs}, nil
	}

	if s.nodeJSON != entryFile {
		return volumeClass{}, &FatalError{Code: CategoryNodeIdentity, Message: "node.json: not a regular file"}
	}
	id, err := decodeNodeJSON(s.nodeJSONBytes)
	if err != nil {
		return volumeClass{}, err
	}
	if id.nodeID != nodeID {
		return volumeClass{}, &FatalError{Code: CategoryNodeIdentity,
			Message: fmt.Sprintf("node.json: field nodeId: %q differs from configured %q", id.nodeID, nodeID)}
	}
	// After node.json is published a missing directory is never recreated
	// (§14.2, CLAUDE.md §10-G9).
	for _, d := range dirs {
		switch d.kind {
		case entryAbsent:
			return volumeClass{}, layoutError(d.rel, "missing")
		case entryDir:
		default:
			return volumeClass{}, layoutError(d.rel, "not a directory")
		}
	}

	switch s.manifest {
	case entryAbsent:
		if evidence != "" {
			return volumeClass{}, &FatalError{Code: CategoryLayoutIncomplete,
				Message: "lsm/" + manifestFileName + ": missing (found " + evidence + ")"}
		}
		return volumeClass{state: volumePartialIdentity}, nil
	case entryFile:
	default:
		return volumeClass{}, &FatalError{Code: CategoryManifestInvalid, Message: "lsm/" + manifestFileName + ": not a regular file"}
	}
	m, err := manifest.Decode(s.manifestBytes)
	if err != nil {
		message := "lsm/" + manifestFileName + ": " + err.Error()
		var invalid *manifest.ValidationError
		if errors.As(err, &invalid) {
			message = fmt.Sprintf("lsm/%s: field %s: %s", manifestFileName, invalid.Field, invalid.Reason)
		}
		return volumeClass{}, &FatalError{Code: CategoryManifestInvalid, Message: message, Err: err}
	}
	if len(m.SSTables) == 0 && len(s.walFiles) == 0 && len(s.sstFiles) == 0 {
		return volumeClass{state: volumePartialManifest, manifest: m}, nil
	}
	return volumeClass{state: volumeExisting, manifest: m}, nil
}

func layoutError(rel, reason string) *FatalError {
	return &FatalError{Code: CategoryLayoutIncomplete, Message: rel + ": " + reason}
}

// decodeNodeJSON reads node.json version 1 (FORMAT.md) with one
// json.Unmarshal, which also rejects anything after the object. Field
// names are matched exactly: encoding/json would let "NodeId" fill nodeId.
// A missing or null field, a wrong type and an unsupported formatVersion
// are NODE_IDENTITY; unknown fields are ignored.
func decodeNodeJSON(data []byte) (nodeIdentity, error) {
	fail := func(field, reason string) (nodeIdentity, error) {
		return nodeIdentity{}, &FatalError{Code: CategoryNodeIdentity, Message: "node.json: field " + field + ": " + reason}
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return fail("$", "invalid JSON object")
	}
	if object == nil {
		return fail("$", "not a JSON object")
	}
	var formatVersion *int64
	if raw, ok := object["formatVersion"]; ok {
		if err := json.Unmarshal(raw, &formatVersion); err != nil {
			return fail("formatVersion", "not an integer")
		}
	}
	if formatVersion == nil {
		return fail("formatVersion", "missing or null")
	}
	if *formatVersion != nodeFormatVersion {
		return fail("formatVersion", fmt.Sprintf("unsupported version %d", *formatVersion))
	}
	var nodeID *string
	if raw, ok := object["nodeId"]; ok {
		if err := json.Unmarshal(raw, &nodeID); err != nil {
			return fail("nodeId", "not a string")
		}
	}
	if nodeID == nil {
		return fail("nodeId", "missing or null")
	}
	return nodeIdentity{formatVersion: *formatVersion, nodeID: *nodeID}, nil
}

// publishSmallFile durably publishes data at finalPath in the four steps
// of every publication (CLAUDE.md §7): a new file at tmpPath with all
// bytes, Sync, rename without replacing (a leftover never overrides a
// final file, §14.2), sync of dir, the parent of finalPath. A failed step
// is not retried; the temporary file may remain for the next start.
func publishSmallFile(ctx context.Context, tmpPath, finalPath, dir string, data []byte) error {
	f, err := fsio.CreateExclusive(tmpPath)
	if err != nil {
		return err
	}
	if _, err := fsio.WriteFull(ctx, f, data, ""); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := fsio.Sync(ctx, f, ""); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsio.RenameNoReplace(ctx, tmpPath, finalPath, ""); err != nil {
		return err
	}
	return fsio.SyncDir(ctx, dir, "")
}

// removeLeftover removes the temporary file a crashed earlier start left
// at path, so fsio.CreateExclusive can create it again (§14.2: removed
// only after the classification, never adopted). A non-regular object is
// left alone; CreateExclusive then fails visibly.
func (e *Engine) removeLeftover(ctx context.Context, path string) error {
	kind, err := kindOf(path)
	if err != nil || kind != entryFile {
		return err
	}
	if err := fsio.Remove(ctx, path, ""); err != nil {
		return err
	}
	e.cfg.Stats.Inc(stats.TemporaryFilesRemoved)
	return nil
}

// removeTemporary removes the temporary files manifest.Classify found
// (relative paths) and syncs tmp/ if it removed any, as recovery step 6.
func (e *Engine) removeTemporary(ctx context.Context, root, tmpDir string, rels []string) error {
	for _, rel := range rels {
		if err := fsio.Remove(ctx, filepath.Join(root, filepath.FromSlash(rel)), ""); err != nil {
			return err
		}
		e.cfg.Stats.Inc(stats.TemporaryFilesRemoved)
	}
	if len(rels) == 0 {
		return nil
	}
	return fsio.SyncDir(ctx, tmpDir, "")
}
