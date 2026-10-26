// Owner: Fića.
//
// engine_adapter_test.go tests the translation between internal/engine and
// internal/httpapi (engine_adapter.go). The engine's Lifecycle and Status
// are not implemented yet, so the tests call statusFromEngine and the
// maintenance path directly.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"sort"
	"testing"

	"dlsm/internal/engine"
	"dlsm/internal/httpapi"
	"dlsm/internal/manifest"
	"dlsm/internal/record"
	"dlsm/internal/stats"
)

func ptr(n int64) *int64 { return &n }

// fullEngineStatus has every field non-zero: an immutable memtable, several
// WAL segments and tables, a compaction with inputs, a fatal error, and
// every pointer set.
func fullEngineStatus() engine.Status {
	return engine.Status{
		NodeID:               "node-7",
		Lifecycle:            "FAILED",
		EngineMode:           engine.EngineModeBackpressured,
		WriteBackpressure:    true,
		BackpressuredWriters: 3,
		LastFatalError:       &engine.FatalErrorStatus{Code: "CHECKSUM", Message: "wal/wal-00000000000000000002.log offset 24: bad crc"},
		NextSequence:         ptr(101),
		LastAcceptedSequence: 100,
		LastDurableSequence:  99,
		ActiveMemtable: engine.ActiveMemtableStatus{
			MemtableGeneration: 5,
			WalSegmentID:       4,
			EntryCount:         12,
			LogicalBytes:       1234,
			MinSequence:        ptr(90),
			MaxSequence:        ptr(100),
			RotationRequired:   true,
		},
		ImmutableMemtable: &engine.ImmutableMemtableStatus{
			MemtableGeneration: 4,
			EntryCount:         20,
			LogicalBytes:       2048,
			MinSequence:        60,
			MaxSequence:        89,
			WalSegmentIDs:      []int64{2, 3},
		},
		WALSegments: []engine.WALSegmentStatus{
			{WalSegmentID: 1, Role: engine.WALRoleCoveredPendingDelete, MinSequence: ptr(1), MaxSequence: ptr(59), SizeBytes: 500},
			{WalSegmentID: 2, Role: engine.WALRoleImmutable, MinSequence: ptr(60), MaxSequence: ptr(70), SizeBytes: 600},
			{WalSegmentID: 4, Role: engine.WALRoleActive, MinSequence: ptr(90), MaxSequence: ptr(100), SizeBytes: 700},
		},
		Manifest: engine.ManifestStatus{ManifestGeneration: 8, NextTableID: 6, FlushedThroughSequence: 59, SSTableCount: 2},
		SSTables: []engine.SSTableStatus{
			{TableID: 3, File: "sst-00000000000000000003.sst", MinKey: "a", MaxKey: "m", MinSequence: 1, MaxSequence: 30, EntryCount: 15, SizeBytes: 4100},
			{TableID: 5, File: "sst-00000000000000000005.sst", MinKey: "b", MaxKey: "z", MinSequence: 31, MaxSequence: 59, EntryCount: 17, SizeBytes: 4200},
		},
		Maintenance: engine.MaintenanceStatus{
			Operation:            engine.MaintenanceOperationCompaction,
			Phase:                engine.PhaseWriteOutput,
			TargetSequence:       ptr(88),
			InputTableIDs:        []int64{3, 5},
			AutoCompactionQueued: true,
			LastError:            "STORAGE_IO",
		},
	}
}

func fullExpectedSnapshot() httpapi.StatusSnapshot {
	return httpapi.StatusSnapshot{
		Storage: httpapi.StorageStatus{
			NodeID:               "node-7",
			Lifecycle:            "FAILED",
			EngineMode:           httpapi.EngineModeBackpressured,
			WriteBackpressure:    true,
			BackpressuredWriters: 3,
			LastFatalError:       &httpapi.FatalError{Code: "CHECKSUM", Message: "wal/wal-00000000000000000002.log offset 24: bad crc"},
			NextSequence:         ptr(101),
			ActiveMemtable: httpapi.ActiveMemtableStatus{
				MemtableGeneration: 5,
				WALSegmentID:       4,
				EntryCount:         12,
				LogicalBytes:       1234,
				MinSequence:        ptr(90),
				MaxSequence:        ptr(100),
				RotationRequired:   true,
			},
			ImmutableMemtable: &httpapi.ImmutableMemtableStatus{
				MemtableGeneration: 4,
				EntryCount:         20,
				LogicalBytes:       2048,
				MinSequence:        60,
				MaxSequence:        89,
				WALSegmentIDs:      []int64{2, 3},
			},
			WALSegments: []httpapi.WALSegmentStatus{
				{SegmentID: 1, Role: httpapi.WALRoleCoveredPendingDelete, MinSequence: ptr(1), MaxSequence: ptr(59), SizeBytes: 500},
				{SegmentID: 2, Role: httpapi.WALRoleImmutable, MinSequence: ptr(60), MaxSequence: ptr(70), SizeBytes: 600},
				{SegmentID: 4, Role: httpapi.WALRoleActive, MinSequence: ptr(90), MaxSequence: ptr(100), SizeBytes: 700},
			},
			Manifest: httpapi.ManifestStatus{ManifestGeneration: 8, NextTableID: 6, FlushedThroughSequence: 59, SSTableCount: 2},
			SSTables: []httpapi.SSTableStatus{
				{TableID: 3, File: "sst-00000000000000000003.sst", MinKey: "a", MaxKey: "m", MinSequence: 1, MaxSequence: 30, EntryCount: 15, SizeBytes: 4100},
				{TableID: 5, File: "sst-00000000000000000005.sst", MinKey: "b", MaxKey: "z", MinSequence: 31, MaxSequence: 59, EntryCount: 17, SizeBytes: 4200},
			},
			Maintenance: httpapi.MaintenanceStatus{
				Operation:            httpapi.MaintenanceCompaction,
				Phase:                httpapi.PhaseWriteOutput,
				TargetSequence:       ptr(88),
				InputTableIDs:        []int64{3, 5},
				AutoCompactionQueued: true,
				LastError:            "STORAGE_IO",
			},
		},
		LastAcceptedSequence: 100,
		LastDurableSequence:  99,
	}
}

// requireNoZeroFields fails for every zero field of v, so the fully
// populated fixture cannot silently stop covering a field.
func requireNoZeroFields(t *testing.T, path string, v reflect.Value) {
	t.Helper()
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			t.Errorf("%s is nil", path)
			return
		}
		requireNoZeroFields(t, path, v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			requireNoZeroFields(t, path+"."+v.Type().Field(i).Name, v.Field(i))
		}
	case reflect.Slice:
		if v.Len() == 0 {
			t.Errorf("%s is empty", path)
			return
		}
		for i := range v.Len() {
			requireNoZeroFields(t, path+"[]", v.Index(i))
		}
	default:
		if v.IsZero() {
			t.Errorf("%s is zero", path)
		}
	}
}

func TestStatusFromEngineFull(t *testing.T) {
	src := fullEngineStatus()
	requireNoZeroFields(t, "engine.Status", reflect.ValueOf(src))
	got := statusFromEngine(src)
	if want := fullExpectedSnapshot(); !reflect.DeepEqual(got, want) {
		gj, _ := json.MarshalIndent(got, "", " ")
		wj, _ := json.MarshalIndent(want, "", " ")
		t.Fatalf("snapshot differs\ngot:  %s\nwant: %s", gj, wj)
	}
}

func TestStatusFromEngineZeroHasEmptyArrays(t *testing.T) {
	got := statusFromEngine(engine.Status{})
	st := got.Storage
	if st.WALSegments == nil || st.SSTables == nil || st.Maintenance.InputTableIDs == nil {
		t.Fatalf("nil slice in %+v", st)
	}
	if st.LastFatalError != nil || st.ImmutableMemtable != nil || st.NextSequence != nil ||
		st.ActiveMemtable.MinSequence != nil || st.ActiveMemtable.MaxSequence != nil || st.Maintenance.TargetSequence != nil {
		t.Fatalf("nil pointer became non-nil: %+v", st)
	}
	body, err := json.Marshal(got.Storage)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"walSegments", "sstables"} {
		if a, ok := m[k].([]any); !ok || len(a) != 0 {
			t.Errorf("%s = %v, want []", k, m[k])
		}
	}
	if a, ok := m["maintenance"].(map[string]any)["inputTableIds"].([]any); !ok || len(a) != 0 {
		t.Errorf("maintenance.inputTableIds = %v, want []", m["maintenance"])
	}

	// An immutable memtable without segment IDs also gets [] not null.
	im := statusFromEngine(engine.Status{ImmutableMemtable: &engine.ImmutableMemtableStatus{}}).Storage.ImmutableMemtable
	if im == nil || im.WALSegmentIDs == nil || len(im.WALSegmentIDs) != 0 {
		t.Fatalf("immutableMemtable.walSegmentIds = %#v, want []", im)
	}
}

func TestStatusFromEngineDoesNotAlias(t *testing.T) {
	src := fullEngineStatus()
	got := statusFromEngine(src)

	// Mutate everything the source shares by reference.
	src.ImmutableMemtable.WalSegmentIDs[0] = -1
	src.WALSegments[0].WalSegmentID = -1
	*src.WALSegments[0].MinSequence = -1
	*src.WALSegments[0].MaxSequence = -1
	src.SSTables[0].TableID = -1
	src.Maintenance.InputTableIDs[0] = -1
	*src.Maintenance.TargetSequence = -1
	*src.NextSequence = -1
	*src.ActiveMemtable.MinSequence = -1
	*src.ActiveMemtable.MaxSequence = -1
	src.ImmutableMemtable.EntryCount = -1
	src.LastFatalError.Code = "CHANGED"

	if want := fullExpectedSnapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("mutating the source changed the snapshot:\n got %+v\nwant %+v", got, want)
	}
}

// jsonKeyPaths lists every key path of a JSON document; array elements are
// merged under "[]".
func jsonKeyPaths(t *testing.T, v any) []string {
	t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var doc any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	set := map[string]bool{}
	var walk func(prefix string, n any)
	walk = func(prefix string, n any) {
		switch x := n.(type) {
		case map[string]any:
			for k, c := range x {
				p := prefix + "." + k
				set[p] = true
				walk(p, c)
			}
		case []any:
			for _, c := range x {
				walk(prefix+"[]", c)
			}
		}
	}
	walk("", doc)
	paths := make([]string, 0, len(set))
	for p := range set {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return paths
}

// TestStatusFieldGuard fails when a field is added to engine.Status or to
// httpapi.StorageStatus (or its nested types) without being mapped: both
// fully populated values must expose the same JSON key paths. The two
// sequences below sit beside Storage in httpapi.StatusSnapshot, and the
// admin layer adds protocolVersion and stats itself, so neither is in
// StorageStatus.
func TestStatusFieldGuard(t *testing.T) {
	snap := statusFromEngine(fullEngineStatus())
	requireNoZeroFields(t, "httpapi.StatusSnapshot", reflect.ValueOf(snap))

	got := jsonKeyPaths(t, snap.Storage)
	got = append(got, ".lastAcceptedSequence", ".lastDurableSequence")
	slices.Sort(got)
	want := jsonKeyPaths(t, fullEngineStatus())
	if !slices.Equal(got, want) {
		t.Fatalf("JSON key paths differ\nhttpapi + the two snapshot sequences: %v\nengine.Status: %v", got, want)
	}
	for _, p := range []string{".protocolVersion", ".stats"} {
		if slices.Contains(want, p) {
			t.Errorf("engine.Status has %s, which the admin layer adds itself", p)
		}
	}
}

type noopHost struct{}

func (noopHost) LockEngine()                                             {}
func (noopHost) UnlockEngine()                                           {}
func (noopHost) MaintenanceViewLocked() engine.MaintenanceView           { return engine.MaintenanceView{} }
func (noopHost) RotateLocked(context.Context) error                      { return nil }
func (noopHost) PublishMaintenanceLocked(manifest.Manifest, int64) error { return nil }
func (noopHost) SetMaintenanceLocked(engine.MaintenanceStatus)           {}
func (noopHost) WALRemovedLocked(int64)                                  {}
func (noopHost) FailLocked(error)                                        {}

type noopTables struct{}

func (noopTables) NewBuilder(context.Context, int64, int64) (engine.TableBuilder, error) {
	return nil, errors.New("not used")
}
func (noopTables) Open(manifest.Table) (record.Iterator, error) { return nil, errors.New("not used") }

// TestEngineAdapterMaintenance sends Flush and Compact through the real
// engine.Maintenance of an engineAdapter without an engine: a cancelled
// context returns its own error, a stopped worker answers NODE_NOT_READY.
func TestEngineAdapterMaintenance(t *testing.T) {
	alloc, err := manifest.NewAllocator(1)
	if err != nil {
		t.Fatal(err)
	}
	m, err := engine.NewMaintenance(engine.MaintenanceConfig{
		DataDir:   "/unused",
		Host:      noopHost{},
		Tables:    noopTables{},
		Allocator: alloc,
		Stats:     stats.New(),
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	var mt httpapi.Maintenance = newEngineAdapter(nil, m)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := mt.Flush(cancelled); !errors.Is(err, context.Canceled) {
		t.Errorf("Flush with a cancelled ctx: %v", err)
	}
	if _, err := mt.Compact(cancelled); !errors.Is(err, context.Canceled) {
		t.Errorf("Compact with a cancelled ctx: %v", err)
	}

	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	var nr httpapi.NotReadyError
	if r, err := mt.Flush(context.Background()); !errors.As(err, &nr) || !nr.NotReady() || len(r.PublishedTableIDs) != 0 {
		t.Errorf("Flush after Close = %+v, %v; want NotReady", r, err)
	}
	if r, err := mt.Compact(context.Background()); !errors.As(err, &nr) || !nr.NotReady() || r.OutputTableID != nil {
		t.Errorf("Compact after Close = %+v, %v; want NotReady", r, err)
	}
}

func TestMaintenanceHTTPStatusCopies(t *testing.T) {
	src := engine.MaintenanceStatus{Operation: engine.MaintenanceOperationFlush, Phase: engine.PhaseCapture,
		TargetSequence: ptr(7), InputTableIDs: []int64{1, 2}}
	got := maintenanceHTTPStatus(src)
	src.InputTableIDs[0] = -1
	*src.TargetSequence = -1
	if got.InputTableIDs[0] != 1 || *got.TargetSequence != 7 {
		t.Fatalf("result aliases the source: %+v", got)
	}
	if empty := maintenanceHTTPStatus(engine.MaintenanceStatus{}); empty.InputTableIDs == nil {
		t.Fatal("nil InputTableIDs must become []")
	}
}
