// Owner: Boki.
//
// state_test.go checks the JSON shape of Status against the examples of
// spec §24: names, nesting, nulls and empty arrays. It fills Status by
// hand; publishing a real snapshot is task 3.

package engine_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"dlsm/internal/engine"
	"dlsm/internal/stats"
)

// specStorageStatus is the GET /admin/v1/storage/status example of §24,
// copied verbatim from docs/spec/Checkpoint_1.md.
const specStorageStatus = `{
  "protocolVersion": 1,
  "nodeId": "standalone",
  "lifecycle": "READY",
  "engineMode": "SERVING",
  "writeBackpressure": false,
  "backpressuredWriters": 0,
  "lastFatalError": null,
  "nextSequence": 48,
  "activeMemtable": {
    "generation": 6,
    "walSegmentId": 6,
    "entryCount": 5,
    "logicalBytes": 211,
    "minSequence": 41,
    "maxSequence": 47,
    "rotationRequired": false
  },
  "immutableMemtable": null,
  "walSegments": [
    {
      "segmentId": 6,
      "role": "ACTIVE",
      "minSequence": 41,
      "maxSequence": 47,
      "sizeBytes": 684
    }
  ],
  "manifest": {
    "generation": 8,
    "nextTableId": 12,
    "flushedThroughSequence": 40,
    "sstableCount": 1
  },
  "sstables": [
    {
      "tableId": 11,
      "file": "sst-00000000000000000011.sst",
      "minKey": "alpha",
      "maxKey": "omega",
      "minSequence": 1,
      "maxSequence": 40,
      "entryCount": 31,
      "sizeBytes": 28194
    }
  ],
  "maintenance": {
    "operation": "NONE",
    "phase": "IDLE",
    "targetSequence": null,
    "inputTableIds": []
  },
  "stats": {
    "resetEpoch": 0,
    "walAppendAttempts": 47,
    "walAppendsCompleted": 47,
    "walForceAttempts": 47,
    "walForcesSucceeded": 47,
    "walBytesWritten": 5221,
    "flushAttempts": 3,
    "flushPublications": 3,
    "compactionAttempts": 1,
    "compactionPublications": 1,
    "sstableDataBlocksRead": 12,
    "sstableDataBytesRead": 49152,
    "bloomNegativeSkips": 9,
    "bloomPositiveProbes": 14,
    "rangeScanBlocksRead": 4,
    "orphanFilesRemoved": 1,
    "temporaryFilesRemoved": 2,
    "walRecordsReplayed": 7,
    "walTornTailsTruncated": 1
  }
}`

// specStandaloneStorage is the standaloneStorage object of the
// GET /admin/v1/status example of §24.
const specStandaloneStorage = `{
    "engineMode": "SERVING",
    "manifestGeneration": 8,
    "flushedThroughSequence": 40,
    "activeWalSegmentId": 6,
    "sstableCount": 1,
    "writeBackpressure": false
  }`

func ptr(v int64) *int64 { return &v }

// specStatus is Status with the values of the §24 examples.
func specStatus() engine.Status {
	return engine.Status{
		ProtocolVersion:      1,
		NodeID:               "standalone",
		Lifecycle:            engine.LifecycleReady,
		EngineMode:           engine.EngineModeServing,
		WriteBackpressure:    false,
		BackpressuredWriters: 0,
		LastFatalError:       nil,
		NextSequence:         ptr(48),
		LastAcceptedSequence: 47,
		LastDurableSequence:  47,
		ActiveMemtable: engine.ActiveMemtableStatus{
			MemtableGeneration: 6,
			WalSegmentID:       6,
			EntryCount:         5,
			LogicalBytes:       211,
			MinSequence:        ptr(41),
			MaxSequence:        ptr(47),
			RotationRequired:   false,
		},
		ImmutableMemtable: nil,
		WALSegments: []engine.WALSegmentStatus{{
			WalSegmentID: 6,
			Role:         engine.WALRoleActive,
			MinSequence:  ptr(41),
			MaxSequence:  ptr(47),
			SizeBytes:    684,
		}},
		Manifest: engine.ManifestStatus{
			ManifestGeneration:     8,
			NextTableID:            12,
			FlushedThroughSequence: 40,
			SSTableCount:           1,
		},
		SSTables: []engine.SSTableStatus{{
			TableID:     11,
			File:        "sst-00000000000000000011.sst",
			MinKey:      "alpha",
			MaxKey:      "omega",
			MinSequence: 1,
			MaxSequence: 40,
			EntryCount:  31,
			SizeBytes:   28194,
		}},
		Maintenance: engine.MaintenanceStatus{
			Operation:      engine.MaintenanceOperationNone,
			Phase:          engine.PhaseIdle,
			TargetSequence: nil,
			InputTableIDs:  make([]int64, 0),
		},
		Stats: stats.Snapshot{
			ResetEpoch:             0,
			WALAppendAttempts:      47,
			WALAppendsCompleted:    47,
			WALForceAttempts:       47,
			WALForcesSucceeded:     47,
			WALBytesWritten:        5221,
			FlushAttempts:          3,
			FlushPublications:      3,
			CompactionAttempts:     1,
			CompactionPublications: 1,
			SSTableDataBlocksRead:  12,
			SSTableDataBytesRead:   49152,
			BloomNegativeSkips:     9,
			BloomPositiveProbes:    14,
			RangeScanBlocksRead:    4,
			OrphanFilesRemoved:     1,
			TemporaryFilesRemoved:  2,
			WALRecordsReplayed:     7,
			WALTornTailsTruncated:  1,
		},
		StandaloneStorage: engine.StandaloneStorageStatus{
			EngineMode:             engine.EngineModeServing,
			ManifestGeneration:     8,
			FlushedThroughSequence: 40,
			ActiveWalSegmentID:     6,
			SSTableCount:           1,
			WriteBackpressure:      false,
		},
	}
}

func decode(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, data)
	}
	return m
}

// TestStatusJSONMatchesSpec: without the three extra fields, the encoded
// Status equals the §24 storage status example; standaloneStorage equals
// the object of the /admin/v1/status example.
func TestStatusJSONMatchesSpec(t *testing.T) {
	data, err := json.Marshal(specStatus())
	if err != nil {
		t.Fatal(err)
	}
	got := decode(t, data)

	if got["lastAcceptedSequence"] != float64(47) || got["lastDurableSequence"] != float64(47) {
		t.Errorf("lastAcceptedSequence, lastDurableSequence = %v, %v, want 47, 47",
			got["lastAcceptedSequence"], got["lastDurableSequence"])
	}
	wantStandalone := decode(t, []byte(specStandaloneStorage))
	if !reflect.DeepEqual(got["standaloneStorage"], any(wantStandalone)) {
		t.Errorf("standaloneStorage = %v, want %v", got["standaloneStorage"], wantStandalone)
	}

	for _, k := range []string{"lastAcceptedSequence", "lastDurableSequence", "standaloneStorage"} {
		delete(got, k)
	}
	want := decode(t, []byte(specStorageStatus))
	if !reflect.DeepEqual(got, want) {
		gotJSON, _ := json.MarshalIndent(got, "", "  ")
		t.Errorf("storage status differs from §24\ngot:\n%s\nwant:\n%s", gotJSON, specStorageStatus)
	}
}

// TestStatusJSONNulls: the fields §24 allows to be null encode as null,
// empty arrays built with make encode as [], and lastFatalError has
// exactly code and message.
func TestStatusJSONNulls(t *testing.T) {
	st := engine.Status{
		ProtocolVersion: 1,
		Lifecycle:       engine.LifecycleFailed,
		EngineMode:      engine.EngineModeFailed,
		NextSequence:    nil, // exhausted
		WALSegments:     make([]engine.WALSegmentStatus, 0),
		SSTables:        make([]engine.SSTableStatus, 0),
		Maintenance: engine.MaintenanceStatus{
			Operation:     engine.MaintenanceOperationNone,
			Phase:         engine.PhaseIdle,
			InputTableIDs: make([]int64, 0),
		},
	}
	data, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	s := string(data)
	for _, want := range []string{
		`"lastFatalError":null`,
		`"nextSequence":null`,
		`"activeMemtable":{"generation":0,"walSegmentId":0,"entryCount":0,"logicalBytes":0,"minSequence":null,"maxSequence":null,"rotationRequired":false}`,
		`"immutableMemtable":null`,
		`"walSegments":[]`,
		`"sstables":[]`,
		`"maintenance":{"operation":"NONE","phase":"IDLE","targetSequence":null,"inputTableIds":[]}`,
		`"backpressuredWriters":0`,
		`"lastAcceptedSequence":0`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in\n%s", want, s)
		}
	}

	st.LastFatalError = &engine.FatalErrorStatus{Code: engine.CategoryWALSequenceOrder, Message: "wal-00000000000000000005.log offset 24: sequence not increasing"}
	st.ImmutableMemtable = &engine.ImmutableMemtableStatus{
		MemtableGeneration: 1, EntryCount: 2, LogicalBytes: 70, MinSequence: 3, MaxSequence: 4,
		WalSegmentIDs: []int64{2, 5},
	}
	data, err = json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	m := decode(t, data)
	wantFatal := map[string]any{"code": "WAL_SEQUENCE_ORDER", "message": "wal-00000000000000000005.log offset 24: sequence not increasing"}
	if !reflect.DeepEqual(m["lastFatalError"], any(wantFatal)) {
		t.Errorf("lastFatalError = %v, want %v", m["lastFatalError"], wantFatal)
	}
	wantImm := map[string]any{
		"generation": float64(1), "entryCount": float64(2), "logicalBytes": float64(70),
		"minSequence": float64(3), "maxSequence": float64(4), "walSegmentIds": []any{float64(2), float64(5)},
	}
	if !reflect.DeepEqual(m["immutableMemtable"], any(wantImm)) {
		t.Errorf("immutableMemtable = %v, want %v", m["immutableMemtable"], wantImm)
	}
}
