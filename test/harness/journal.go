// Owner: Fića. CP2 §32.6. Inspect the immediate boundary, without a
// restart which could reinterpret the unsynced tail.
package harness

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// JournalFailure describes a single operation on an initially empty
// isolated replica. LogEnd is the observed file length after a rejected
// second delivery. Progress comes from the published status, not a scan
// of unforced bytes. The two sequence spaces are checked independently.
type JournalFailure struct {
	NodeID        string          `json:"nodeId"`
	Hit           TokenStatus     `json:"hit"`
	Progress      ProgressIndices `json:"progress"`
	LogEnd        int64           `json:"logEnd"`
	EngineApplies int64           `json:"engineApplies"`
	FirstCode     string          `json:"firstCode"`
	NextCode      string          `json:"nextCode"`
}

func (f JournalFailure) Check(node, hook, kind string, op OperationID, digest string, offset int64, length int) error {
	h := f.Hit
	r := h.LastJournalRecord
	if node == "" || node != f.NodeID || h.Token == "" || h.Name != hook || h.Action != ActionIOError ||
		!h.Reached() || h.TriggerCount != 1 || f.FirstCode != "REPLICATION_STORAGE_IO" || f.NextCode != "PARTITION_NOT_READY" {
		return errors.New("journal: missing activation or failure did not block further writes")
	}
	if r == nil || r.RecordType != kind || r.OperationID != op || op.PartitionID >= 16 || op.Epoch != 1 || op.PartitionSequence != 1 ||
		!ValidDigest(digest) || r.OperationDigest != digest || r.Length != length || length <= 0 || offset < 0 || r.Offset != offset || r.Forced {
		return errors.New("journal: wrong frame or force evidence")
	}
	written := 0
	switch hook {
	case "replication.journal.before-record-append":
	case "replication.journal.after-record-append.before-sync":
		written = length
	default:
		return errors.New("journal: unsupported I/O boundary")
	}
	if r.BytesWritten != written || f.LogEnd != offset+int64(written) {
		return errors.New("journal: wrong bytes written or file length")
	}
	var want ProgressIndices
	var applies int64
	switch kind {
	case "PREPARE":
	case "COMMIT":
		want.Prepared = 1
	case "APPLIED":
		want.Prepared, want.Committed, applies = 1, 1, 1
	default:
		return errors.New("journal: unknown record type")
	}
	if f.Progress != want || f.EngineApplies != applies {
		return errors.New("journal: lost a durable effect or published an unforced record")
	}
	return nil
}

// JournalAttempt is the expected PUT on the fresh backup. An inspector
// sees bytes, including a complete unforced frame. Its indices are never
// used as a substitute for the live replica's published indices.
type JournalAttempt struct {
	Node, ConfigurationDigest, RequestID, Digest string
	Operation                                    OperationID
	Start, LocalSequence                         int64
	KeyLength, ValueLength                       int
}

func (a JournalAttempt) Frame(kind string) (int64, int) {
	prepare := 76 + a.KeyLength + a.ValueLength + len(a.RequestID)
	switch kind {
	case "PREPARE":
		return a.Start, prepare
	case "COMMIT":
		return a.Start + int64(prepare), 68
	case "APPLIED":
		return a.Start + int64(prepare) + 68, 76
	}
	return -1, 0
}

func (a JournalAttempt) CheckInspection(raw []byte, kind, hook string) (int64, error) {
	var file struct {
		Format, Status, Classification string
		FileSize, ValidEnd             int64
		Header                         struct {
			NodeID, ConfigurationDigest string
			PartitionID                 *uint32
			CreationEpoch               uint64
		}
		Records []struct {
			Offset                                              int64
			Type, OperationID, OperationDigest, RequestID, Kind string
			PartitionID                                         *uint32
			Epoch, PartitionSequence                            uint64
			KeyLength, ValueLength                              *int
			LocalEngineSequence                                 int64
		}
	}
	id := a.Operation
	if json.Unmarshal(raw, &file) != nil || file.Format != "LSMREPL1" || file.Status != "VALID" ||
		file.ValidEnd != file.FileSize || file.Header.NodeID != a.Node || file.Header.PartitionID == nil ||
		*file.Header.PartitionID != id.PartitionID || file.Header.CreationEpoch != id.Epoch ||
		file.Header.ConfigurationDigest != a.ConfigurationDigest || file.Records == nil {
		return 0, errors.New("journal: wrong file, invalid header or incomplete frame")
	}
	types := []string{"PREPARE", "COMMIT", "APPLIED"}
	n := slices.Index(types, kind)
	if n < 0 {
		return 0, errors.New("journal: invalid target record")
	}
	switch hook {
	case "replication.journal.before-record-append":
	case "replication.journal.after-record-append.before-sync":
		n++
	default:
		return 0, errors.New("journal: invalid failure hook")
	}
	class := "VALID"
	if n == 1 {
		class = "UNRESOLVED_PREPARE"
	}
	if len(file.Records) != n || file.Classification != class {
		return 0, errors.New("journal: wrong physical prefix")
	}
	end := a.Start
	for i, r := range file.Records {
		off, length := a.Frame(types[i])
		if r.Type != types[i] || r.Offset != off || r.OperationDigest != a.Digest ||
			r.PartitionID == nil || *r.PartitionID != id.PartitionID || r.Epoch != id.Epoch || r.PartitionSequence != id.PartitionSequence ||
			r.OperationID != fmt.Sprintf("p%d-e%d-s%d", id.PartitionID, id.Epoch, id.PartitionSequence) {
			return 0, fmt.Errorf("journal: wrong identity or offset for %s", types[i])
		}
		if i == 0 && (r.RequestID != a.RequestID || r.Kind != "PUT" || r.KeyLength == nil || *r.KeyLength != a.KeyLength ||
			r.ValueLength == nil || *r.ValueLength != a.ValueLength) {
			return 0, errors.New("journal: wrong PREPARE payload lengths or request")
		}
		if i == 2 && (r.LocalEngineSequence <= 0 || r.LocalEngineSequence != a.LocalSequence) {
			return 0, errors.New("journal: wrong engine sequence in APPLIED")
		}
		end = off + int64(length)
	}
	if file.FileSize != end {
		return 0, errors.New("journal: unexpected tail")
	}
	return end, nil
}
