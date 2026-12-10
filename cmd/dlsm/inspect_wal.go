// Owner: Paja.
//
// inspect_wal.go is "dlsm inspect wal" (spec §25). It classifies every
// segment in lsm/wal/ with the same scanner recovery uses
// (wal.ScanSegmentVersion) and prints one JSON object: segments by numeric
// ID, records by file offset. Without --partition it reads the standalone
// engine (<data-dir>/lsm, record version 1); with --partition=N the engine
// of that replica on a cluster volume (<data-dir>/partitions/p-NN/engine/lsm,
// record version 2), and every record also shows its replication identity
// (CP2 §12.1, CLAUDE.md §5). It only reads: no LOCK, no truncation of a torn tail, no removal
// of temporary files (spec §25, CLAUDE.md §10-L8). Paths in the output are
// relative to lsm/, never absolute (CLAUDE.md §10-A15).
//
// Exit 0 when every segment is VALID or TORN_TAIL, 1 for a CORRUPT segment
// (an unsupported version is CORRUPT too), a missing lsm/wal/ or an I/O
// error. Values are not printed, only their length: kind and tombstone
// tell a DELETE from an empty PUT (CLAUDE.md §10-B15).

package main

import (
	"cmp"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"dlsm/internal/protocol"
	"dlsm/internal/wal"
)

func init() {
	registerInspector(inspectWAL, inspectWALSegments)
}

// Checksum states of a segment. A check that was never reached is
// NOT_CHECKED, e.g. the header CRC of a file shorter than the header.
const (
	checksumOK         = "OK"
	checksumMismatch   = "MISMATCH"
	checksumNotChecked = "NOT_CHECKED"
)

// walFrameFixedSize is every frame byte except key and value:
// totalFrameLength = 30 + k + v for record version 1 (FORMAT.md, "Okvir
// zapisa") and 82 + k + v for version 2 (FORMAT.md, "Identitet operacije u
// CP1 WAL zapisu").
func walFrameFixedSize(recordVersion uint16) int64 {
	if recordVersion == wal.RecordVersionReplicated {
		return wal.MinFrameLenReplicated - 1
	}
	return wal.MinFrameLen - 1
}

type walInspection struct {
	Format            string              `json:"format"`
	FormatVersion     int                 `json:"formatVersion"`
	RecordVersion     int                 `json:"recordVersion"`
	Segments          []walSegmentInspect `json:"segments"`
	TemporaryFiles    []string            `json:"temporaryFiles"`
	UnrecognizedFiles []string            `json:"unrecognizedFiles"`
}

type walSegmentInspect struct {
	WalSegmentID int64  `json:"segmentId"`
	File         string `json:"file"`
	Status       string `json:"status"`
	// FormatVersion is the validated header version, null when the header
	// did not validate.
	FormatVersion  *int   `json:"formatVersion"`
	FileSize       int64  `json:"fileSize"`
	HeaderChecksum string `json:"headerChecksum"`
	// FrameChecksums is MISMATCH when a complete frame failed its CRC,
	// otherwise OK: every frame that reached the CRC check matched.
	FrameChecksums string              `json:"frameChecksums"`
	RecordCount    int                 `json:"recordCount"`
	MinSequence    *int64              `json:"minSequence"` // null for no valid frame
	MaxSequence    *int64              `json:"maxSequence"`
	ValidEnd       int64               `json:"validEnd"`
	TornTail       *walTornTailInspect `json:"tornTail"`
	Corruption     *walCorruptInspect  `json:"corruption"`
	Records        []walRecordInspect  `json:"records"`
}

type walTornTailInspect struct {
	FrameOffset int64 `json:"frameOffset"`
	EOF         int64 `json:"eof"`
}

type walCorruptInspect struct {
	Offset   int64  `json:"offset"`
	Category string `json:"category"`
	Reason   string `json:"reason"`
}

type walRecordInspect struct {
	Offset           int64  `json:"offset"`
	MutationSequence int64  `json:"mutationSequence"`
	Kind             string `json:"kind"`
	Tombstone        bool   `json:"tombstone"`
	Key              string `json:"key"` // ASCII, validated by the decoder
	ValueLength      int    `json:"valueLength"`
	// Replication is the identity of a version 2 record; absent for
	// version 1, so standalone output is unchanged.
	Replication *walReplicationInspect `json:"replication,omitempty"`
}

type walReplicationInspect struct {
	OperationID       string `json:"operationId"` // p<p>-e<e>-s<s>
	PartitionID       uint32 `json:"partitionId"`
	Epoch             uint64 `json:"epoch"`
	PartitionSequence uint64 `json:"partitionSequence"`
	OperationDigest   string `json:"operationDigest"` // 64 lowercase hex
}

func inspectWALSegments(req InspectRequest) int {
	dataDir, recordVersion := req.DataDir, uint16(wal.RecordVersion)
	if req.Partition >= 0 {
		dataDir = filepath.Join(req.DataDir, "partitions", fmt.Sprintf("p-%02d", req.Partition), "engine")
		recordVersion = wal.RecordVersionReplicated
	}
	out, code, err := inspectWALDir(dataDir, recordVersion)
	if err != nil {
		_ = json.NewEncoder(req.Stderr).Encode(struct {
			Status  string `json:"status"`
			Code    string `json:"code"`
			Message string `json:"message"`
		}{"ERROR", code, err.Error()})
		return exitFail
	}
	if err := json.NewEncoder(req.Stdout).Encode(out); err != nil {
		fmt.Fprintln(req.Stderr, err)
		return exitFail
	}
	for _, s := range out.Segments {
		if s.Status == wal.StatusCorrupt.String() {
			return exitFail
		}
	}
	return exitOK
}

// inspectWALDir builds the report. A non-nil error comes with the code
// printed on stderr: NOT_FOUND for a missing lsm/wal/, STORAGE_IO otherwise.
func inspectWALDir(dataDir string, recordVersion uint16) (walInspection, string, error) {
	out := walInspection{
		Format:            "LSMWAL01",
		FormatVersion:     wal.FormatVersion,
		RecordVersion:     int(recordVersion),
		Segments:          make([]walSegmentInspect, 0),
		TemporaryFiles:    make([]string, 0),
		UnrecognizedFiles: make([]string, 0),
	}
	lsmDir := filepath.Join(dataDir, "lsm")
	entries, err := os.ReadDir(filepath.Join(lsmDir, "wal"))
	if errors.Is(err, fs.ErrNotExist) {
		return out, "NOT_FOUND", errors.New("lsm/wal does not exist")
	}
	if err != nil {
		return out, "STORAGE_IO", relativeError("read lsm/wal", err)
	}
	type named struct {
		walSegmentID int64
		name         string
	}
	var segments []named
	for _, e := range entries {
		if id, ok := wal.ParseSegmentFileName(e.Name()); ok && e.Type().IsRegular() {
			segments = append(segments, named{id, e.Name()})
			continue
		}
		out.UnrecognizedFiles = append(out.UnrecognizedFiles, "wal/"+e.Name())
	}
	// Numeric order, never ReadDir order (CLAUDE.md §10-B14). Names have a
	// fixed width, but the ID is what the rule names.
	slices.SortFunc(segments, func(a, b named) int { return cmp.Compare(a.walSegmentID, b.walSegmentID) })

	tmp, err := os.ReadDir(filepath.Join(lsmDir, "tmp"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return out, "STORAGE_IO", relativeError("read lsm/tmp", err)
	}
	for _, e := range tmp {
		if _, ok := wal.ParseTempSegmentFileName(e.Name()); ok {
			out.TemporaryFiles = append(out.TemporaryFiles, "tmp/"+e.Name())
		}
	}

	// highest is the largest valid sequence of all earlier segments: the
	// cross-segment rule of FORMAT.md, which recovery also enforces.
	var highest int64
	for _, s := range segments {
		seg, err := inspectWALSegment(filepath.Join(lsmDir, "wal", s.name), "wal/"+s.name, recordVersion)
		if err != nil {
			return out, "STORAGE_IO", err
		}
		if seg.Status != wal.StatusCorrupt.String() && seg.MinSequence != nil && *seg.MinSequence <= highest {
			seg.Status = wal.StatusCorrupt.String()
			seg.TornTail = nil
			seg.ValidEnd = wal.HeaderSize
			seg.Corruption = &walCorruptInspect{
				Offset:   wal.HeaderSize,
				Category: wal.CategoryWALSequenceOrder,
				Reason:   fmt.Sprintf("first mutation sequence %d not above %d of earlier segments", *seg.MinSequence, highest),
			}
		}
		if seg.MaxSequence != nil {
			highest = max(highest, *seg.MaxSequence)
		}
		out.Segments = append(out.Segments, seg)
	}
	return out, "", nil
}

func inspectWALSegment(path, rel string, recordVersion uint16) (walSegmentInspect, error) {
	seg := walSegmentInspect{File: rel, Records: make([]walRecordInspect, 0)}
	// Frames are contiguous and the scanner passes only valid ones in file
	// order, so each offset is the previous one plus its frame length.
	offset := int64(wal.HeaderSize)
	res, err := wal.ScanSegmentVersion(path, recordVersion, func(f wal.Frame) error {
		r := walRecordInspect{
			Offset:           offset,
			MutationSequence: f.MutationSequence,
			Key:              string(f.Key),
			ValueLength:      len(f.Value),
		}
		switch f.Kind {
		case wal.KindPut:
			r.Kind = "PUT"
		case wal.KindDelete:
			r.Kind, r.Tombstone = "DELETE", true
		}
		if id := f.Replication; id != nil {
			r.Replication = &walReplicationInspect{
				OperationID:       protocol.OperationID{PartitionID: id.PartitionID, Epoch: id.Epoch, PartitionSequence: id.PartitionSequence}.String(),
				PartitionID:       id.PartitionID,
				Epoch:             id.Epoch,
				PartitionSequence: id.PartitionSequence,
				OperationDigest:   hex.EncodeToString(id.Digest[:]),
			}
		}
		seg.Records = append(seg.Records, r)
		offset += walFrameFixedSize(recordVersion) + int64(len(f.Key)) + int64(len(f.Value))
		return nil
	})
	if err != nil {
		return seg, relativeError("scan "+rel, err)
	}
	seg.WalSegmentID = res.WalSegmentID
	seg.Status = res.Status.String()
	seg.FileSize = res.FileSize
	seg.RecordCount = res.Records
	seg.ValidEnd = res.ValidEnd
	if res.Records > 0 {
		seg.MinSequence, seg.MaxSequence = &res.FirstSequence, &res.LastSequence
	}

	headerValid := res.ValidEnd >= wal.HeaderSize
	seg.HeaderChecksum, seg.FrameChecksums = checksumOK, checksumOK
	switch {
	case headerValid:
		v := wal.FormatVersion
		seg.FormatVersion = &v
	case res.FileSize < wal.HeaderSize:
		seg.HeaderChecksum, seg.FrameChecksums = checksumNotChecked, checksumNotChecked
	case res.Category == wal.CategoryChecksum:
		seg.HeaderChecksum, seg.FrameChecksums = checksumMismatch, checksumNotChecked
	default:
		// The header CRC is checked first, so another header defect
		// means the CRC matched (FORMAT.md, "Zaglavlje segmenta").
		seg.FrameChecksums = checksumNotChecked
	}
	switch res.Status {
	case wal.StatusTornTail:
		seg.TornTail = &walTornTailInspect{FrameOffset: res.ValidEnd, EOF: res.FileSize}
	case wal.StatusCorrupt:
		seg.Corruption = &walCorruptInspect{Offset: res.ValidEnd, Category: res.Category, Reason: res.Reason}
		if headerValid && res.Category == wal.CategoryChecksum {
			seg.FrameChecksums = checksumMismatch
		}
	}
	return seg, nil
}

// relativeError drops the absolute path an *fs.PathError carries, so the
// message names only the file relative to lsm/ (CLAUDE.md §10-A15).
func relativeError(what string, err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return fmt.Errorf("%s: %s: %w", what, pe.Op, pe.Err)
	}
	return fmt.Errorf("%s: %w", what, err)
}
