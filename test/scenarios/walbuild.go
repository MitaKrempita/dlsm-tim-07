// Owner: Boki.
//
// walbuild.go is the independent builder of prepared volumes (CP1-WAL-007;
// docs/tim/boki.md). It is written only from FORMAT.md ("WAL": the 24-byte
// segment header and the 31..262302-byte frame, CRC32C Castagnoli,
// big-endian; "node.json") and spec §14.1–§14.2 (node.json, the initial
// manifest of generation 0), never from production code: it imports no
// dlsm/internal package (CLAUDE.md §0.9; TestOracleImportsNoProductionStorage).
// A test volume built from the documented format proves the engine reads
// that format, not merely what its own writer produces.

package scenarios

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

// WAL format constants from FORMAT.md, "WAL" (owner Paja).
const (
	walMagic         = "LSMWAL01"
	walFormatVersion = 1 // u16 at offset 8 of the segment header
	walRecordVersion = 1 // u16 at offset 8 of a frame
	walKindPut       = 1
	walKindDelete    = 2
	walMinFrame      = walFrameOverhead + 1 // k = 1, v = 0
	walMaxFrame      = walFrameOverhead + 128 + 262144
)

// Exact bytes of FORMAT.md "node.json" (writer: two fields, this order, no
// spaces, no final newline) and "MANIFEST.json" (the initial manifest of
// spec §14.2).
const (
	builtNodeJSONFormat  = `{"formatVersion":1,"nodeId":%q}`
	builtInitialManifest = `{"formatVersion":1,"generation":0,"nextTableId":1,"flushedThroughSequence":0,"sstables":[]}`
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// crc32c is CRC32C (Castagnoli); "123456789" gives 0xE3069283 (CLAUDE.md
// §10-A12).
func crc32c(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// walHeader returns the 24-byte segment header: magic | version u16 = 1 |
// reserved u16 = 0 | walSegmentId u64 | CRC32C of bytes 0..19.
func walHeader(walSegmentID int64) []byte {
	b := make([]byte, walSegmentHeaderBytes)
	copy(b[0:8], walMagic)
	binary.BigEndian.PutUint16(b[8:10], walFormatVersion)
	binary.BigEndian.PutUint16(b[10:12], 0)
	binary.BigEndian.PutUint64(b[12:20], uint64(walSegmentID))
	binary.BigEndian.PutUint32(b[20:24], crc32c(b[0:20]))
	return b
}

// builtRecord is one record of a prepared segment.
type builtRecord struct {
	Sequence int64  `json:"mutationSequence"`
	Kind     string `json:"kind"` // "PUT" or "DELETE"
	Key      string `json:"key"`
	Value    []byte `json:"value"` // ignored for DELETE
}

// walFrame encodes r: totalFrameLength u32 = 30 + k + v | its complement |
// record version u16 = 1 | kind u8 | reserved u8 = 0 | sequence u64 | k u16
// | v u32 | key | value | CRC32C of bytes 8..25+k+v. A DELETE always has
// v = 0 (CLAUDE.md §10-B15).
func walFrame(r builtRecord) ([]byte, error) {
	kind, value := byte(walKindPut), r.Value
	switch r.Kind {
	case "PUT":
	case "DELETE":
		kind, value = walKindDelete, nil
	default:
		return nil, fmt.Errorf("walFrame: kind %q", r.Kind)
	}
	k, v := len(r.Key), len(value)
	if k < 1 || k > 128 || v > 262144 || r.Sequence < 1 {
		return nil, fmt.Errorf("walFrame: k=%d v=%d sequence=%d out of range", k, v, r.Sequence)
	}
	total := walFrameOverhead + k + v
	b := make([]byte, total)
	binary.BigEndian.PutUint32(b[0:4], uint32(total))
	binary.BigEndian.PutUint32(b[4:8], uint32(total)^0xFFFFFFFF)
	binary.BigEndian.PutUint16(b[8:10], walRecordVersion)
	b[10] = kind
	b[11] = 0
	binary.BigEndian.PutUint64(b[12:20], uint64(r.Sequence))
	binary.BigEndian.PutUint16(b[20:22], uint16(k))
	binary.BigEndian.PutUint32(b[22:26], uint32(v))
	copy(b[26:], r.Key)
	copy(b[26+k:], value)
	binary.BigEndian.PutUint32(b[26+k+v:], crc32c(b[8:26+k+v]))
	return b, nil
}

// builtSegment is one prepared segment: its ID and records in file order.
type builtSegment struct {
	WalSegmentID int64         `json:"segmentId"`
	Records      []builtRecord `json:"records"`
}

// segmentBytes is the header of s followed by its frames.
func segmentBytes(s builtSegment) ([]byte, error) {
	out := walHeader(s.WalSegmentID)
	for _, r := range s.Records {
		f, err := walFrame(r)
		if err != nil {
			return nil, fmt.Errorf("segment %d: %w", s.WalSegmentID, err)
		}
		out = append(out, f...)
	}
	return out, nil
}

// buildVolume writes a prepared volume into the empty, stopped dataDir:
// lsm/{wal,sst,tmp}/, node.json, the initial manifest and the segments.
// Every file is synced and closed with its error checked, then every
// directory that got an entry is synced (CLAUDE.md §10-A3, A5). No LOCK is
// created: its existence means nothing (spec §14.1).
func buildVolume(dataDir, nodeID string, segments []builtSegment) error {
	lsm := filepath.Join(dataDir, "lsm")
	dirs := []string{lsm, filepath.Join(lsm, "wal"), filepath.Join(lsm, "sst"), filepath.Join(lsm, "tmp")}
	for _, d := range dirs {
		if err := os.Mkdir(d, 0o755); err != nil {
			return err
		}
	}
	if err := writeSynced(filepath.Join(dataDir, "node.json"), fmt.Appendf(nil, builtNodeJSONFormat, nodeID)); err != nil {
		return err
	}
	if err := writeSynced(filepath.Join(lsm, "MANIFEST.json"), []byte(builtInitialManifest)); err != nil {
		return err
	}
	for _, s := range segments {
		data, err := segmentBytes(s)
		if err != nil {
			return err
		}
		if err = writeSynced(filepath.Join(dataDir, filepath.FromSlash(walRel(s.WalSegmentID))), data); err != nil {
			return err
		}
	}
	// Children before parents, so every new entry is durable.
	for _, d := range []string{dirs[1], dirs[2], dirs[3], lsm, dataDir} {
		if err := syncDir(d); err != nil {
			return err
		}
	}
	return nil
}

// writeSynced creates path (it must not exist), writes all of data, syncs
// and closes it.
func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	n, err := f.Write(data)
	if err == nil && n != len(data) {
		err = fmt.Errorf("short write %d of %d", n, len(data))
	}
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
