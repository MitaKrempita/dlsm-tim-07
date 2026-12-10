// Owner: Paja.
//
// format.go holds the parts of the WAL format that concern a segment file
// as a whole: size limits for frames, the CRC32C checksum, segment file
// names (wal-<20 digits>.log), and the 24-byte segment header. A header
// is trusted only if its CRC is valid and its walSegmentId matches the
// file name; anything else is corruption, never a torn tail, because a
// segment reaches wal/ only after its full header was synced (spec §16.1).
// Frame encoding lives in frame.go, segment scanning in scan.go.

package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"strconv"
	"strings"
)

// Segment header layout (spec §16.3.1, FORMAT.md "Zaglavlje segmenta").
// All integers are big-endian.
//
//	offset size field
//	0      8    magic "LSMWAL01"
//	8      2    file format version (u16) = 1
//	10     2    reserved (u16) = 0
//	12     8    walSegmentId (u64), must match the file name
//	20     4    CRC32C over bytes 0..19
const (
	HeaderSize    = 24
	FormatVersion = 1
	headerMagic   = "LSMWAL01"
)

// Frame layout limits (spec §16.3.1, FORMAT.md "Okvir zapisa").
const (
	// RecordVersion is the CP1 record, the only one a standalone engine
	// writes or reads.
	RecordVersion = 1
	// RecordVersionReplicated is the record with the replication identity
	// (CP2 §12.1, FORMAT.md "Identitet operacije u CP1 WAL zapisu"), the
	// only one a replica engine writes or reads.
	RecordVersionReplicated = 2

	MaxKeyLen   = 128
	MaxValueLen = 262144

	// lengthPrefixSize is the protected length header: totalFrameLength
	// followed by its bitwise complement. A reader checks these 8 bytes
	// before trusting the length for any allocation.
	lengthPrefixSize = 8
	// frameFixedSize is every frame byte except key and value:
	// 4 length + 4 complement + 2 version + 1 kind + 1 reserved
	// + 8 sequence + 2 key length + 4 value length + 4 CRC.
	frameFixedSize = 30
	// bodyOffset is where the CRC-covered part starts (record version).
	bodyOffset = 8
	// keyOffset is where the key bytes start.
	keyOffset = 26

	MinFrameLen = frameFixedSize + 1                       // 31: key has at least one byte
	MaxFrameLen = frameFixedSize + MaxKeyLen + MaxValueLen // 262302

	// identitySize is the replication identity of a version 2 record:
	// partitionId u32, epoch u64, partitionSequence u64, digest 32 B. It
	// sits right after mutationSequence, so key and value move by 52.
	identitySize       = 4 + 8 + 8 + 32
	identityOffset     = 20
	frameFixedSizeRepl = frameFixedSize + identitySize // 82

	MinFrameLenReplicated = frameFixedSizeRepl + 1                       // 83
	MaxFrameLenReplicated = frameFixedSizeRepl + MaxKeyLen + MaxValueLen // 262354

	// partitionCount bounds partitionId in a version 2 record (PI §16.1,
	// CP2 §40.1). It mirrors protocol.PartitionCount; wal does not import
	// the protocol package.
	partitionCount = 16
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// checksum is CRC32C (Castagnoli), not the IEEE polynomial.
func checksum(b []byte) uint32 {
	return crc32.Checksum(b, castagnoli)
}

// Corruption categories (spec §27, CLAUDE.md §10-G13; mapping in
// FORMAT.md "Redosled provera pri čitanju i klasifikacija"). They become
// lastFatalError.code and the log field "category", and tests compare
// them, so the names never change. WAL_FRAME, WAL_LENGTH_GUARD and
// CHECKSUM come from CP1-WAL-003; WAL_SEQUENCE_ORDER is the team's name
// (CP1-WAL-007). internal/engine/errors.go holds the same strings; wal
// cannot import engine.
const (
	// CategoryWALFrame: a field check failed behind a valid length (and,
	// for a header, a valid CRC), or the segment header is shorter than
	// 24 bytes.
	CategoryWALFrame = "WAL_FRAME"
	// CategoryWALLengthGuard: the protected length failed its complement
	// or is outside the bounds of the expected record version (31..262302
	// for version 1, 83..262354 for version 2).
	CategoryWALLengthGuard = "WAL_LENGTH_GUARD"
	// CategoryChecksum: the CRC32C of a segment header or a frame failed.
	CategoryChecksum = "CHECKSUM"
	// CategoryWALSequenceOrder: mutationSequence is not strictly
	// increasing, within a segment (scanner) or across segments
	// (recovery).
	CategoryWALSequenceOrder = "WAL_SEQUENCE_ORDER"
)

// defect is why bytes are invalid: a stable category for machines and a
// reason for people. The zero value means the bytes passed the check.
// Each check names its own category, so rewording a reason can never
// change a category.
type defect struct {
	category string
	reason   string
}

// CorruptionError describes bytes that are present but invalid. It is
// never used for a torn tail: a torn tail is reported as a scan status,
// because it is an expected outcome of a crash, not damage. The engine
// reads the category through Category(), so wal does not import engine.
type CorruptionError struct {
	WalSegmentID int64  // segment that holds the bad bytes
	Offset       int64  // file offset of the bad header or frame
	Reason       string // human-readable cause for logs and inspect
	category     string // one of the Category* constants
}

// NewCorruption returns a CorruptionError. Recovery uses it for the
// cross-segment sequence check, with CategoryWALSequenceOrder at the
// offset of the segment's first frame (FORMAT.md).
func NewCorruption(walSegmentID, offset int64, category, reason string) *CorruptionError {
	return &CorruptionError{WalSegmentID: walSegmentID, Offset: offset, Reason: reason, category: category}
}

// Category returns the stable corruption category.
func (e *CorruptionError) Category() string { return e.category }

// Error names the segment by ID, never by path (CLAUDE.md §10-A15).
func (e *CorruptionError) Error() string {
	return fmt.Sprintf("wal segment %d corrupt at offset %d: %s: %s",
		e.WalSegmentID, e.Offset, e.category, e.Reason)
}

// SegmentFileName returns "wal-<20 digits>.log" for walSegmentId.
func SegmentFileName(walSegmentID int64) string {
	return fmt.Sprintf("wal-%020d.log", walSegmentID)
}

// ParseSegmentFileName returns the walSegmentId encoded in a final
// segment file name. ok is false for any name that is not exactly
// "wal-" + 20 decimal digits + ".log" with an ID in 1..2^63-1.
func ParseSegmentFileName(name string) (walSegmentID int64, ok bool) {
	digits, found := strings.CutPrefix(name, "wal-")
	if !found {
		return 0, false
	}
	digits, found = strings.CutSuffix(digits, ".log")
	if !found || len(digits) != 20 {
		return 0, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	walSegmentID, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || walSegmentID < 1 {
		return 0, false
	}
	return walSegmentID, true
}

// EncodeHeader returns the 24-byte header for a new segment.
func EncodeHeader(walSegmentID int64) []byte {
	b := make([]byte, HeaderSize)
	copy(b[0:8], headerMagic)
	binary.BigEndian.PutUint16(b[8:10], FormatVersion)
	binary.BigEndian.PutUint16(b[10:12], 0)
	binary.BigEndian.PutUint64(b[12:20], uint64(walSegmentID))
	binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
	return b
}

// decodeHeader validates a segment header against the walSegmentId taken
// from the file name. It returns a non-zero defect if the header is
// invalid. The CRC is checked before the fields so a damaged byte is
// reported as CHECKSUM rather than a misleading field error.
func decodeHeader(b []byte, walSegmentID int64) defect {
	if len(b) != HeaderSize {
		return defect{CategoryWALFrame, "segment header incomplete"}
	}
	if binary.BigEndian.Uint32(b[20:24]) != checksum(b[0:20]) {
		return defect{CategoryChecksum, "segment header checksum mismatch"}
	}
	if string(b[0:8]) != headerMagic {
		return defect{CategoryWALFrame, "bad segment magic"}
	}
	if binary.BigEndian.Uint16(b[8:10]) != FormatVersion {
		return defect{CategoryWALFrame, "unsupported segment format version"}
	}
	if binary.BigEndian.Uint16(b[10:12]) != 0 {
		return defect{CategoryWALFrame, "segment header reserved field not zero"}
	}
	headerID := binary.BigEndian.Uint64(b[12:20])
	if headerID == 0 || headerID > math.MaxInt64 || int64(headerID) != walSegmentID {
		return defect{CategoryWALFrame, "segment id does not match file name"}
	}
	return defect{}
}
