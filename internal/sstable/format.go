// Owner: Dimi.
//
// format.go holds the parts of the SSTable format that concern the file as
// a whole (FORMAT.md, "SSTable"): sizes and limits, the CRC32C checksum,
// file names (sst-<20 digits>.sst and its temporary form), the 24-byte
// header, the fixed 360-byte footer, the corruption error with its stable
// category, and Meta, the validated metadata a manifest entry is filled
// from. Record and block encoding live in block.go, the Bloom filter in
// bloom.go, the shared structural walk in walk.go.

package sstable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"strconv"
	"strings"

	"dlsm/internal/record"
)

// Layout constants (FORMAT.md, "SSTable"). All integers are big-endian.
const (
	// FormatVersion is the CP1 table, the only one a standalone engine
	// writes or reads.
	FormatVersion = 1
	// FormatVersionReplicated is the table whose every record carries the
	// replication identity (CP2 §12.1, FORMAT.md "Identitet operacije u
	// SSTable zapisu"), the only one a replica engine writes or reads.
	FormatVersionReplicated = 2

	HeaderSize  = 24
	FooterSize  = 360
	headerMagic = "LSMSST01"
	footerMagic = "LSMSSTF1"

	MaxKeyLen   = record.MaxKeyLen
	MaxValueLen = record.MaxValueLen

	// recordFixedSize is every record byte except key and value: 1 kind +
	// 1 reserved + 2 key length + 4 value length + 8 sequence.
	recordFixedSize = 16
	// identitySize is the replication identity of a version 2 record:
	// partitionId u32, epoch u64, partitionSequence u64, digest 32 B. It
	// sits right after mutationSequence, so key and value move by 52.
	identitySize        = 4 + 8 + 8 + 32
	identityOffset      = 16
	recordFixedSizeRepl = recordFixedSize + identitySize // 68
	// blockFrameSize is every block byte except the records: 4 payload
	// length + 4 record count + 4 CRC.
	blockFrameSize = 12
	// BlockTargetBytes bounds the encoded records of one block unless a
	// single record is larger (spec §17.3, RECOMMENDED BASELINE).
	BlockTargetBytes = 4096
	MinBlockLen      = blockFrameSize + recordFixedSize + 1                       // 29
	MaxBlockLen      = blockFrameSize + recordFixedSize + MaxKeyLen + MaxValueLen // 262300
	// Version 2 bounds: the identity adds 52 bytes to every record.
	MinBlockLenReplicated = blockFrameSize + recordFixedSizeRepl + 1                       // 81
	MaxBlockLenReplicated = blockFrameSize + recordFixedSizeRepl + MaxKeyLen + MaxValueLen // 262352

	// partitionCount bounds partitionId in a version 2 record (PI §16.1,
	// CP2 §40.1). It mirrors protocol.PartitionCount; sstable does not
	// import the protocol package.
	partitionCount = 16

	// minIndexLen is an index with one entry for a one-byte key: 4 count
	// + (2 + 1 + 8 + 4) entry + 4 CRC.
	minIndexLen = 4 + 2 + 1 + 8 + 4 + 4 // 23
	// indexEntryFixedSize is an entry without its key bytes.
	indexEntryFixedSize = 2 + 8 + 4

	// bloomHeaderSize is hashId + k + m + n; the bits and the CRC follow.
	bloomHeaderSize = 2 + 2 + 8 + 8
	minBloomLen     = bloomHeaderSize + 8 + 4 // 32: at least 64 bits

	// BloomHashSHA256 is hashId 1: SHA256-BE64-ODD (FORMAT.md).
	BloomHashSHA256 = 1
	BloomHashName   = "SHA256-BE64-ODD"
	BloomBitOrder   = "LSB0"
	// BloomProbes is k for every table this writer produces; readers use
	// the stored k.
	BloomProbes = 7
	// maxExpectedEntries bounds n so that 10·n cannot overflow and the
	// filter cannot be sized beyond any real table.
	maxExpectedEntries = 1 << 40

	minFileSize = HeaderSize + MinBlockLen + minIndexLen + minBloomLen + FooterSize
)

// Fatal categories this package reports (CLAUDE.md §10-G13). The SST-006
// names are from spec §29.4; HEADER is the team's name for the SSTable
// header, which §29.4 does not name (FORMAT.md, "Redosled provera").
const (
	CategoryHeader          = "HEADER"
	CategoryDataBlock       = "DATA_BLOCK"
	CategoryIndex           = "INDEX"
	CategoryBloom           = "BLOOM"
	CategoryFooter          = "FOOTER"
	CategoryTruncatedRegion = "TRUNCATED_REGION"
)

// Maintenance phases the builder reports from Finalize (spec §24).
const (
	PhaseSyncOutput     = "SYNC_OUTPUT"
	PhaseFinalizeOutput = "FINALIZE_OUTPUT"
)

// Failpoints of the finalize protocol (CLAUDE.md §6).
const (
	fpBeforeSync    = "sstable.after-write.before-sync"
	fpBeforeRename  = "sstable.after-sync.before-rename"
	fpBeforeDirSync = "sstable.after-rename.before-directory-sync"
)

// layout is what a format version changes in a table: the fixed part of a
// record and the block length bounds that follow from it. The header, the
// index, the Bloom filter and the footer have the same shape in every
// version; only their version fields differ.
type layout struct {
	version     uint16
	fixedSize   int // record bytes before the key
	minBlockLen int64
	maxBlockLen int64
}

var (
	layoutV1 = layout{FormatVersion, recordFixedSize, MinBlockLen, MaxBlockLen}
	layoutV2 = layout{FormatVersionReplicated, recordFixedSizeRepl, MinBlockLenReplicated, MaxBlockLenReplicated}
)

// layoutFor returns the layout of a supported format version.
func layoutFor(version uint16) (layout, bool) {
	switch version {
	case FormatVersion:
		return layoutV1, true
	case FormatVersionReplicated:
		return layoutV2, true
	}
	return layout{}, false
}

// Format is the table format of one engine profile (FORMAT.md, "Identitet
// operacije u SSTable zapisu"): the only version it writes and the only one
// it reads. Standalone is version 1, the CP1 table, whose records carry no
// identity; Replicated is version 2, whose every record carries
// record.Replication. A table of the other version is CORRUPT (FOOTER,
// "unsupported format version") and is never read by guessing (I7). The
// package-level NewBuilder, Open, OpenSized, Validate and Inspect are
// Standalone's. The zero Format is no version and is refused.
type Format struct{ version uint16 }

var (
	Standalone = Format{FormatVersion}
	Replicated = Format{FormatVersionReplicated}
)

// FormatFor returns Replicated for a replica engine and Standalone for a
// standalone one (engine.Config.Replica).
func FormatFor(replica bool) Format {
	if replica {
		return Replicated
	}
	return Standalone
}

// Version returns the format version this Format writes and reads.
func (f Format) Version() uint16 { return f.version }

func (f Format) layout() (layout, error) {
	l, ok := layoutFor(f.version)
	if !ok {
		return layout{}, fmt.Errorf("sstable: unsupported format version %d", f.version)
	}
	return l, nil
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// checksum is CRC32C (Castagnoli), not the IEEE polynomial.
func checksum(b []byte) uint32 {
	return crc32.Checksum(b, castagnoli)
}

// ErrEmptyInput: a builder that received no record produces no table
// (spec §17.5; CLAUDE.md §10-E12).
var ErrEmptyInput = errors.New("sstable: no records were added")

// CorruptionError describes bytes that are present but invalid, a region
// outside the real file, or a short read. Code is the stable category for
// lastFatalError.code and the log field "category"; Category exposes it
// (internal/engine/contracts.go). StorageIO marks it for the API layer:
// corruption met while serving a request is 500 STORAGE_IO, never
// NOT_FOUND (I7). File is the base name, never an absolute path
// (CLAUDE.md §10-A15).
type CorruptionError struct {
	Code   string
	File   string
	Region string // header, footer, index, bloom, block
	Offset int64  // file offset of the region or block
	Reason string
}

func (e *CorruptionError) Error() string {
	return fmt.Sprintf("sstable %s: %s in %s at offset %d: %s", e.File, e.Code, e.Region, e.Offset, e.Reason)
}

// Category returns the stable fatal category.
func (e *CorruptionError) Category() string { return e.Code }

// StorageIO marks corruption as a storage failure for the API layer.
func (e *CorruptionError) StorageIO() bool { return true }

// Meta is the validated metadata of one table, as the walk computed it
// from the file. A manifest entry is filled only from it (CLAUDE.md
// §10-D17). Keys are strings because keys are ASCII (spec §4).
type Meta struct {
	TableID     int64
	File        string // final name, sst-<tableId, 20 digits>.sst
	MinKey      string
	MaxKey      string
	MinSequence int64
	MaxSequence int64
	EntryCount  int64 // tombstones and empty values included
	SizeBytes   int64
	BlockCount  int64
}

// TableFileName returns "sst-<20 digits>.sst" for tableID.
func TableFileName(tableID int64) string {
	return fmt.Sprintf("sst-%020d.sst", tableID)
}

// TempTableFileName returns "sst-<20 digits>.sst.tmp", the name a table
// has in lsm/tmp/ while it is built.
func TempTableFileName(tableID int64) string {
	return TableFileName(tableID) + ".tmp"
}

// ParseTableFileName returns the tableId of a final or temporary table
// file name; ok is false for any other name.
func ParseTableFileName(name string) (tableID int64, ok bool) {
	name, _ = strings.CutSuffix(name, ".tmp")
	digits, found := strings.CutPrefix(name, "sst-")
	if !found {
		return 0, false
	}
	digits, found = strings.CutSuffix(digits, ".sst")
	if !found || len(digits) != 20 {
		return 0, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	id, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || id < 1 {
		return 0, false
	}
	return id, true
}

// encodeHeader returns the 24-byte header of a table of the given version.
func encodeHeader(tableID int64, version uint16) []byte {
	b := make([]byte, HeaderSize)
	copy(b[0:8], headerMagic)
	binary.BigEndian.PutUint16(b[8:10], version)
	binary.BigEndian.PutUint16(b[10:12], 0)
	binary.BigEndian.PutUint64(b[12:20], uint64(tableID))
	binary.BigEndian.PutUint32(b[20:24], checksum(b[0:20]))
	return b
}

// decodeHeader validates the header against the tableId and the version
// the footer carries. The CRC is checked before the fields.
func decodeHeader(b []byte, tableID int64, version uint16) (reason string) {
	if len(b) != HeaderSize {
		return "header incomplete"
	}
	if binary.BigEndian.Uint32(b[20:24]) != checksum(b[0:20]) {
		return "header checksum mismatch"
	}
	if string(b[0:8]) != headerMagic {
		return "bad header magic"
	}
	if binary.BigEndian.Uint16(b[8:10]) != version {
		return "unsupported format version in header"
	}
	if binary.BigEndian.Uint16(b[10:12]) != 0 {
		return "header reserved field not zero"
	}
	if id := binary.BigEndian.Uint64(b[12:20]); id != uint64(tableID) {
		return "header tableId differs from footer"
	}
	return ""
}

// footer is the decoded fixed footer (FORMAT.md, "Footer").
type footer struct {
	version     uint16
	tableID     int64
	dataOffset  int64
	dataLength  int64
	indexOffset int64
	indexLength int64
	bloomOffset int64
	bloomLength int64
	blockCount  int64
	entryCount  int64
	minSequence int64
	maxSequence int64
	minKey      []byte
	maxKey      []byte
}

// Footer field offsets.
const (
	fTableID     = 4
	fDataOffset  = 12
	fDataLength  = 20
	fIndexOffset = 28
	fIndexLength = 36
	fBloomOffset = 44
	fBloomLength = 52
	fBlockCount  = 60
	fEntryCount  = 64
	fMinSequence = 72
	fMaxSequence = 80
	fMinKeyLen   = 88
	fMinKey      = 90
	fMaxKeyLen   = 218
	fMaxKey      = 220
	fCRC         = 348
	fMagic       = 352
)

func encodeFooter(f footer) []byte {
	b := make([]byte, FooterSize)
	binary.BigEndian.PutUint16(b[0:2], f.version)
	binary.BigEndian.PutUint16(b[2:4], 0)
	binary.BigEndian.PutUint64(b[fTableID:], uint64(f.tableID))
	binary.BigEndian.PutUint64(b[fDataOffset:], uint64(f.dataOffset))
	binary.BigEndian.PutUint64(b[fDataLength:], uint64(f.dataLength))
	binary.BigEndian.PutUint64(b[fIndexOffset:], uint64(f.indexOffset))
	binary.BigEndian.PutUint64(b[fIndexLength:], uint64(f.indexLength))
	binary.BigEndian.PutUint64(b[fBloomOffset:], uint64(f.bloomOffset))
	binary.BigEndian.PutUint64(b[fBloomLength:], uint64(f.bloomLength))
	binary.BigEndian.PutUint32(b[fBlockCount:], uint32(f.blockCount))
	binary.BigEndian.PutUint64(b[fEntryCount:], uint64(f.entryCount))
	binary.BigEndian.PutUint64(b[fMinSequence:], uint64(f.minSequence))
	binary.BigEndian.PutUint64(b[fMaxSequence:], uint64(f.maxSequence))
	binary.BigEndian.PutUint16(b[fMinKeyLen:], uint16(len(f.minKey)))
	copy(b[fMinKey:fMinKey+MaxKeyLen], f.minKey)
	binary.BigEndian.PutUint16(b[fMaxKeyLen:], uint16(len(f.maxKey)))
	copy(b[fMaxKey:fMaxKey+MaxKeyLen], f.maxKey)
	binary.BigEndian.PutUint32(b[fCRC:], checksum(b[0:fCRC]))
	copy(b[fMagic:], footerMagic)
	return b
}

// decodeFooter validates the footer of a file of fileSize bytes: magic,
// CRC, version (it must be the one the reader's profile reads), reserved,
// region bounds and adjacency, statistics and key bounds (FORMAT.md,
// "Footer"). It returns a non-empty reason on failure.
func decodeFooter(b []byte, fileSize int64, version uint16) (f footer, reason string) {
	if len(b) != FooterSize {
		return f, "footer incomplete"
	}
	if string(b[fMagic:]) != footerMagic {
		return f, "bad footer magic"
	}
	if binary.BigEndian.Uint32(b[fCRC:]) != checksum(b[0:fCRC]) {
		return f, "footer checksum mismatch"
	}
	if binary.BigEndian.Uint16(b[0:2]) != version {
		return f, "unsupported format version"
	}
	f.version = version
	if binary.BigEndian.Uint16(b[2:4]) != 0 {
		return f, "footer reserved field not zero"
	}
	u64 := func(off int) (int64, bool) {
		v := binary.BigEndian.Uint64(b[off:])
		return int64(v), v <= math.MaxInt64
	}
	var ok bool
	fields := []struct {
		dst  *int64
		off  int
		name string
	}{
		{&f.tableID, fTableID, "tableId"}, {&f.dataOffset, fDataOffset, "dataOffset"},
		{&f.dataLength, fDataLength, "dataLength"}, {&f.indexOffset, fIndexOffset, "indexOffset"},
		{&f.indexLength, fIndexLength, "indexLength"}, {&f.bloomOffset, fBloomOffset, "bloomOffset"},
		{&f.bloomLength, fBloomLength, "bloomLength"}, {&f.entryCount, fEntryCount, "entryCount"},
		{&f.minSequence, fMinSequence, "minSequence"}, {&f.maxSequence, fMaxSequence, "maxSequence"},
	}
	for _, fl := range fields {
		if *fl.dst, ok = u64(fl.off); !ok {
			return f, fl.name + " out of range"
		}
	}
	f.blockCount = int64(binary.BigEndian.Uint32(b[fBlockCount:]))
	switch {
	case f.tableID < 1:
		return f, "tableId out of range"
	case f.dataOffset != HeaderSize:
		return f, "dataOffset is not the header size"
	case f.dataLength < MinBlockLen:
		return f, "dataLength too small"
	case f.indexOffset != HeaderSize+f.dataLength:
		return f, "index region is not adjacent to the data region"
	case f.indexLength < minIndexLen:
		return f, "indexLength too small"
	case f.bloomOffset != f.indexOffset+f.indexLength:
		return f, "bloom region is not adjacent to the index region"
	case f.bloomLength < minBloomLen:
		return f, "bloomLength too small"
	case f.bloomOffset+f.bloomLength != fileSize-FooterSize:
		return f, "regions do not end at the footer"
	case f.blockCount < 1:
		return f, "blockCount is zero"
	case f.entryCount < f.blockCount:
		return f, "entryCount smaller than blockCount"
	case f.minSequence < 1:
		return f, "minSequence out of range"
	case f.maxSequence < f.minSequence:
		return f, "maxSequence smaller than minSequence"
	}
	minLen := int(binary.BigEndian.Uint16(b[fMinKeyLen:]))
	maxLen := int(binary.BigEndian.Uint16(b[fMaxKeyLen:]))
	if minLen < 1 || minLen > MaxKeyLen || maxLen < 1 || maxLen > MaxKeyLen {
		return f, "key length out of range"
	}
	f.minKey = append([]byte(nil), b[fMinKey:fMinKey+minLen]...)
	f.maxKey = append([]byte(nil), b[fMaxKey:fMaxKey+maxLen]...)
	if !record.ValidKey(f.minKey) || !record.ValidKey(f.maxKey) {
		return f, "invalid key in footer"
	}
	switch c := record.Compare(f.minKey, f.maxKey); {
	case c > 0:
		return f, "minKey greater than maxKey"
	case c == 0 && f.entryCount != 1, c < 0 && f.entryCount == 1:
		return f, "key range contradicts entryCount"
	}
	return f, ""
}

// meta builds Meta from a validated footer.
func (f footer) meta(fileSize int64) Meta {
	return Meta{
		TableID:     f.tableID,
		File:        TableFileName(f.tableID),
		MinKey:      string(f.minKey),
		MaxKey:      string(f.maxKey),
		MinSequence: f.minSequence,
		MaxSequence: f.maxSequence,
		EntryCount:  f.entryCount,
		SizeBytes:   fileSize,
		BlockCount:  f.blockCount,
	}
}
