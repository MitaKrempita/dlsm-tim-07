// Owner: Paja.
//
// frame.go turns one mutation into a WAL frame and back. EncodeFrame
// builds the whole frame in one buffer so the writer can append it with a
// single write. Decoding is split in two on purpose: checkLengthPrefix
// validates the 8-byte protected length before anything trusts it, and
// only then does decodeFrame check the rest, with the CRC last. That
// order is what lets the scanner tell a torn tail from a corrupt frame.

package wal

import (
	"encoding/binary"
	"errors"
	"math"

	"dlsm/internal/record"
)

// Frame layout, version 1 (spec §16.3.1, FORMAT.md "Okvir zapisa"),
// k = key length, v = value length. All integers are big-endian.
//
//	offset   size field
//	0        4    totalFrameLength (u32) = 30 + k + v
//	4        4    totalFrameLength XOR 0xFFFFFFFF
//	8        2    record version (u16) = 1
//	10       1    kind: 1 = PUT, 2 = DELETE
//	11       1    reserved = 0
//	12       8    mutationSequence (u64), 1..2^63-1
//	20       2    k (u16), 1..128
//	22       4    v (u32), 0..262144; exactly 0 for DELETE
//	26       k    key bytes
//	26+k     v    value bytes
//	26+k+v   4    CRC32C over bytes 8..25+k+v
//
// Version 2 (CP2 §12.1, FORMAT.md "Identitet operacije u CP1 WAL zapisu")
// inserts the replication identity after mutationSequence and is
// otherwise the same:
//
//	20       4    partitionId (u32), 0..15
//	24       8    partitionEpoch (u64), > 0
//	32       8    partitionSequence (u64), > 0
//	40       32   operationDigest
//	72       2    k
//	74       4    v
//	78       k    key bytes
//	78+k     v    value bytes
//	78+k+v   4    CRC32C over bytes 8..77+k+v
//
// totalFrameLength is then 82 + k + v. The CRC does not cover the length
// prefix; the complement protects it.

// layout is where one record version keeps its variable fields.
type layout struct {
	version   uint16
	fixedSize int // every byte except key and value
	keyLenAt  int // k (u16), then v (u32)
	keyAt     int
	minLen    uint32
	maxLen    uint32
}

var (
	layoutV1 = layout{RecordVersion, frameFixedSize, 20, keyOffset, MinFrameLen, MaxFrameLen}
	layoutV2 = layout{RecordVersionReplicated, frameFixedSizeRepl, identityOffset + identitySize,
		identityOffset + identitySize + 6, MinFrameLenReplicated, MaxFrameLenReplicated}
)

// layoutFor returns the layout of a supported record version.
func layoutFor(version uint16) (layout, bool) {
	switch version {
	case RecordVersion:
		return layoutV1, true
	case RecordVersionReplicated:
		return layoutV2, true
	}
	return layout{}, false
}

// Kind is the operation stored in a frame.
type Kind uint8

const (
	KindPut    Kind = 1
	KindDelete Kind = 2
)

// Frame is one decoded WAL record. Kind, not Value being nil or empty,
// tells a tombstone apart from an empty value: an empty PUT has
// Kind == KindPut and len(Value) == 0.
//
// Replication is nil in a version 1 record and set in a version 2 record;
// EncodeFrame picks the version from it. A decoded identity is a fresh
// value that shares no memory with the read buffer.
type Frame struct {
	Kind             Kind
	MutationSequence int64
	Key              []byte
	Value            []byte
	Replication      *record.Replication
}

var errInvalidFrame = errors.New("wal: invalid frame for encoding")

// EncodeFrame builds the complete frame in one buffer so the writer can
// hand it to the file in a single write. Input that violates the format
// is a caller bug and is rejected before any byte is produced.
func EncodeFrame(f Frame) ([]byte, error) {
	k, v := len(f.Key), len(f.Value)
	switch {
	case f.Kind != KindPut && f.Kind != KindDelete,
		f.MutationSequence < 1,
		!record.ValidKey(f.Key),
		v > MaxValueLen,
		f.Kind == KindDelete && v != 0:
		return nil, errInvalidFrame
	}
	l := layoutV1
	if id := f.Replication; id != nil {
		if id.PartitionID >= partitionCount || id.Epoch == 0 || id.PartitionSequence == 0 {
			return nil, errInvalidFrame
		}
		l = layoutV2
	}

	total := l.fixedSize + k + v
	b := make([]byte, total)
	binary.BigEndian.PutUint32(b[0:4], uint32(total))
	binary.BigEndian.PutUint32(b[4:8], ^uint32(total))
	binary.BigEndian.PutUint16(b[8:10], l.version)
	b[10] = byte(f.Kind)
	b[11] = 0
	binary.BigEndian.PutUint64(b[12:20], uint64(f.MutationSequence))
	if id := f.Replication; id != nil {
		binary.BigEndian.PutUint32(b[20:24], id.PartitionID)
		binary.BigEndian.PutUint64(b[24:32], id.Epoch)
		binary.BigEndian.PutUint64(b[32:40], id.PartitionSequence)
		copy(b[40:72], id.Digest[:])
	}
	binary.BigEndian.PutUint16(b[l.keyLenAt:], uint16(k))
	binary.BigEndian.PutUint32(b[l.keyLenAt+2:], uint32(v))
	copy(b[l.keyAt:], f.Key)
	copy(b[l.keyAt+k:], f.Value)
	crcAt := l.keyAt + k + v
	binary.BigEndian.PutUint32(b[crcAt:], checksum(b[bodyOffset:crcAt]))
	return b, nil
}

// checkLengthPrefix validates the 8-byte protected length header and
// returns totalFrameLength. A non-zero defect (WAL_LENGTH_GUARD) means
// corruption: the two copies disagree or the length is outside what any
// valid frame of the expected version can be. Only after this passes may
// the caller compare the length to EOF or allocate a buffer of that size.
func checkLengthPrefix(p []byte, l layout) (total uint32, d defect) {
	total = binary.BigEndian.Uint32(p[0:4])
	if binary.BigEndian.Uint32(p[4:8]) != ^total {
		return 0, defect{CategoryWALLengthGuard, "frame length complement mismatch"}
	}
	if total < l.minLen || total > l.maxLen {
		return 0, defect{CategoryWALLengthGuard, "frame length out of bounds"}
	}
	return total, defect{}
}

// decodeFrame validates a complete frame of the expected version whose
// length prefix already passed checkLengthPrefix and whose len(b) ==
// totalFrameLength. Checks run in the order of CLAUDE.md §10-B10 and
// FORMAT.md: key and value length ranges and inner lengths, then version,
// kind, reserved byte, DELETE value, sequence range, the identity fields of
// version 2, and key (WAL_FRAME), then the CRC last (CHECKSUM). The
// returned Key and Value alias b.
func decodeFrame(b []byte, l layout) (f Frame, d defect) {
	total := len(b)
	k := int(binary.BigEndian.Uint16(b[l.keyLenAt:]))
	v := binary.BigEndian.Uint32(b[l.keyLenAt+2:])
	if k < 1 || k > MaxKeyLen {
		return Frame{}, defect{CategoryWALFrame, "key length out of range"}
	}
	if v > MaxValueLen {
		return Frame{}, defect{CategoryWALFrame, "value length out of range"}
	}
	if l.fixedSize+k+int(v) != total {
		return Frame{}, defect{CategoryWALFrame, "inner lengths do not match totalFrameLength"}
	}

	kind := Kind(b[10])
	switch {
	case binary.BigEndian.Uint16(b[8:10]) != l.version:
		return Frame{}, defect{CategoryWALFrame, "unsupported record version"}
	case kind != KindPut && kind != KindDelete:
		return Frame{}, defect{CategoryWALFrame, "unknown record kind"}
	case b[11] != 0:
		return Frame{}, defect{CategoryWALFrame, "record reserved byte not zero"}
	case kind == KindDelete && v != 0:
		return Frame{}, defect{CategoryWALFrame, "DELETE frame has a value"}
	}
	seq := binary.BigEndian.Uint64(b[12:20])
	if seq == 0 || seq > math.MaxInt64 {
		return Frame{}, defect{CategoryWALFrame, "mutation sequence out of range"}
	}
	var id *record.Replication
	if l.version == RecordVersionReplicated {
		id = &record.Replication{
			PartitionID:       binary.BigEndian.Uint32(b[20:24]),
			Epoch:             binary.BigEndian.Uint64(b[24:32]),
			PartitionSequence: binary.BigEndian.Uint64(b[32:40]),
		}
		copy(id.Digest[:], b[40:72])
		switch {
		case id.PartitionID >= partitionCount:
			return Frame{}, defect{CategoryWALFrame, "partitionId out of range"}
		case id.Epoch == 0:
			return Frame{}, defect{CategoryWALFrame, "partition epoch is zero"}
		case id.PartitionSequence == 0:
			return Frame{}, defect{CategoryWALFrame, "partition sequence is zero"}
		}
	}
	key := b[l.keyAt : l.keyAt+k]
	if !record.ValidKey(key) {
		return Frame{}, defect{CategoryWALFrame, "invalid key bytes"}
	}

	crcAt := l.keyAt + k + int(v)
	if binary.BigEndian.Uint32(b[crcAt:]) != checksum(b[bodyOffset:crcAt]) {
		return Frame{}, defect{CategoryChecksum, "record checksum mismatch"}
	}
	return Frame{
		Kind:             kind,
		MutationSequence: int64(seq),
		Key:              key,
		Value:            b[l.keyAt+k : crcAt],
		Replication:      id,
	}, defect{}
}
