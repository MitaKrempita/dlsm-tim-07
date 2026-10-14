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
)

// Frame layout (spec §16.3.1, FORMAT.md "Okvir zapisa"), k = key
// length, v = value length. All integers are big-endian.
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
// The CRC does not cover the length prefix; the complement protects it.

// Kind is the operation stored in a frame.
type Kind uint8

const (
	KindPut    Kind = 1
	KindDelete Kind = 2
)

// Frame is one decoded WAL record. Kind, not Value being nil or empty,
// tells a tombstone apart from an empty value: an empty PUT has
// Kind == KindPut and len(Value) == 0.
type Frame struct {
	Kind             Kind
	MutationSequence int64
	Key              []byte
	Value            []byte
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
		!validKey(f.Key),
		v > MaxValueLen,
		f.Kind == KindDelete && v != 0:
		return nil, errInvalidFrame
	}

	total := frameFixedSize + k + v
	b := make([]byte, total)
	binary.BigEndian.PutUint32(b[0:4], uint32(total))
	binary.BigEndian.PutUint32(b[4:8], ^uint32(total))
	binary.BigEndian.PutUint16(b[8:10], RecordVersion)
	b[10] = byte(f.Kind)
	b[11] = 0
	binary.BigEndian.PutUint64(b[12:20], uint64(f.MutationSequence))
	binary.BigEndian.PutUint16(b[20:22], uint16(k))
	binary.BigEndian.PutUint32(b[22:26], uint32(v))
	copy(b[keyOffset:], f.Key)
	copy(b[keyOffset+k:], f.Value)
	crcAt := keyOffset + k + v
	binary.BigEndian.PutUint32(b[crcAt:], checksum(b[bodyOffset:crcAt]))
	return b, nil
}

// checkLengthPrefix validates the 8-byte protected length header and
// returns totalFrameLength. A non-empty reason means corruption: the two
// copies disagree or the length is outside what any valid frame can be.
// Only after this passes may the caller compare the length to EOF or
// allocate a buffer of that size.
func checkLengthPrefix(p []byte) (total uint32, reason string) {
	total = binary.BigEndian.Uint32(p[0:4])
	if binary.BigEndian.Uint32(p[4:8]) != ^total {
		return 0, "frame length complement mismatch"
	}
	if total < MinFrameLen || total > MaxFrameLen {
		return 0, "frame length out of bounds"
	}
	return total, ""
}

// decodeFrame validates a complete frame whose length prefix already
// passed checkLengthPrefix and whose len(b) == totalFrameLength. Checks
// run in the order of CLAUDE.md §10-B10 and FORMAT.md: key and value
// length ranges and inner lengths, then version, kind, reserved byte,
// DELETE value, sequence range and key, then the CRC last. The returned
// Key and Value alias b.
func decodeFrame(b []byte) (f Frame, reason string) {
	total := len(b)
	k := int(binary.BigEndian.Uint16(b[20:22]))
	v := binary.BigEndian.Uint32(b[22:26])
	if k < 1 || k > MaxKeyLen {
		return Frame{}, "key length out of range"
	}
	if v > MaxValueLen {
		return Frame{}, "value length out of range"
	}
	if frameFixedSize+k+int(v) != total {
		return Frame{}, "inner lengths do not match totalFrameLength"
	}

	kind := Kind(b[10])
	switch {
	case binary.BigEndian.Uint16(b[8:10]) != RecordVersion:
		return Frame{}, "unsupported record version"
	case kind != KindPut && kind != KindDelete:
		return Frame{}, "unknown record kind"
	case b[11] != 0:
		return Frame{}, "record reserved byte not zero"
	case kind == KindDelete && v != 0:
		return Frame{}, "DELETE frame has a value"
	}
	seq := binary.BigEndian.Uint64(b[12:20])
	if seq == 0 || seq > math.MaxInt64 {
		return Frame{}, "mutation sequence out of range"
	}
	key := b[keyOffset : keyOffset+k]
	if !validKey(key) {
		return Frame{}, "invalid key bytes"
	}

	crcAt := keyOffset + k + int(v)
	if binary.BigEndian.Uint32(b[crcAt:]) != checksum(b[bodyOffset:crcAt]) {
		return Frame{}, "record checksum mismatch"
	}
	return Frame{
		Kind:             kind,
		MutationSequence: int64(seq),
		Key:              key,
		Value:            b[keyOffset+k : crcAt],
	}, ""
}

// validKey reports whether key is 1..128 bytes of [A-Za-z0-9._~-].
// TODO: replace with record.ValidateKey once internal/record exists.
func validKey(key []byte) bool {
	if len(key) < 1 || len(key) > MaxKeyLen {
		return false
	}
	for _, c := range key {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '_', c == '~', c == '-':
		default:
			return false
		}
	}
	return true
}
