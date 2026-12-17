// Owner: Dimi.
//
// block.go encodes and decodes the three variable regions of a table
// (FORMAT.md, "SSTable"): a record inside a block, a framed data block,
// and the sparse index. Decoders validate every length against the bytes
// they were given before they slice, and report a stable reason; the
// caller turns it into a CorruptionError with the category of the region.
// The format version (layout) decides the fixed part of a record: version
// 2 carries the replication identity after mutationSequence (FORMAT.md,
// "Identitet operacije u SSTable zapisu").

package sstable

import (
	"encoding/binary"
	"math"

	"dlsm/internal/record"
)

// validateRecord checks what a record must satisfy before it is encoded in
// a table of layout l (spec §4, §6; CLAUDE.md §10-B15): a valid key, a
// known kind, a bounded value, no value for a tombstone, a sequence in
// range, and an identity exactly when the version carries one, inside its
// ranges (CP2 §12.1).
func validateRecord(r record.Record, l layout) string {
	switch {
	case !record.ValidKey(r.Key):
		return "invalid key"
	case r.Kind != record.KindPut && r.Kind != record.KindDelete:
		return "unknown record kind"
	case len(r.Value) > MaxValueLen:
		return "value too long"
	case r.Kind == record.KindDelete && len(r.Value) != 0:
		return "tombstone with a value"
	case r.MutationSequence < 1:
		return "sequence out of range"
	}
	id := r.Replication
	switch {
	case l.version == FormatVersion && id != nil:
		return "record carries a replication identity but the table format has none"
	case l.version == FormatVersionReplicated && id == nil:
		return "record without replication identity"
	case id == nil:
		return ""
	}
	return validateIdentity(id.PartitionID, id.Epoch, id.PartitionSequence)
}

// validateIdentity checks the ranges of an operation ID (CP2 §14.1): the
// digest is any 32 bytes, the protocol checks it, not the table.
func validateIdentity(partitionID uint32, epoch, partitionSequence uint64) string {
	switch {
	case partitionID >= partitionCount:
		return "partitionId out of range"
	case epoch == 0:
		return "partition epoch is zero"
	case partitionSequence == 0:
		return "partition sequence is zero"
	}
	return ""
}

// encodedRecordSize is l.fixedSize + len(key) + len(value).
func encodedRecordSize(r record.Record, l layout) int {
	return l.fixedSize + len(r.Key) + len(r.Value)
}

// appendRecord appends the encoding of r to dst (FORMAT.md, "Zapis u
// bloku"). r must have passed validateRecord for l.
func appendRecord(dst []byte, r record.Record, l layout) []byte {
	var fixed [recordFixedSizeRepl]byte
	fixed[0] = byte(r.Kind)
	fixed[1] = 0
	binary.BigEndian.PutUint16(fixed[2:4], uint16(len(r.Key)))
	binary.BigEndian.PutUint32(fixed[4:8], uint32(len(r.Value)))
	binary.BigEndian.PutUint64(fixed[8:16], uint64(r.MutationSequence))
	if l.version == FormatVersionReplicated {
		id := r.Replication
		binary.BigEndian.PutUint32(fixed[identityOffset:], id.PartitionID)
		binary.BigEndian.PutUint64(fixed[identityOffset+4:], id.Epoch)
		binary.BigEndian.PutUint64(fixed[identityOffset+12:], id.PartitionSequence)
		copy(fixed[identityOffset+20:identityOffset+identitySize], id.Digest[:])
	}
	dst = append(dst, fixed[:l.fixedSize]...)
	dst = append(dst, r.Key...)
	dst = append(dst, r.Value...)
	return dst
}

// decodeRecord decodes the record at the start of b in layout l. Key and
// Value alias b; a decoded identity is a fresh value that shares no memory
// with b. n is the number of bytes consumed. A non-empty reason means b
// does not hold a valid record.
func decodeRecord(b []byte, l layout) (r record.Record, n int, reason string) {
	if len(b) < l.fixedSize {
		return r, 0, "record header exceeds block payload"
	}
	kind := b[0]
	if b[1] != 0 {
		return r, 0, "record reserved byte not zero"
	}
	k := int(binary.BigEndian.Uint16(b[2:4]))
	v := int(binary.BigEndian.Uint32(b[4:8]))
	seq := binary.BigEndian.Uint64(b[8:16])
	switch {
	case kind != byte(record.KindPut) && kind != byte(record.KindDelete):
		return r, 0, "unknown record kind"
	case k < 1 || k > MaxKeyLen:
		return r, 0, "key length out of range"
	case v > MaxValueLen:
		return r, 0, "value length out of range"
	case kind == byte(record.KindDelete) && v != 0:
		return r, 0, "tombstone with a value"
	case seq < 1 || seq > math.MaxInt64:
		return r, 0, "sequence out of range"
	}
	var id *record.Replication
	if l.version == FormatVersionReplicated {
		id = &record.Replication{
			PartitionID:       binary.BigEndian.Uint32(b[identityOffset:]),
			Epoch:             binary.BigEndian.Uint64(b[identityOffset+4:]),
			PartitionSequence: binary.BigEndian.Uint64(b[identityOffset+12:]),
		}
		copy(id.Digest[:], b[identityOffset+20:identityOffset+identitySize])
		if reason := validateIdentity(id.PartitionID, id.Epoch, id.PartitionSequence); reason != "" {
			return r, 0, reason
		}
	}
	n = l.fixedSize + k + v
	if len(b) < n {
		return r, 0, "record exceeds block payload"
	}
	r = record.Record{
		Key:              b[l.fixedSize : l.fixedSize+k],
		MutationSequence: int64(seq),
		Kind:             record.Kind(kind),
		Value:            b[l.fixedSize+k : n],
		Replication:      id,
	}
	if !record.ValidKey(r.Key) {
		return r, 0, "invalid key"
	}
	return r, n, ""
}

// encodeBlock frames payload (count encoded records) as one data block:
// payload length, record count, payload, CRC32C over all of it.
func encodeBlock(payload []byte, count int) []byte {
	b := make([]byte, 0, blockFrameSize+len(payload))
	b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
	b = binary.BigEndian.AppendUint32(b, uint32(count))
	b = append(b, payload...)
	return binary.BigEndian.AppendUint32(b, checksum(b))
}

// decodeBlock validates a framed block read from the file and decodes its
// records in layout l (FORMAT.md, "Blok podataka"): payload length against
// the frame, CRC before any record is looked at, record count, each
// record, strictly ascending keys inside the block and against prev (the
// last key of the previous block, nil for the first), and the first key
// against the index entry. Returned records alias frame.
func decodeBlock(frame []byte, firstKey, prev []byte, l layout) (recs []record.Record, reason string) {
	if int64(len(frame)) < l.minBlockLen {
		return nil, "block shorter than the minimum"
	}
	payloadLen := int(binary.BigEndian.Uint32(frame[0:4]))
	if payloadLen != len(frame)-blockFrameSize {
		return nil, "payload length disagrees with block length"
	}
	count := binary.BigEndian.Uint32(frame[4:8])
	body := frame[:len(frame)-4]
	if binary.BigEndian.Uint32(frame[len(frame)-4:]) != checksum(body) {
		return nil, "block checksum mismatch"
	}
	if count < 1 {
		return nil, "block record count is zero"
	}
	payload := frame[8 : 8+payloadLen]
	// count comes from the file: the capacity is bounded by what the
	// payload can hold (CLAUDE.md §10-A10); the loop checks the exact count.
	recs = make([]record.Record, 0, min(int(count), payloadLen/(l.fixedSize+1)))
	for len(payload) > 0 {
		if uint32(len(recs)) == count {
			return nil, "payload holds more records than the block count"
		}
		r, n, reason := decodeRecord(payload, l)
		if reason != "" {
			return nil, reason
		}
		if prev != nil && record.Compare(prev, r.Key) >= 0 {
			return nil, "keys are not strictly ascending"
		}
		prev = r.Key
		recs = append(recs, r)
		payload = payload[n:]
	}
	if uint32(len(recs)) != count {
		return nil, "payload holds fewer records than the block count"
	}
	if firstKey != nil && record.Compare(recs[0].Key, firstKey) != 0 {
		return nil, "first key differs from the index entry"
	}
	return recs, ""
}

// indexEntry is one sparse index entry: the first key of a block, its
// file offset and its framed length.
type indexEntry struct {
	firstKey []byte
	offset   int64
	length   int64
}

// encodeIndex serialises the sparse index region with its CRC.
func encodeIndex(entries []indexEntry) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(entries)))
	for _, e := range entries {
		b = binary.BigEndian.AppendUint16(b, uint16(len(e.firstKey)))
		b = append(b, e.firstKey...)
		b = binary.BigEndian.AppendUint64(b, uint64(e.offset))
		b = binary.BigEndian.AppendUint32(b, uint32(e.length))
	}
	return binary.BigEndian.AppendUint32(b, checksum(b))
}

// decodeIndex validates the index region against the footer (FORMAT.md,
// "Retki indeks"): CRC first, then the entry count, strictly ascending
// valid keys, adjacent block offsets from the header to the end of the
// data region and block lengths within the bounds of layout l. Keys are
// copied.
func decodeIndex(b []byte, f footer, l layout) (entries []indexEntry, reason string) {
	if len(b) < minIndexLen {
		return nil, "index shorter than the minimum"
	}
	body := b[:len(b)-4]
	if binary.BigEndian.Uint32(b[len(b)-4:]) != checksum(body) {
		return nil, "index checksum mismatch"
	}
	count := int64(binary.BigEndian.Uint32(body[0:4]))
	if count != f.blockCount {
		return nil, "index entry count differs from blockCount"
	}
	rest := body[4:]
	entries = make([]indexEntry, 0, min(count, int64(len(rest)/(indexEntryFixedSize+1))))
	next := int64(HeaderSize)
	var prev []byte
	for i := int64(0); i < count; i++ {
		if len(rest) < 2 {
			return nil, "index entry exceeds region"
		}
		k := int(binary.BigEndian.Uint16(rest[0:2]))
		if k < 1 || k > MaxKeyLen || len(rest) < indexEntryFixedSize+k {
			return nil, "index entry key length out of range"
		}
		key := append([]byte(nil), rest[2:2+k]...)
		off := binary.BigEndian.Uint64(rest[2+k:])
		length := int64(binary.BigEndian.Uint32(rest[10+k:]))
		rest = rest[indexEntryFixedSize+k:]
		switch {
		case !record.ValidKey(key):
			return nil, "invalid key in index"
		case prev != nil && record.Compare(prev, key) >= 0:
			return nil, "index keys are not strictly ascending"
		case off > math.MaxInt64 || int64(off) != next:
			return nil, "block offset is not adjacent to the previous block"
		case length < l.minBlockLen || length > l.maxBlockLen:
			return nil, "block length out of range"
		}
		entries = append(entries, indexEntry{firstKey: key, offset: next, length: length})
		next += length
		prev = key
	}
	if len(rest) != 0 {
		return nil, "index region has trailing bytes"
	}
	if next != HeaderSize+f.dataLength {
		return nil, "blocks do not end at the end of the data region"
	}
	return entries, ""
}

// blockFor returns the index of the last entry whose first key is not
// greater than key, or -1 when key is below the first entry (spec §17.4).
func blockFor(entries []indexEntry, key []byte) int {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if record.Compare(entries[mid].firstKey, key) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}
