// Owner: Dimi.
//
// bloom.go is the Bloom filter of one table (spec §17.5; FORMAT.md,
// "Bloom filter"). m = max(64, 10·n) bits rounded up to whole bytes, k = 7
// probes, h1 and h2 are the first two big-endian 8-byte words of
// SHA-256(key) with h2 made odd, probe i sets bit (h1 + i·h2) mod m. All
// arithmetic is uint64 (CLAUDE.md §10-D6). The reader uses the stored k
// and m, never constants, and a filter that was sized for a larger n than
// the table holds is valid (CLAUDE.md §11).

package sstable

import (
	"crypto/sha256"
	"encoding/binary"
)

type bloomFilter struct {
	hashID uint16
	k      uint16
	m      uint64 // bits, a multiple of 8
	n      uint64 // entries the filter was sized for
	bits   []byte // m/8 bytes, bit p is bits[p/8] & (1 << (p%8))
}

// bloomBits returns m for n entries: max(64, 10·n) rounded up to a
// multiple of 8. n must be within maxExpectedEntries.
func bloomBits(n int64) uint64 {
	m := uint64(10) * uint64(n)
	if m < 64 {
		m = 64
	}
	return (m + 7) / 8 * 8
}

// newBloom returns an empty filter sized for n entries.
func newBloom(n int64) *bloomFilter {
	m := bloomBits(n)
	return &bloomFilter{hashID: BloomHashSHA256, k: BloomProbes, m: m, n: uint64(n), bits: make([]byte, m/8)}
}

// bloomHashes returns h1 and h2 for key (SHA256-BE64-ODD).
func bloomHashes(key []byte) (h1, h2 uint64) {
	d := sha256.Sum256(key)
	return binary.BigEndian.Uint64(d[0:8]), binary.BigEndian.Uint64(d[8:16]) | 1
}

func (f *bloomFilter) add(key []byte) {
	h1, h2 := bloomHashes(key)
	for i := uint64(0); i < uint64(f.k); i++ {
		p := (h1 + i*h2) % f.m
		f.bits[p/8] |= 1 << (p % 8)
	}
}

// mayContain reports "maybe present" (true) or "definitely absent".
func (f *bloomFilter) mayContain(key []byte) bool {
	h1, h2 := bloomHashes(key)
	for i := uint64(0); i < uint64(f.k); i++ {
		p := (h1 + i*h2) % f.m
		if f.bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
	}
	return true
}

// encode serialises the filter region with its CRC.
func (f *bloomFilter) encode() []byte {
	b := make([]byte, 0, bloomHeaderSize+len(f.bits)+4)
	b = binary.BigEndian.AppendUint16(b, f.hashID)
	b = binary.BigEndian.AppendUint16(b, f.k)
	b = binary.BigEndian.AppendUint64(b, f.m)
	b = binary.BigEndian.AppendUint64(b, f.n)
	b = append(b, f.bits...)
	return binary.BigEndian.AppendUint32(b, checksum(b))
}

// decodeBloom validates the filter region (FORMAT.md, "Bloom filter"):
// CRC first, then hashId, k, m against n, n against the table's
// entryCount and the length of the bits. Bits are copied.
func decodeBloom(b []byte, entryCount int64) (f *bloomFilter, reason string) {
	if len(b) < minBloomLen {
		return nil, "bloom region shorter than the minimum"
	}
	body := b[:len(b)-4]
	if binary.BigEndian.Uint32(b[len(b)-4:]) != checksum(body) {
		return nil, "bloom checksum mismatch"
	}
	f = &bloomFilter{
		hashID: binary.BigEndian.Uint16(body[0:2]),
		k:      binary.BigEndian.Uint16(body[2:4]),
		m:      binary.BigEndian.Uint64(body[4:12]),
		n:      binary.BigEndian.Uint64(body[12:20]),
	}
	switch {
	case f.hashID != BloomHashSHA256:
		return nil, "unsupported bloom hash"
	case f.k < 1 || f.k > 64:
		return nil, "bloom probe count out of range"
	case f.n > maxExpectedEntries:
		return nil, "bloom expected entries out of range"
	case f.n < uint64(entryCount):
		return nil, "bloom sized for fewer entries than the table holds"
	case f.m != bloomBits(int64(f.n)):
		return nil, "bloom bit count disagrees with expected entries"
	case uint64(len(body)-bloomHeaderSize) != f.m/8:
		return nil, "bloom bits length disagrees with bit count"
	}
	f.bits = append([]byte(nil), body[bloomHeaderSize:]...)
	return f, ""
}
