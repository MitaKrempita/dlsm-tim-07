// Owner: Fića.
//
// rand.go turns the run seed into deterministic keys and values. Every
// generator is rand.New(rand.NewPCG(seed, PCGStream)); the global generator
// and the clock are never used (CLAUDE.md §10-K7). A generator belongs to
// one goroutine: two goroutines drawing from one generator make the order
// of draws, and so the run, depend on scheduling.

package harness

import (
	"encoding/binary"
	"math/rand/v2"
	"strconv"
)

// PCGStream is the fixed second PCG parameter for every generator of the
// suite: the ASCII bytes "dlsmcp01". Changing it changes every generated
// run, so it is documented in DESIGN.md.
const PCGStream uint64 = 0x646c736d63703031

// keyAlphabet is the full key alphabet [A-Za-z0-9._~-] (spec File 01 §18.1).
const keyAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._~-"

// MaxKeyLength and MaxValueLength are the public API limits.
const (
	MaxKeyLength   = 128
	MaxValueLength = 262144
)

// nonTextBytes are planted into every non-empty value so a value that is
// handled as text (trimmed, NUL-terminated, UTF-8 validated) is caught.
var nonTextBytes = [...]byte{0x00, 0x0a, 0x0d, 0x7f, 0x80, 0xff}

// NewRand returns the suite's generator for seed.
func NewRand(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, PCGStream))
}

// ParseSeed parses a decimal unsigned 64-bit seed.
func ParseSeed(s string) (uint64, error) {
	return strconv.ParseUint(s, 10, 64)
}

// FormatSeed formats a seed the way the report stores it (a string).
func FormatSeed(seed uint64) string {
	return strconv.FormatUint(seed, 10)
}

// Gen draws keys and values from one seeded generator.
type Gen struct {
	r *rand.Rand
}

// NewGen returns a generator for seed.
func NewGen(seed uint64) *Gen {
	return &Gen{r: NewRand(seed)}
}

// Rand exposes the underlying generator for schedule decisions, so one
// seed drives keys, values and the schedule from a single stream.
func (g *Gen) Rand() *rand.Rand {
	return g.r
}

// Key returns a valid key whose length is uniform in [minLen, maxLen],
// clamped to 1..128.
func (g *Gen) Key(minLen, maxLen int) string {
	minLen = max(1, min(minLen, MaxKeyLength))
	maxLen = max(minLen, min(maxLen, MaxKeyLength))
	n := minLen + g.r.IntN(maxLen-minLen+1)
	b := make([]byte, n)
	for i := range b {
		b[i] = keyAlphabet[g.r.IntN(len(keyAlphabet))]
	}
	return string(b)
}

// Value returns n random bytes (0 ≤ n ≤ 262144). A non-empty value always
// holds at least one non-text byte. Value(0) is the empty value, never nil
// in meaning: callers compare with bytes.Equal and keep presence separately.
func (g *Gen) Value(n int) []byte {
	n = max(0, min(n, MaxValueLength))
	// One Uint64 fills 8 bytes (little-endian; the last chunk is cut to
	// fit), so no random bits are thrown away. The layout is part of the
	// generated run: changing it changes every value for a seed.
	v := make([]byte, n)
	var chunk [8]byte
	for i := 0; i < n; i += 8 {
		binary.LittleEndian.PutUint64(chunk[:], g.r.Uint64())
		copy(v[i:], chunk[:])
	}
	if n > 0 {
		v[g.r.IntN(n)] = nonTextBytes[g.r.IntN(len(nonTextBytes))]
	}
	return v
}
