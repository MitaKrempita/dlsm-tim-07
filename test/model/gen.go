package model

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"dlsm/test/harness"
)

// OpKind is the kind of one generated client operation.
type OpKind int

const (
	OpPut OpKind = iota
	OpDelete
	OpGet
	OpScan
)

func (k OpKind) String() string {
	switch k {
	case OpPut:
		return "PUT"
	case OpDelete:
		return "DELETE"
	case OpGet:
		return "GET"
	case OpScan:
		return "SCAN"
	}
	return fmt.Sprintf("OpKind(%d)", int(k))
}

// Op is one generated client operation. Index counts generated operations
// from 0 (spec §29.6 MDL-001 "indeks operacije počev od nule"); it is not
// the request ID index, which also counts the scenario's other public
// calls. Key is set for PUT, DELETE and GET; Value only for PUT, and is
// never nil there (an empty value is []byte{}); Start, End and Limit only
// for SCAN.
type Op struct {
	Index      int
	Kind       OpKind
	Key        string
	Value      []byte
	Start, End string
	Limit      int
}

// Mix is the distribution of operation kinds in percent; the four weights
// are non-negative and sum to 100.
type Mix struct{ Put, Delete, Get, Scan int }

// DefaultMix is the recommended distribution of spec §29.6 MDL-001.
var DefaultMix = Mix{Put: 45, Delete: 20, Get: 20, Scan: 15}

// GenConfig configures OpGen. Every field is a staff variation of spec §30
// (distribution, key space, value size distribution).
type GenConfig struct {
	Mix           Mix
	KeySpace      int // number of distinct keys, at least MinKeySpace
	MaxValueBytes int // largest generated value, 1..harness.MaxValueLength
}

// MinKeySpace is the minimum key space of spec §29.6 MDL-001.
const MinKeySpace = 512

// ScanCeiling is a valid key greater than every key of every key space:
// 128 bytes of '~', the largest byte of the alphabet, at the largest
// length. A SCAN up to it covers the whole key space.
var ScanCeiling = strings.Repeat("~", harness.MaxKeyLength)

// DefaultGenConfig returns the spec's recommended configuration.
func DefaultGenConfig() GenConfig {
	return GenConfig{Mix: DefaultMix, KeySpace: MinKeySpace, MaxValueBytes: harness.MaxValueLength}
}

// Shape of the generated values, in percent of PUTs: empty, a repeat of
// an earlier value, 1..64 bytes, 65..4096 bytes, and over 4 KiB (one in
// ten of those is exactly MaxValueBytes). Every new non-empty value holds
// a non-text byte (harness.Gen.Value). Changing these changes every run.
const (
	pctEmpty  = 10
	pctRepeat = 15
	pctSmall  = 40
	pctMedium = 30
	// the remaining 5% are large
	repeatPool = 32 // recent non-empty values a repeat draws from
)

// OpGen generates a seeded sequence of client operations over a fixed
// key space. All draws come from one harness.Gen, so the same seed and
// configuration give the same key space and the same operations
// (spec §29.6 "Zahtev ponovljivosti"). Like the Gen it draws from, it
// belongs to one goroutine.
type OpGen struct {
	g     *harness.Gen
	cfg   GenConfig
	keys  []string // sorted by compareKeys
	pool  [][]byte // recent non-empty values, at most repeatPool
	index int
}

// NewOpGen returns a generator drawing from g; building the key space is
// the first use of g. The scenario passes the same g on to its schedule
// decisions, so one seed drives the whole run.
func NewOpGen(g *harness.Gen, cfg GenConfig) (*OpGen, error) {
	m := cfg.Mix
	if m.Put < 0 || m.Delete < 0 || m.Get < 0 || m.Scan < 0 || m.Put+m.Delete+m.Get+m.Scan != 100 {
		return nil, fmt.Errorf("model: mix %+v must be non-negative and sum to 100", m)
	}
	if cfg.KeySpace < MinKeySpace {
		return nil, fmt.Errorf("model: key space %d below %d", cfg.KeySpace, MinKeySpace)
	}
	if cfg.MaxValueBytes < 1 || cfg.MaxValueBytes > harness.MaxValueLength {
		return nil, fmt.Errorf("model: max value %d outside 1..%d", cfg.MaxValueBytes, harness.MaxValueLength)
	}
	o := &OpGen{g: g, cfg: cfg}
	o.keys = o.keySpace()
	return o, nil
}

// keySpace draws cfg.KeySpace distinct keys. It always holds "." and ".."
// (which http.ServeMux would redirect, CLAUDE.md §10-I1), a 127-byte key
// of '~' and a random 128-byte key; the rest are 1..16 bytes long, so
// short keys share prefixes and scans cut between them.
func (o *OpGen) keySpace() []string {
	seen := map[string]bool{ScanCeiling: true} // never a key
	keys := make([]string, 0, o.cfg.KeySpace)
	add := func(k string) {
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	add(".")
	add("..")
	add(strings.Repeat("~", harness.MaxKeyLength-1))
	for len(keys) < 4 {
		add(o.g.Key(harness.MaxKeyLength, harness.MaxKeyLength))
	}
	for len(keys) < o.cfg.KeySpace {
		add(o.g.Key(1, 16))
	}
	slices.SortFunc(keys, compareKeys)
	return keys
}

// Keys returns a copy of the key space in byte order. The final oracle
// reads every one of them (spec §29.6 MDL-001).
func (o *OpGen) Keys() []string { return slices.Clone(o.keys) }

// Next returns the next operation.
func (o *OpGen) Next() Op {
	r := o.g.Rand()
	op := Op{Index: o.index}
	o.index++
	m := o.cfg.Mix
	switch p := r.IntN(100); {
	case p < m.Put:
		op.Kind, op.Key, op.Value = OpPut, o.key(), o.value()
	case p < m.Put+m.Delete:
		op.Kind, op.Key = OpDelete, o.key()
	case p < m.Put+m.Delete+m.Get:
		op.Kind, op.Key = OpGet, o.key()
	default:
		op.Kind = OpScan
		op.Start, op.End, op.Limit = o.scan()
	}
	return op
}

func (o *OpGen) key() string { return o.keys[o.g.Rand().IntN(len(o.keys))] }

// value draws a PUT value by the shape above.
func (o *OpGen) value() []byte {
	r := o.g.Rand()
	c := r.IntN(100)
	if c < pctEmpty {
		return []byte{}
	}
	if c < pctEmpty+pctRepeat && len(o.pool) > 0 {
		return bytes.Clone(o.pool[r.IntN(len(o.pool))])
	}
	var lo, hi int
	switch {
	case c < pctEmpty+pctRepeat+pctSmall: // also a repeat with an empty pool
		lo, hi = 1, 64
	case c < pctEmpty+pctRepeat+pctSmall+pctMedium:
		lo, hi = 65, 4096
	case r.IntN(10) == 0:
		lo, hi = o.cfg.MaxValueBytes, o.cfg.MaxValueBytes
	default:
		lo, hi = 4097, o.cfg.MaxValueBytes
	}
	hi = min(hi, o.cfg.MaxValueBytes)
	lo = min(lo, hi)
	v := o.g.Value(lo + r.IntN(hi-lo+1))
	if len(o.pool) == repeatPool {
		o.pool = slices.Delete(o.pool, 0, 1)
	}
	o.pool = append(o.pool, bytes.Clone(v))
	return v
}

// scan draws valid SCAN arguments: start < end in byte order and a limit
// in 1..1000. One scan in ten covers the whole key space; otherwise each
// bound is a key-space key or, one time in four, a fresh key that falls
// between them. Limits are small (1..10), medium (11..100) or large
// (101..1000), so both the limit and end stop scans.
func (o *OpGen) scan() (start, end string, limit int) {
	r := o.g.Rand()
	if r.IntN(10) == 0 {
		start, end = o.keys[0], ScanCeiling
	} else {
		bound := func() string {
			if r.IntN(4) == 0 {
				return o.g.Key(1, 16)
			}
			return o.key()
		}
		for {
			start, end = bound(), bound()
			if c := compareKeys(start, end); c < 0 {
				break
			} else if c > 0 {
				start, end = end, start
				break
			}
		}
	}
	switch c := r.IntN(10); {
	case c < 4:
		limit = 1 + r.IntN(10)
	case c < 8:
		limit = 11 + r.IntN(90)
	default:
		limit = 101 + r.IntN(900)
	}
	return start, end, limit
}
