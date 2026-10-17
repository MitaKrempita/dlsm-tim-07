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

// GenConfig configures OpGen. Its fields are the staff variations of spec
// §29.6 MDL-001 and §30 that shape the operations: their distribution,
// the key space, the largest value, the value size distribution, and the
// scan ranges and limits. The scenario exposes them as parameters.
type GenConfig struct {
	Mix           Mix
	KeySpace      int // number of distinct keys, at least MinKeySpace
	MaxValueBytes int // largest generated value, 1..harness.MaxValueLength
	Values        ValueShape
	Scans         ScanShape
}

// ValueShape is the shape of the generated values, in percent of PUTs:
// empty, a repeat of an earlier value, 1..64 bytes and 65..4096 bytes;
// the rest, 100 minus their sum, is over 4 KiB, and one in ten of those is
// exactly MaxValueBytes. Every new non-empty value holds a non-text byte
// (harness.Gen.Value).
type ValueShape struct{ Empty, Repeat, Small, Medium int }

// ScanShape is the shape of the generated SCAN arguments. A share given
// as n means one in n, drawn as IntN(n) == 0; 0 means never.
type ScanShape struct {
	FullRangeOneIn  int          // scans over the whole key space
	FreshBoundOneIn int          // other scans: bounds that are a fresh key, not a key-space key
	Limits          []LimitRange // the limit is drawn from one range, chosen by weight
}

// LimitRange is a range of SCAN limits, Min..Max within 1..MaxScanLimit,
// chosen with weight Weight out of the sum of all weights.
type LimitRange struct{ Weight, Min, Max int }

// MinKeySpace is the minimum key space of spec §29.6 MDL-001.
const MinKeySpace = 512

// MaxScanLimit is the largest SCAN limit of the public API (CLAUDE.md §6).
const MaxScanLimit = 1000

// ScanCeiling is a valid key greater than every key of every key space:
// 128 bytes of '~', the largest byte of the alphabet, at the largest
// length. A SCAN up to it covers the whole key space.
var ScanCeiling = strings.Repeat("~", harness.MaxKeyLength)

// DefaultGenConfig returns the spec's recommended configuration and the
// team's value and scan shapes (DESIGN.md). Changing a default changes
// every generated run for a seed.
func DefaultGenConfig() GenConfig {
	return GenConfig{
		Mix:           DefaultMix,
		KeySpace:      MinKeySpace,
		MaxValueBytes: harness.MaxValueLength,
		Values:        ValueShape{Empty: 10, Repeat: 15, Small: 40, Medium: 30},
		Scans: ScanShape{
			FullRangeOneIn:  10,
			FreshBoundOneIn: 4,
			Limits:          []LimitRange{{Weight: 4, Min: 1, Max: 10}, {Weight: 4, Min: 11, Max: 100}, {Weight: 2, Min: 101, Max: MaxScanLimit}},
		},
	}
}

const repeatPool = 32 // recent non-empty values a repeat draws from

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
	v := cfg.Values
	if v.Empty < 0 || v.Repeat < 0 || v.Small < 0 || v.Medium < 0 || v.Empty+v.Repeat+v.Small+v.Medium > 100 {
		return nil, fmt.Errorf("model: value shape %+v must be non-negative and sum to at most 100", v)
	}
	s := cfg.Scans
	if s.FullRangeOneIn < 0 || s.FreshBoundOneIn < 0 {
		return nil, fmt.Errorf("model: scan shares %d and %d must be non-negative", s.FullRangeOneIn, s.FreshBoundOneIn)
	}
	weights := 0
	for _, l := range s.Limits {
		if l.Weight < 0 || l.Min < 1 || l.Min > l.Max || l.Max > MaxScanLimit {
			return nil, fmt.Errorf("model: limit range %+v needs a non-negative weight and 1 <= min <= max <= %d", l, MaxScanLimit)
		}
		weights += l.Weight
	}
	if weights == 0 {
		return nil, fmt.Errorf("model: limit ranges %+v have no positive weight", s.Limits)
	}
	cfg.Scans.Limits = slices.Clone(s.Limits) // the caller may reuse its slice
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

// value draws a PUT value by cfg.Values.
func (o *OpGen) value() []byte {
	r := o.g.Rand()
	s := o.cfg.Values
	c := r.IntN(100)
	if c < s.Empty {
		return []byte{}
	}
	if c < s.Empty+s.Repeat && len(o.pool) > 0 {
		return bytes.Clone(o.pool[r.IntN(len(o.pool))])
	}
	var lo, hi int
	switch {
	case c < s.Empty+s.Repeat+s.Small: // also a repeat with an empty pool
		lo, hi = 1, 64
	case c < s.Empty+s.Repeat+s.Small+s.Medium:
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

// scan draws valid SCAN arguments by cfg.Scans: start < end in byte order
// and a limit in 1..MaxScanLimit. A full-range scan covers the whole key
// space; otherwise each bound is a key-space key or a fresh key that falls
// between them. With limits from small to large, both the limit and end
// stop scans.
func (o *OpGen) scan() (start, end string, limit int) {
	r := o.g.Rand()
	s := o.cfg.Scans
	if s.FullRangeOneIn > 0 && r.IntN(s.FullRangeOneIn) == 0 {
		start, end = o.keys[0], ScanCeiling
	} else {
		bound := func() string {
			if s.FreshBoundOneIn > 0 && r.IntN(s.FreshBoundOneIn) == 0 {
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
	weights := 0
	for _, l := range s.Limits {
		weights += l.Weight
	}
	c := r.IntN(weights)
	for _, l := range s.Limits {
		if c < l.Weight {
			return start, end, l.Min + r.IntN(l.Max-l.Min+1)
		}
		c -= l.Weight
	}
	panic("model: limit weights do not cover the draw") // NewOpGen checked them
}
