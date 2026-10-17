package model

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"dlsm/test/harness"
)

func newTestGen(t *testing.T, seed uint64, cfg GenConfig) *OpGen {
	t.Helper()
	g, err := NewOpGen(harness.NewGen(seed), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func drawOps(g *OpGen, n int) []Op {
	ops := make([]Op, n)
	for i := range ops {
		ops[i] = g.Next()
	}
	return ops
}

func sameOp(a, b Op) bool {
	return a.Index == b.Index && a.Kind == b.Kind && a.Key == b.Key &&
		bytes.Equal(a.Value, b.Value) && (a.Value == nil) == (b.Value == nil) &&
		a.Start == b.Start && a.End == b.End && a.Limit == b.Limit
}

func TestSameSeedSameOperations(t *testing.T) {
	a := newTestGen(t, 12345, DefaultGenConfig())
	b := newTestGen(t, 12345, DefaultGenConfig())
	if !slices.Equal(a.Keys(), b.Keys()) {
		t.Fatal("same seed, different key spaces")
	}
	opsA, opsB := drawOps(a, 3000), drawOps(b, 3000)
	for i := range opsA {
		if !sameOp(opsA[i], opsB[i]) {
			t.Fatalf("same seed, operation %d differs:\n%+v\n%+v", i, opsA[i], opsB[i])
		}
	}
}

func TestDifferentSeedDifferentOperations(t *testing.T) {
	a := newTestGen(t, 12345, DefaultGenConfig())
	b := newTestGen(t, 12346, DefaultGenConfig())
	if slices.Equal(a.Keys(), b.Keys()) {
		t.Fatal("different seeds, same key space")
	}
	opsA, opsB := drawOps(a, 200), drawOps(b, 200)
	differ := 0
	for i := range opsA {
		if !sameOp(opsA[i], opsB[i]) {
			differ++
		}
	}
	if differ < len(opsA)/2 {
		t.Fatalf("different seeds: only %d of %d operations differ", differ, len(opsA))
	}
}

func TestOperationIndexFromZero(t *testing.T) {
	g := newTestGen(t, 1, DefaultGenConfig())
	for i, op := range drawOps(g, 50) {
		if op.Index != i {
			t.Fatalf("operation %d has index %d", i, op.Index)
		}
	}
}

// validKey is written here from PI §18.1 ([A-Za-z0-9._~-], 1..128), not
// taken from internal/record.
func validKey(k string) bool {
	if len(k) < 1 || len(k) > 128 {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
			c == '.' || c == '_' || c == '~' || c == '-') {
			return false
		}
	}
	return true
}

func TestKeySpace(t *testing.T) {
	for _, seed := range []uint64{0, 1, 12345, ^uint64(0)} {
		g := newTestGen(t, seed, DefaultGenConfig())
		keys := g.Keys()
		if len(keys) != MinKeySpace {
			t.Fatalf("seed %d: %d keys, want %d", seed, len(keys), MinKeySpace)
		}
		for i, k := range keys {
			if !validKey(k) {
				t.Fatalf("seed %d: invalid key %q", seed, k)
			}
			if i > 0 && bytes.Compare([]byte(keys[i-1]), []byte(k)) >= 0 {
				t.Fatalf("seed %d: keys not strictly increasing at %d: %q, %q", seed, i, keys[i-1], k)
			}
		}
		for _, want := range []string{".", "..", strings.Repeat("~", 127)} {
			if !slices.Contains(keys, want) {
				t.Errorf("seed %d: key space lacks %q", seed, want)
			}
		}
		if !slices.ContainsFunc(keys, func(k string) bool { return len(k) == 128 }) {
			t.Errorf("seed %d: key space lacks a 128-byte key", seed)
		}
		keys[0] = "changed" // Keys returns a copy
		if g.Keys()[0] == "changed" {
			t.Fatal("Keys returned the generator's own slice")
		}
	}
	cfg := DefaultGenConfig()
	cfg.KeySpace = 2000
	if n := len(newTestGen(t, 7, cfg).Keys()); n != 2000 {
		t.Fatalf("key space 2000: got %d keys", n)
	}
}

func TestConfigValidation(t *testing.T) {
	bad := map[string]func(*GenConfig){
		"key space below 512":    func(c *GenConfig) { c.KeySpace = MinKeySpace - 1 },
		"mix sum 99":             func(c *GenConfig) { c.Mix.Scan = 14 },
		"negative weight":        func(c *GenConfig) { c.Mix = Mix{Put: 110, Delete: -10} },
		"max value 0":            func(c *GenConfig) { c.MaxValueBytes = 0 },
		"max value over the API": func(c *GenConfig) { c.MaxValueBytes = harness.MaxValueLength + 1 },
	}
	for name, change := range bad {
		cfg := DefaultGenConfig()
		change(&cfg)
		if _, err := NewOpGen(harness.NewGen(1), cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestShapeValidation(t *testing.T) {
	bad := map[string]func(*GenConfig){
		"negative empty share":       func(c *GenConfig) { c.Values.Empty = -1 },
		"negative medium share":      func(c *GenConfig) { c.Values.Medium = -1 },
		"value shares over 100":      func(c *GenConfig) { c.Values = ValueShape{Empty: 50, Repeat: 30, Small: 20, Medium: 1} },
		"negative full-range share":  func(c *GenConfig) { c.Scans.FullRangeOneIn = -1 },
		"negative fresh-bound share": func(c *GenConfig) { c.Scans.FreshBoundOneIn = -1 },
		"no limit range":             func(c *GenConfig) { c.Scans.Limits = nil },
		"negative limit weight":      func(c *GenConfig) { c.Scans.Limits[0].Weight = -1 },
		"all limit weights zero":     func(c *GenConfig) { c.Scans.Limits = []LimitRange{{Weight: 0, Min: 1, Max: 10}} },
		"limit 0":                    func(c *GenConfig) { c.Scans.Limits[0].Min = 0 },
		"limit over 1000":            func(c *GenConfig) { c.Scans.Limits[2].Max = 1001 },
		"limit range with min > max": func(c *GenConfig) { c.Scans.Limits[1] = LimitRange{Weight: 4, Min: 50, Max: 20} },
	}
	for name, change := range bad {
		cfg := DefaultGenConfig()
		change(&cfg)
		if _, err := NewOpGen(harness.NewGen(1), cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// The bounds themselves are valid.
	cfg := DefaultGenConfig()
	cfg.Values = ValueShape{Empty: 100}
	cfg.Scans = ScanShape{Limits: []LimitRange{{Weight: 1, Min: 1, Max: 1000}, {Weight: 0, Min: 5, Max: 5}}}
	if _, err := NewOpGen(harness.NewGen(1), cfg); err != nil {
		t.Errorf("bounds rejected: %v", err)
	}
}

// TestConfiguredShapes checks that the value and scan shapes come from
// GenConfig: extreme shapes give only the shape asked for.
func TestConfiguredShapes(t *testing.T) {
	cfg := DefaultGenConfig()
	cfg.Mix = Mix{Put: 50, Scan: 50}
	cfg.Values = ValueShape{Empty: 100}
	cfg.Scans = ScanShape{FullRangeOneIn: 1, Limits: []LimitRange{{Weight: 1, Min: 7, Max: 7}}}
	g := newTestGen(t, 3, cfg)
	cfg.Scans.Limits[0].Min = 1 // the generator keeps its own copy
	keys := g.Keys()
	for _, op := range drawOps(g, 2000) {
		switch {
		case op.Kind == OpPut && len(op.Value) != 0:
			t.Fatalf("op %d: %d-byte value, want only empty values", op.Index, len(op.Value))
		case op.Kind == OpScan && (op.Start != keys[0] || op.End != ScanCeiling || op.Limit != 7):
			t.Fatalf("op %d: scan [%q,%q) limit %d, want full range with limit 7", op.Index, op.Start, op.End, op.Limit)
		}
	}

	cfg = DefaultGenConfig()
	cfg.Mix = Mix{Put: 50, Scan: 50}
	cfg.Values = ValueShape{Medium: 100}
	cfg.Scans = ScanShape{Limits: []LimitRange{{Weight: 1, Min: 1000, Max: 1000}}}
	g = newTestGen(t, 4, cfg)
	keys = g.Keys()
	for _, op := range drawOps(g, 2000) {
		switch {
		case op.Kind == OpPut && (len(op.Value) < 65 || len(op.Value) > 4096):
			t.Fatalf("op %d: %d-byte value, want only 65..4096", op.Index, len(op.Value))
		case op.Kind == OpScan && (op.End == ScanCeiling || !slices.Contains(keys, op.Start) ||
			!slices.Contains(keys, op.End) || op.Limit != 1000):
			t.Fatalf("op %d: scan [%q,%q) limit %d, want key-space bounds with limit 1000", op.Index, op.Start, op.End, op.Limit)
		}
	}

	// Only repeats: the first value is new (empty pool), every later one
	// repeats it. Only fresh bounds: a fresh key equals a key-space key
	// only by chance (short keys), so nearly every bound is outside it.
	cfg = DefaultGenConfig()
	cfg.Mix = Mix{Put: 50, Scan: 50}
	cfg.Values = ValueShape{Repeat: 100}
	cfg.Scans.FullRangeOneIn = 0
	cfg.Scans.FreshBoundOneIn = 1
	g = newTestGen(t, 5, cfg)
	keys = g.Keys()
	var first []byte
	bounds, inKeySpace := 0, 0
	for _, op := range drawOps(g, 2000) {
		switch op.Kind {
		case OpPut:
			if first == nil {
				first = op.Value
			} else if !bytes.Equal(op.Value, first) {
				t.Fatalf("op %d: new value, want only repeats of the first", op.Index)
			}
		case OpScan:
			for _, b := range []string{op.Start, op.End} {
				bounds++
				if slices.Contains(keys, b) {
					inKeySpace++
				}
			}
		}
	}
	if bounds == 0 || inKeySpace*10 > bounds {
		t.Fatalf("%d of %d scan bounds are key-space keys, want only fresh bounds", inKeySpace, bounds)
	}
}

func TestDistributionFollowsMix(t *testing.T) {
	const n = 20000
	for _, mix := range []Mix{DefaultMix, {Put: 100}, {Put: 50, Scan: 50}, {Delete: 10, Get: 90}} {
		cfg := DefaultGenConfig()
		cfg.Mix = mix
		cfg.MaxValueBytes = 64 // values do not change the kind draws; keep the test fast
		var count [4]int
		for _, op := range drawOps(newTestGen(t, 99, cfg), n) {
			count[op.Kind]++
		}
		want := [4]int{mix.Put, mix.Delete, mix.Get, mix.Scan}
		for kind := range count {
			got := 100 * float64(count[kind]) / n
			if got < float64(want[kind])-1.5 || got > float64(want[kind])+1.5 || (want[kind] == 0) != (count[kind] == 0) {
				t.Errorf("mix %+v: kind %d is %.2f%%, want %d%%", mix, kind, got, want[kind])
			}
		}
	}
}

func TestOperationShapes(t *testing.T) {
	g := newTestGen(t, 12345, DefaultGenConfig())
	keys := g.Keys()
	var empty, large, maxLen, repeated, fullScans, smallLimits int
	lengths := map[int]bool{}
	seen := map[string]bool{}
	for _, op := range drawOps(g, 10000) {
		switch op.Kind {
		case OpPut:
			if !slices.Contains(keys, op.Key) {
				t.Fatalf("op %d: PUT key %q outside the key space", op.Index, op.Key)
			}
			if op.Value == nil {
				t.Fatalf("op %d: PUT value is nil", op.Index)
			}
			if len(op.Value) > harness.MaxValueLength {
				t.Fatalf("op %d: value of %d bytes", op.Index, len(op.Value))
			}
			lengths[len(op.Value)] = true
			switch {
			case len(op.Value) == 0:
				empty++
			case len(op.Value) == harness.MaxValueLength:
				maxLen++
				large++
			case len(op.Value) > 4096:
				large++
			}
			if len(op.Value) > 0 {
				if !bytes.ContainsFunc(op.Value, func(r rune) bool { return r < 0x20 || r >= 0x7f }) {
					t.Fatalf("op %d: value has only text bytes", op.Index)
				}
				// Short values repeat by chance (a 1-byte value has 6 forms), so
				// only a repeat of a longer one shows the repeat category.
				if len(op.Value) > 8 && seen[string(op.Value)] {
					repeated++
				}
				seen[string(op.Value)] = true
			}
		case OpDelete, OpGet:
			if !slices.Contains(keys, op.Key) || op.Value != nil {
				t.Fatalf("op %d: %+v", op.Index, op)
			}
		case OpScan:
			if !validKey(op.Start) || !validKey(op.End) || bytes.Compare([]byte(op.Start), []byte(op.End)) >= 0 {
				t.Fatalf("op %d: invalid scan bounds [%q,%q)", op.Index, op.Start, op.End)
			}
			if op.Limit < 1 || op.Limit > 1000 {
				t.Fatalf("op %d: scan limit %d", op.Index, op.Limit)
			}
			if op.Start <= keys[0] && op.End > keys[len(keys)-1] {
				fullScans++
			}
			if op.Limit <= 10 {
				smallLimits++
			}
		default:
			t.Fatalf("op %d: unknown kind %d", op.Index, op.Kind)
		}
	}
	for name, n := range map[string]int{
		"empty values": empty, "values over 4 KiB": large, "values of the maximum length": maxLen,
		"repeated values": repeated, "full-range scans": fullScans, "scans with limit <= 10": smallLimits,
	} {
		if n == 0 {
			t.Errorf("no %s in 10000 operations", name)
		}
	}
	if len(lengths) < 100 {
		t.Errorf("only %d distinct value lengths", len(lengths))
	}
}

// TestRepeatsSurviveCallerChanges keeps a run a function of the seed only:
// a caller that changes the bytes of a returned value (a reused buffer)
// must not change any later repeat of it. A second generator with the same
// seed, whose values nobody touches, is the reference.
func TestRepeatsSurviveCallerChanges(t *testing.T) {
	ref := newTestGen(t, 12345, DefaultGenConfig())
	g := newTestGen(t, 12345, DefaultGenConfig())
	repeats := 0
	seen := map[string]bool{}
	for i := 0; i < 3000; i++ {
		want, op := ref.Next(), g.Next()
		if !sameOp(want, op) {
			t.Fatalf("op %d (%s %q, %d B) differs after the caller changed earlier values",
				i, want.Kind, want.Key, len(want.Value))
		}
		if op.Kind != OpPut || len(op.Value) == 0 {
			continue
		}
		if len(want.Value) > 8 && seen[string(want.Value)] {
			repeats++
		}
		seen[string(want.Value)] = true
		for j := range op.Value {
			op.Value[j] ^= 0xff
		}
	}
	if repeats == 0 {
		t.Fatal("no repeated values in 3000 operations: the test shows nothing")
	}
}

// TestGeneratedRunDrivesModel runs a generated history through the model:
// every SCAN is valid for it and a deleted key is absent.
func TestGeneratedRunDrivesModel(t *testing.T) {
	g := newTestGen(t, 5, DefaultGenConfig())
	m := New()
	for _, op := range drawOps(g, 5000) {
		switch op.Kind {
		case OpPut:
			m.Put(op.Key, op.Value)
		case OpDelete:
			m.Delete(op.Key)
			if _, ok := m.Get(op.Key); ok {
				t.Fatalf("op %d: key present after DELETE", op.Index)
			}
		case OpGet:
			m.Get(op.Key)
		case OpScan:
			if n := len(m.Scan(op.Start, op.End, op.Limit)); n > op.Limit {
				t.Fatalf("op %d: %d items over limit %d", op.Index, n, op.Limit)
			}
		}
	}
	if items := m.Scan(g.Keys()[0], strings.Repeat("~", 128), 1000); len(items) == 0 {
		t.Fatal("empty model after 5000 operations")
	}
}
