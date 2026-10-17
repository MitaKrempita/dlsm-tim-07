package model

import (
	"bytes"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestEmptyValueIsPresent(t *testing.T) {
	m := New()
	m.Put("k", []byte{})
	v, ok := m.Get("k")
	if !ok || len(v) != 0 {
		t.Fatalf("empty value: got %q ok=%v, want present and empty", v, ok)
	}
	// A nil slice from the caller is the same empty value, not an absence
	// (append([]byte(nil), empty...) is nil; CLAUDE.md §10-B15).
	m.Put("n", nil)
	if v, ok := m.Get("n"); !ok || len(v) != 0 {
		t.Fatalf("nil value: got %q ok=%v, want present and empty", v, ok)
	}
	items := m.Scan("a", "z", 10)
	if len(items) != 2 || items[0].Key != "k" || items[1].Key != "n" {
		t.Fatalf("scan: got %v, want the two empty values", items)
	}
	for _, it := range items {
		if it.Value == nil || len(it.Value) != 0 {
			t.Fatalf("scan item %q: value %v, want non-nil empty", it.Key, it.Value)
		}
	}
	m.Delete("k")
	if _, ok := m.Get("k"); ok {
		t.Fatal("deleted empty value still present")
	}
}

func TestDeleteMissingKey(t *testing.T) {
	m := New()
	before := m.Digest()
	m.Delete("missing")
	if _, ok := m.Get("missing"); ok {
		t.Fatal("DELETE of a missing key created it")
	}
	if got := m.Digest(); got != before {
		t.Fatalf("DELETE of a missing key changed the digest: %s -> %s", before, got)
	}
	m.Put("a", []byte("1"))
	m.Delete("a")
	m.Delete("a") // already deleted
	if _, ok := m.Get("a"); ok {
		t.Fatal("key present after two DELETEs")
	}
	if got := m.Digest(); got != before {
		t.Fatalf("PUT then DELETE: digest %s, want empty-model %s", got, before)
	}
}

func TestPutReplacesAndCopies(t *testing.T) {
	m := New()
	buf := []byte{0x00, 0xff, 0x10}
	m.Put("k", buf)
	buf[0] = 0x42 // the caller reuses its buffer
	v, ok := m.Get("k")
	if !ok || !bytes.Equal(v, []byte{0x00, 0xff, 0x10}) {
		t.Fatalf("stored value aliases the caller's buffer: %x", v)
	}
	v[1] = 0x00 // the caller changes what Get returned
	if v2, _ := m.Get("k"); !bytes.Equal(v2, []byte{0x00, 0xff, 0x10}) {
		t.Fatalf("Get returned the model's own slice: %x", v2)
	}
	m.Scan("a", "z", 1)[0].Value[0] = 0x99
	if v3, _ := m.Get("k"); !bytes.Equal(v3, []byte{0x00, 0xff, 0x10}) {
		t.Fatalf("Scan returned the model's own slice: %x", v3)
	}
	m.Put("k", []byte("new"))
	if v, _ := m.Get("k"); string(v) != "new" {
		t.Fatalf("replace: got %q", v)
	}
	if n := len(m.Scan("a", "z", 1000)); n != 1 {
		t.Fatalf("replace left %d entries, want 1", n)
	}
}

func TestScanHalfOpenBounds(t *testing.T) {
	m := New()
	for _, k := range []string{"a", "b", "c", "d"} {
		m.Put(k, []byte(k))
	}
	cases := []struct {
		start, end string
		want       []string
	}{
		{"b", "d", []string{"b", "c"}},   // start included, end excluded
		{"a", "b", []string{"a"}},        // only start
		{"b", "c", []string{"b"}},        // adjacent existing keys
		{"a0", "c0", []string{"b", "c"}}, // bounds between keys
		{"-", "~", []string{"a", "b", "c", "d"}},
		{"d", "e", []string{"d"}}, // last key is the start
		{"d0", "z", nil},          // after every key
		{"0", "a", nil},           // end equals the first key
	}
	for _, c := range cases {
		if got := keys(m.Scan(c.start, c.end, 1000)); !equalKeys(got, c.want) {
			t.Errorf("scan [%q,%q): got %v, want %v", c.start, c.end, got, c.want)
		}
	}
}

func TestScanByteOrder(t *testing.T) {
	m := New()
	// Inserted out of order; bytes: '-' 0x2d < '.' 0x2e < '0' 0x30 < 'Z'
	// 0x5a < '_' 0x5f < 'a' 0x61 < '~' 0x7e, and a prefix sorts first.
	for _, k := range []string{"~", "a", "aa", "_", "Z", "0", ".", "-", "..", "A"} {
		m.Put(k, []byte(k))
	}
	want := []string{"-", ".", "..", "0", "A", "Z", "_", "a", "aa", "~"}
	if got := keys(m.Scan("-", "~~", 1000)); !equalKeys(got, want) {
		t.Fatalf("order: got %v, want %v", got, want)
	}
}

func TestScanLimitCountsLiveKeys(t *testing.T) {
	m := New()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		m.Put(k, []byte(k))
	}
	m.Delete("b")
	m.Delete("c")
	// Deleted keys are not counted: limit 2 reaches past them.
	if got := keys(m.Scan("a", "z", 2)); !equalKeys(got, []string{"a", "d"}) {
		t.Fatalf("limit 2: got %v, want [a d]", got)
	}
	if got := keys(m.Scan("b", "z", 1)); !equalKeys(got, []string{"d"}) {
		t.Fatalf("limit 1 from deleted start: got %v, want [d]", got)
	}
	// The limit is applied after the range: keys before start do not count.
	if got := keys(m.Scan("d", "z", 1)); !equalKeys(got, []string{"d"}) {
		t.Fatalf("limit 1 from d: got %v, want [d]", got)
	}
	// Fewer live keys than the limit returns all of them.
	if got := keys(m.Scan("a", "z", 1000)); !equalKeys(got, []string{"a", "d", "e"}) {
		t.Fatalf("limit 1000: got %v, want [a d e]", got)
	}
	// An exact limit stops there.
	if got := keys(m.Scan("a", "z", 3)); !equalKeys(got, []string{"a", "d", "e"}) {
		t.Fatalf("limit 3: got %v, want [a d e]", got)
	}
}

func TestScanRejectsInvalidArguments(t *testing.T) {
	m := New()
	m.Put("a", []byte("1"))
	// Invalid requests get 400 from the API and never reach the model.
	for _, c := range []struct {
		start, end string
		limit      int
	}{{"a", "z", 0}, {"a", "z", -1}, {"b", "a", 1}, {"a", "a", 1}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Scan(%q, %q, %d) did not panic", c.start, c.end, c.limit)
				}
			}()
			m.Scan(c.start, c.end, c.limit)
		}()
	}
}

func TestDigestDependsOnlyOnState(t *testing.T) {
	a := New()
	a.Put("x", []byte{1, 2})
	a.Put("y", []byte{})
	a.Put("z", []byte("tmp"))
	a.Delete("z")

	b := New() // the same state reached in a different order
	b.Put("y", []byte("old"))
	b.Put("x", []byte{9})
	b.Put("y", []byte{})
	b.Put("x", []byte{1, 2})
	b.Delete("missing")

	if a.Digest() != b.Digest() {
		t.Fatalf("same state, different digests: %s vs %s", a.Digest(), b.Digest())
	}
	if d := a.Digest(); d != a.Digest() {
		t.Fatal("digest not stable across calls")
	}
	if len(a.Digest()) != 64 {
		t.Fatalf("digest %q is not hex SHA-256", a.Digest())
	}
}

func TestDigestDistinguishesStates(t *testing.T) {
	digest := func(puts ...[2]string) string {
		m := New()
		for _, p := range puts {
			m.Put(p[0], []byte(p[1]))
		}
		return m.Digest()
	}
	pairs := map[string][2]string{
		"empty value vs absent":   {digest([2]string{"k", ""}), digest()},
		"key/value boundary":      {digest([2]string{"ab", "c"}), digest([2]string{"a", "bc"})},
		"entry boundary":          {digest([2]string{"a", "b"}, [2]string{"c", "d"}), digest([2]string{"a", "bcd"})},
		"different value":         {digest([2]string{"k", "1"}), digest([2]string{"k", "2"})},
		"different key":           {digest([2]string{"k", "1"}), digest([2]string{"j", "1"})},
		"extra empty value entry": {digest([2]string{"a", "1"}, [2]string{"b", ""}), digest([2]string{"a", "1"})},
	}
	for name, p := range pairs {
		if p[0] == p[1] {
			t.Errorf("%s: equal digests %s", name, p[0])
		}
	}
}

// TestModelImportsNoProduction keeps the oracle independent of the code it
// checks (CLAUDE.md §0.9; spec §28.3): no file of this package imports
// anything under dlsm/internal/. A shared Base64 helper is the only
// allowed exception and does not exist yet.
func TestModelImportsNoProduction(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if strings.HasPrefix(path, "dlsm/internal/") {
				t.Errorf("%s imports %s", name, path)
			}
		}
	}
}

func keys(items []Item) []string {
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.Key)
	}
	return out
}

func equalKeys(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
