package record

import (
	"bytes"
	"strings"
	"testing"
)

// allowedKeyChars is the key alphabet as PI §18.1 writes it:
// [A-Za-z0-9._~-]. The tests derive every expectation from this string,
// not from ValidKey.
const allowedKeyChars = "ABCDEFGHIJKLMNOPQRSTUVWXYZ" +
	"abcdefghijklmnopqrstuvwxyz" +
	"0123456789" +
	"._~-"

func TestValidKeyLength(t *testing.T) {
	cases := []struct {
		name string
		key  []byte
		want bool
	}{
		{"nil", nil, false},
		{"length 0", []byte{}, false},
		{"length 1", []byte("a"), true},
		{"length 127", []byte(strings.Repeat("k", MaxKeyLen-1)), true},
		{"length 128", []byte(strings.Repeat("k", MaxKeyLen)), true},
		{"length 129", []byte(strings.Repeat("k", MaxKeyLen+1)), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ValidKey(tc.key); got != tc.want {
				t.Fatalf("ValidKey(len %d) = %v, want %v", len(tc.key), got, tc.want)
			}
		})
	}
}

// TestValidKeyEveryByte checks all 256 byte values as a one-byte key:
// exactly the 66 characters of allowedKeyChars are valid.
func TestValidKeyEveryByte(t *testing.T) {
	if len(allowedKeyChars) != 66 {
		t.Fatalf("allowedKeyChars has %d characters, want 66", len(allowedKeyChars))
	}
	for b := 0; b < 256; b++ {
		want := strings.IndexByte(allowedKeyChars, byte(b)) >= 0
		if got := ValidKey([]byte{byte(b)}); got != want {
			t.Errorf("ValidKey([]byte{0x%02x}) = %v, want %v", b, got, want)
		}
	}
	if !ValidKey([]byte(allowedKeyChars)) {
		t.Errorf("key made of the whole alphabet is invalid")
	}
}

// TestValidKeyRejectsForbiddenChars puts one forbidden byte at the start,
// in the middle and at the end of an otherwise valid key, including the
// last position of a 128-byte key, so the whole key must be checked.
func TestValidKeyRejectsForbiddenChars(t *testing.T) {
	forbidden := []struct {
		name string
		s    string
	}{
		{"space", " "},
		{"slash", "/"},
		{"percent", "%"},
		{"NUL", "\x00"},
		{"DEL", "\x7f"},
		{"non-ASCII 0x80", "\x80"},
		{"non-ASCII 0xff", "\xff"},
		{"UTF-8 e-acute", "é"},
		{"plus", "+"},
		{"backslash", "\\"},
		{"newline", "\n"},
	}
	for _, f := range forbidden {
		keys := []struct{ where, key string }{
			{"alone", f.s},
			{"start", f.s + "abc"},
			{"middle", "ab" + f.s + "c"},
			{"end", "abc" + f.s},
			{"end of 128 bytes", strings.Repeat("k", MaxKeyLen-len(f.s)) + f.s},
		}
		for _, k := range keys {
			if ValidKey([]byte(k.key)) {
				t.Errorf("%s at %s: ValidKey(%q) = true, want false", f.name, k.where, k.key)
			}
		}
	}
	// The key is checked as raw bytes, never URL-decoded first.
	if ValidKey([]byte("a%2Fb")) {
		t.Errorf("ValidKey(%q) = true, want false", "a%2Fb")
	}
}

func TestValidKeyDotKeys(t *testing.T) {
	for _, key := range []string{".", "..", "...", ".a", "a.", "-", "~", "_"} {
		if !ValidKey([]byte(key)) {
			t.Errorf("ValidKey(%q) = false, want true", key)
		}
	}
}

func TestCompare(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"a", "a", 0},
		{"Z", "a", -1}, // 0x5a < 0x61: upper case sorts first
		{"A", "a", -1},
		{"a", "a~", -1}, // a prefix is smaller
		{"alpha", "alphabet", -1},
		{"a~", "b", -1},
		{"-", ".", -1}, // 0x2d < 0x2e
		{".", "0", -1}, // 0x2e < 0x30
		{"9", "A", -1}, // 0x39 < 0x41
		{"Z", "_", -1}, // 0x5a < 0x5f
		{"_", "a", -1}, // 0x5f < 0x61
		{"z", "~", -1}, // 0x7a < 0x7e
		{"10", "9", -1},
		{"\x7f", "\x80", -1}, // unsigned: a signed byte compare gives +1
		{"\x00", "\xff", -1},
		{"a\xff", "b", -1},
	}
	for _, tc := range cases {
		a, b := []byte(tc.a), []byte(tc.b)
		if got := Compare(a, b); got != tc.want {
			t.Errorf("Compare(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
		if got := Compare(b, a); got != -tc.want {
			t.Errorf("Compare(%q, %q) = %d, want %d", tc.b, tc.a, got, -tc.want)
		}
	}
}

// TestCompareMatchesByteOrder checks Compare against strings.Compare,
// which orders Go strings by unsigned bytes, over every pair of a set
// of keys, and that the result is exactly -1, 0 or +1.
func TestCompareMatchesByteOrder(t *testing.T) {
	keys := []string{".", "..", "-", "~", "0", "9", "A", "Z", "_", "a", "z",
		"a~", "a.", "a-", "aa", "ab", "alpha", "alphb", "alpha.", "beta",
		strings.Repeat("~", MaxKeyLen), strings.Repeat("-", MaxKeyLen)}
	for _, x := range keys {
		for _, y := range keys {
			got := Compare([]byte(x), []byte(y))
			if want := strings.Compare(x, y); got != want {
				t.Errorf("Compare(%q, %q) = %d, want %d", x, y, got, want)
			}
		}
	}
}

func TestKindString(t *testing.T) {
	cases := []struct {
		k    Kind
		want string
	}{
		{KindPut, "PUT"},
		{KindDelete, "DELETE"},
		{Kind(0), "Kind(0)"},
		{Kind(7), "Kind(7)"},
	}
	for _, tc := range cases {
		if got := tc.k.String(); got != tc.want {
			t.Errorf("Kind(%d).String() = %q, want %q", uint8(tc.k), got, tc.want)
		}
	}
}

func TestTombstoneOnlyByKind(t *testing.T) {
	cases := []struct {
		name string
		r    Record
		want bool
	}{
		{"delete, nil value", Record{[]byte("alpha"), 2, KindDelete, nil, nil}, true},
		{"delete, empty value", Record{[]byte("alpha"), 2, KindDelete, []byte{}, nil}, true},
		{"empty put, empty value", Record{[]byte("alpha"), 2, KindPut, []byte{}, nil}, false},
		{"empty put, nil value", Record{[]byte("alpha"), 2, KindPut, nil, nil}, false},
		{"put", Record{[]byte("alpha"), 2, KindPut, []byte{0x00}, nil}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.r.Tombstone(); got != tc.want {
				t.Fatalf("Tombstone() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCloneCopiesKeyAndValue(t *testing.T) {
	buf := []byte("xalpha\x00\xff\x0ay") // a request or block buffer
	orig := Record{Key: buf[1:6], MutationSequence: 7, Kind: KindPut, Value: buf[6:9]}
	c := orig.Clone()

	if !bytes.Equal(c.Key, []byte("alpha")) || !bytes.Equal(c.Value, []byte{0x00, 0xff, 0x0a}) ||
		c.MutationSequence != 7 || c.Kind != KindPut {
		t.Fatalf("clone differs from original: %+v", c)
	}
	for i := range buf {
		buf[i] = '#'
	}
	if !bytes.Equal(c.Key, []byte("alpha")) {
		t.Errorf("clone key changed with the source buffer: %q", c.Key)
	}
	if !bytes.Equal(c.Value, []byte{0x00, 0xff, 0x0a}) {
		t.Errorf("clone value changed with the source buffer: %q", c.Value)
	}

	// Appending to the clone must not write into the source buffer, which
	// has spare capacity right after Key and Value.
	buf = []byte("alphaVALUEtail")
	orig = Record{Key: buf[0:5], MutationSequence: 8, Kind: KindPut, Value: buf[5:10]}
	c = orig.Clone()
	_ = append(c.Key, '!')
	_ = append(c.Value, '!')
	if string(buf) != "alphaVALUEtail" {
		t.Errorf("append to clone changed the source buffer: %q", buf)
	}
}

// TestCloneKeepsKind checks that an empty value stays a PUT and a DELETE
// stays a DELETE after Clone, whatever Clone does with an empty slice
// (CLAUDE.md §10-B15: append([]byte(nil), empty...) is nil).
func TestCloneKeepsKind(t *testing.T) {
	cases := []struct {
		name      string
		r         Record
		tombstone bool
	}{
		{"empty put, empty value", Record{[]byte("alpha"), 3, KindPut, []byte{}, nil}, false},
		{"empty put, nil value", Record{[]byte("alpha"), 3, KindPut, nil, nil}, false},
		{"delete", Record{[]byte("alpha"), 4, KindDelete, nil, nil}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.r.Clone()
			if c.Kind != tc.r.Kind {
				t.Fatalf("Kind = %v, want %v", c.Kind, tc.r.Kind)
			}
			if c.Tombstone() != tc.tombstone {
				t.Fatalf("Tombstone() = %v, want %v", c.Tombstone(), tc.tombstone)
			}
			if len(c.Value) != 0 {
				t.Fatalf("len(Value) = %d, want 0", len(c.Value))
			}
			if !bytes.Equal(c.Key, tc.r.Key) || c.MutationSequence != tc.r.MutationSequence {
				t.Fatalf("clone differs from original: %+v", c)
			}
		})
	}
}
