package protocol

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"dlsm/internal/record"
)

// Očekivane vrednosti izračunate su nezavisno (Python hashlib + struct), ne
// ovim kodom; isti primer je u FORMAT.md, „Kanonski digest mutacije“.
const (
	putAlphaCanonicalHex = "01" + "0000000d" + "0000000000000001" + "000000000000002a" +
		"01" + "00000005" + "616c706861" + "00000001" + "41"
	putAlphaDigestHex    = "10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d"
	deleteAlphaDigestHex = "69d0bcdd4ff0f262c708ff0976aabbeae43a7e0e8cc23359ec6eb9e4f54c0f5d"
	emptyPutDigestHex    = "1eac9db62816cb75b21f975ea1f3bd5497538996d235cff70ab0de17eed02e21"
)

func TestCanonicalMutationBytes(t *testing.T) {
	id := OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 42}
	got, err := CanonicalMutation(id, record.KindPut, []byte("alpha"), []byte("A"))
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(got) != putAlphaCanonicalHex {
		t.Fatalf("canonical bytes\n got %x\nwant %s", got, putAlphaCanonicalHex)
	}
	if len(got) != 36 {
		t.Fatalf("length %d, want 36", len(got))
	}
}

func TestMutationDigestVectors(t *testing.T) {
	cases := []struct {
		name  string
		id    OperationID
		kind  record.Kind
		value []byte
		want  string
	}{
		{"put alpha=A", OperationID{13, 1, 42}, record.KindPut, []byte("A"), putAlphaDigestHex},
		{"delete alpha", OperationID{13, 1, 43}, record.KindDelete, nil, deleteAlphaDigestHex},
		{"empty put alpha", OperationID{13, 1, 43}, record.KindPut, []byte{}, emptyPutDigestHex},
		{"empty put nil value", OperationID{13, 1, 43}, record.KindPut, nil, emptyPutDigestHex},
	}
	for _, c := range cases {
		d, err := MutationDigest(c.id, c.kind, []byte("alpha"), c.value)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if d.String() != c.want {
			t.Fatalf("%s: digest %s, want %s", c.name, d, c.want)
		}
	}
}

// DELETE i prazan PUT imaju istu dužinu vrednosti (0); razlikuje ih samo
// kind (CP2 §14.2, CLAUDE.md §10-B15).
func TestDeleteAndEmptyPutDiffer(t *testing.T) {
	id := OperationID{13, 1, 43}
	del, _ := MutationDigest(id, record.KindDelete, []byte("alpha"), nil)
	put, _ := MutationDigest(id, record.KindPut, []byte("alpha"), nil)
	if del == put {
		t.Fatal("DELETE and empty PUT have the same digest")
	}
}

// Svako polje identiteta i sadržaja menja digest; bez toga bi konfliktni
// duplikat mogao da izgleda kao ponavljanje (D8).
func TestEveryFieldChangesDigest(t *testing.T) {
	base, _ := MutationDigest(OperationID{13, 1, 42}, record.KindPut, []byte("alpha"), []byte("A"))
	variants := map[string]func() (Digest, error){
		"partition": func() (Digest, error) {
			return MutationDigest(OperationID{12, 1, 42}, record.KindPut, []byte("alpha"), []byte("A"))
		},
		"epoch": func() (Digest, error) {
			return MutationDigest(OperationID{13, 2, 42}, record.KindPut, []byte("alpha"), []byte("A"))
		},
		"sequence": func() (Digest, error) {
			return MutationDigest(OperationID{13, 1, 41}, record.KindPut, []byte("alpha"), []byte("A"))
		},
		"key": func() (Digest, error) {
			return MutationDigest(OperationID{13, 1, 42}, record.KindPut, []byte("alphb"), []byte("A"))
		},
		"value": func() (Digest, error) {
			return MutationDigest(OperationID{13, 1, 42}, record.KindPut, []byte("alpha"), []byte("B"))
		},
		// Pomeranje granice ključ/vrednost: dužine sprečavaju isti niz bajtova.
		"boundary": func() (Digest, error) {
			return MutationDigest(OperationID{13, 1, 42}, record.KindPut, []byte("alph"), []byte("aA"))
		},
	}
	for name, f := range variants {
		d, err := f()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if d == base {
			t.Fatalf("changing %s did not change the digest", name)
		}
	}
}

// Binarna vrednost sa 0x00 i 0xff ulazi bajt-za-bajt.
func TestBinaryValue(t *testing.T) {
	v := []byte{0x00, 0xff, 0x0a, 0x0d}
	b, err := CanonicalMutation(OperationID{0, 1, 1}, record.KindPut, []byte("k"), v)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasSuffix(b, append([]byte{0, 0, 0, 4}, v...)) {
		t.Fatalf("value not encoded verbatim: %x", b)
	}
}

func TestCanonicalMutationRejects(t *testing.T) {
	ok := OperationID{13, 1, 42}
	big := make([]byte, record.MaxValueLen+1)
	cases := []struct {
		name  string
		id    OperationID
		kind  record.Kind
		key   []byte
		value []byte
		want  error
	}{
		{"partition 16", OperationID{16, 1, 1}, record.KindPut, []byte("k"), nil, ErrInvalidPartition},
		{"epoch 0", OperationID{0, 0, 1}, record.KindPut, []byte("k"), nil, ErrInvalidOperationID},
		{"sequence 0", OperationID{0, 1, 0}, record.KindPut, []byte("k"), nil, ErrInvalidOperationID},
		{"kind 0", ok, record.Kind(0), []byte("k"), nil, ErrInvalidMutation},
		{"kind 3", ok, record.Kind(3), []byte("k"), nil, ErrInvalidMutation},
		{"delete with value", ok, record.KindDelete, []byte("k"), []byte("x"), ErrInvalidMutation},
		{"empty key", ok, record.KindPut, []byte{}, nil, ErrInvalidMutation},
		{"key 129", ok, record.KindPut, bytes.Repeat([]byte("a"), 129), nil, ErrInvalidMutation},
		{"bad key char", ok, record.KindPut, []byte("a/b"), nil, ErrInvalidMutation},
		{"value too large", ok, record.KindPut, []byte("k"), big, ErrInvalidMutation},
	}
	for _, c := range cases {
		_, err := CanonicalMutation(c.id, c.kind, c.key, c.value)
		if !errors.Is(err, c.want) {
			t.Fatalf("%s: err %v, want %v", c.name, err, c.want)
		}
	}
	// Granice koje su ispravne.
	if _, err := CanonicalMutation(ok, record.KindPut, bytes.Repeat([]byte("a"), 128), make([]byte, record.MaxValueLen)); err != nil {
		t.Fatalf("max key and value rejected: %v", err)
	}
	if _, err := CanonicalMutation(OperationID{15, ^uint64(0), ^uint64(0)}, record.KindPut, []byte(".."), nil); err != nil {
		t.Fatalf("max ids and key '..' rejected: %v", err)
	}
}

func TestParseDigest(t *testing.T) {
	d, err := ParseDigest(putAlphaDigestHex)
	if err != nil {
		t.Fatal(err)
	}
	if d.String() != putAlphaDigestHex {
		t.Fatalf("round trip %s", d)
	}
	bad := []string{
		"",
		putAlphaDigestHex[:63],
		putAlphaDigestHex + "0",
		strings.ToUpper(putAlphaDigestHex),
		"g" + putAlphaDigestHex[1:],
		" " + putAlphaDigestHex[1:],
	}
	for _, s := range bad {
		if _, err := ParseDigest(s); !errors.Is(err, ErrInvalidDigest) {
			t.Fatalf("ParseDigest(%q) err %v, want ErrInvalidDigest", s, err)
		}
	}
}

func TestOperationIDString(t *testing.T) {
	cases := map[OperationID]string{
		{13, 1, 42}:                  "p13-e1-s42",
		{0, 1, 1}:                    "p0-e1-s1",
		{15, ^uint64(0), ^uint64(0)}: "p15-e18446744073709551615-s18446744073709551615",
	}
	for id, want := range cases {
		if got := id.String(); got != want {
			t.Fatalf("%#v.String() = %q, want %q", id, got, want)
		}
	}
}
