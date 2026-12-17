package dscan

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// example je rezultat čije je kanonske bajtove nezavisno izveo skript
// (Python struct + hashlib), ne ovaj paket: particija 13, epoha 1,
// revizija 1, indeksi 7/7, [alpha, omega), limit 100, tri stavke.
func example() *Result {
	return &Result{
		PartitionID: 13, Epoch: 1, MetadataRevision: 1,
		CapturedCommitIndex: 7, CapturedAppliedIndex: 7,
		Start: []byte("alpha"), End: []byte("omega"), Limit: 100,
		Items: []Item{
			{Key: []byte("alpha"), Value: []byte("A")},
			{Key: []byte("beta"), Value: []byte{}},
			{Key: []byte("gamma"), Value: []byte{0x00, 0xff}},
		},
		Complete: true,
	}
}

const exampleHex = "01" + // formatVersion
	"0000000d" + // partitionId 13
	"0000000000000001" + // epoch
	"0000000000000001" + // metadataRevision
	"0000000000000007" + // capturedCommitIndex
	"0000000000000007" + // capturedAppliedIndex
	"00000005" + "616c706861" + // start "alpha"
	"00000005" + "6f6d656761" + // end "omega"
	"00000064" + // requestedLimit 100
	"01" + // complete
	"00000003" + // itemCount
	"00000005" + "616c706861" + "00000001" + "41" + // alpha = "A"
	"00000004" + "62657461" + "00000000" + // beta = ""
	"00000005" + "67616d6d61" + "00000002" + "00ff" // gamma = 00 ff

const exampleDigest = "b2ab8c84087de9a9bf807f30ffd36879edc2a190e61a51d0541d2645714d1253"

func TestCanonicalSubscanExample(t *testing.T) {
	want, err := hex.DecodeString(exampleHex)
	if err != nil {
		t.Fatal(err)
	}
	got, err := CanonicalSubscan(example())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("canonical bytes\n got %x\nwant %x", got, want)
	}
	if len(got) != 105 {
		t.Fatalf("length %d, want 105", len(got))
	}
	d, err := SubscanDigest(example())
	if err != nil {
		t.Fatal(err)
	}
	if d.String() != exampleDigest {
		t.Fatalf("digest %s, want %s", d, exampleDigest)
	}
}

func TestCanonicalSubscanEmpty(t *testing.T) {
	res := &Result{PartitionID: 13, Epoch: 1, MetadataRevision: 1,
		Start: []byte("a"), End: []byte("b"), Limit: 1, Items: nil, Complete: true}
	d, err := SubscanDigest(res)
	if err != nil {
		t.Fatal(err)
	}
	const want = "794c893b1e16e74dd04876e8e2db6ca7c0353d1fd42b31cef843c2550eaf432c"
	if d.String() != want {
		t.Fatalf("digest %s, want %s", d, want)
	}
	b, _ := CanonicalSubscan(res)
	if len(b) != 56 {
		t.Fatalf("length %d, want 56", len(b))
	}
}

// Svako polje menja digest; redosled stavki takođe. Base64 i tekst JSON-a
// nisu ulaz, pa ih ovde nema šta da menja.
func TestEveryFieldChangesSubscanDigest(t *testing.T) {
	base, _ := SubscanDigest(example())
	mutations := map[string]func(r *Result){
		"partition":   func(r *Result) { r.PartitionID = 12 },
		"epoch":       func(r *Result) { r.Epoch = 2 },
		"revision":    func(r *Result) { r.MetadataRevision = 2 },
		"indexes":     func(r *Result) { r.CapturedCommitIndex, r.CapturedAppliedIndex = 8, 8 },
		"start":       func(r *Result) { r.Start = []byte("alphb") },
		"end":         func(r *Result) { r.End = []byte("omegb") },
		"limit":       func(r *Result) { r.Limit = 101 },
		"item key":    func(r *Result) { r.Items[0].Key = []byte("alphb") },
		"item value":  func(r *Result) { r.Items[0].Value = []byte("B") },
		"empty value": func(r *Result) { r.Items[1].Value = []byte{0} },
		"drop item":   func(r *Result) { r.Items = r.Items[:2] },
		"order":       func(r *Result) { r.Items[0], r.Items[1] = r.Items[1], r.Items[0] },
	}
	seen := map[string]string{}
	for name, m := range mutations {
		r := example()
		m(r)
		d, err := SubscanDigest(r)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if d == base {
			t.Errorf("%s: digest unchanged", name)
		}
		if other, dup := seen[d.String()]; dup {
			t.Errorf("%s and %s collide", name, other)
		}
		seen[d.String()] = name
	}
}

func TestCanonicalSubscanRejects(t *testing.T) {
	cases := map[string]func(r *Result){
		"incomplete":       func(r *Result) { r.Complete = false },
		"partition 16":     func(r *Result) { r.PartitionID = 16 },
		"epoch 0":          func(r *Result) { r.Epoch = 0 },
		"revision 0":       func(r *Result) { r.MetadataRevision = 0 },
		"indexes differ":   func(r *Result) { r.CapturedAppliedIndex = 6 },
		"bad start":        func(r *Result) { r.Start = []byte("al pha") },
		"empty end":        func(r *Result) { r.End = nil },
		"limit 0":          func(r *Result) { r.Limit = 0 },
		"limit 1001":       func(r *Result) { r.Limit = 1001 },
		"items over limit": func(r *Result) { r.Limit = 2 },
		"bad item key":     func(r *Result) { r.Items[0].Key = []byte(strings.Repeat("k", 129)) },
		"big value":        func(r *Result) { r.Items[0].Value = make([]byte, 262145) },
	}
	for name, m := range cases {
		r := example()
		m(r)
		if _, err := CanonicalSubscan(r); !errors.Is(err, ErrInvalidResult) {
			t.Errorf("%s: err = %v, want ErrInvalidResult", name, err)
		}
	}
	if _, err := CanonicalSubscan(nil); !errors.Is(err, ErrInvalidResult) {
		t.Errorf("nil: err = %v", err)
	}
}
