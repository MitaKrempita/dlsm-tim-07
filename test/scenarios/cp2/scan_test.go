package cp2

import (
	"slices"
	"testing"

	"dlsm/test/harness"
)

// The scan oracle is independent of the production merge (CP2 §31.3): a
// global sort of 16 maps, a half-open byte range and the global limit.
func TestScanModelOracle(t *testing.T) {
	f := &fixture{}
	for p := range f.model {
		f.model[p] = map[string][]byte{}
	}
	f.model[13]["alpha"] = []byte("A")
	f.model[7]["beta"] = []byte{}
	f.model[13]["gamma"] = []byte{0x00, 0xff}
	f.model[0]["j-below"] = []byte("x")
	f.model[1]["m-above"] = []byte("y")
	want := []harness.Item{{Key: "alpha", Value: []byte("A")}, {Key: "beta", Value: []byte{}}, {Key: "gamma", Value: []byte{0x00, 0xff}}}
	if got := f.scanModel("a", "h", 1000); sameItems(got, want) != nil {
		t.Fatalf("whole range: %v", got)
	}
	if got := f.scanModel("a", "h", 2); sameItems(got, want[:2]) != nil {
		t.Fatalf("limit: %v", got)
	}
	if got := f.scanModel("alpha", "gamma", 1000); sameItems(got, want[:2]) != nil {
		t.Fatalf("end is exclusive: %v", got)
	}
	if got := f.scanModel("b", "c", 1000); len(got) != 1 || got[0].Key != "beta" || got[0].Value == nil {
		t.Fatalf("empty value must stay a live item: %v", got)
	}
	if got := f.scanModel("k", "l", 1000); len(got) != 0 {
		t.Fatalf("valid range without keys: %v", got)
	}
	if sameItems([]harness.Item{{Key: "alpha", Value: []byte("B")}}, want[:1]) == nil {
		t.Fatal("value bytes not compared")
	}
	if sameItems(want[:2], want[:3]) == nil {
		t.Fatal("length not compared")
	}
}

func TestPrimaryReceipt(t *testing.T) {
	var total int64
	for n := range 5 {
		total += primaryCount(n)
	}
	if total != 16 || primaryCount(0) != 4 || primaryCount(4) != 3 || fullReceipt() != [5]int64{4, 3, 3, 3, 3} {
		t.Fatalf("placement PI §16.3: %v", fullReceipt())
	}
	items := []harness.Item{{Key: "alpha"}, {Key: "gamma"}, {Key: "beta"}}
	// alpha and gamma are both in partition 13 (primary storage-4, index 3).
	if got := remotePartitions(3, items, 2); !slices.Equal(got, []uint32{7}) {
		t.Fatalf("local primary must be skipped: %v", got)
	}
	if got := remotePartitions(0, items, 1); !slices.Equal(got, []uint32{13}) {
		t.Fatalf("first by item order, bounded by max: %v", got)
	}
}

func TestLocalViewPrefix(t *testing.T) {
	s0 := map[string][]byte{"alpha": []byte("A0"), "gamma": []byte("G")}
	s1 := map[string][]byte{"alpha": []byte("A1"), "gamma": []byte("G")}
	s2 := map[string][]byte{"alpha": []byte("A1")}
	states := []map[string][]byte{s0, s1, s2}
	other := harness.Item{Key: "beta", Value: []byte("B")} // partition 7 is ignored
	for i, items := range [][]harness.Item{
		{{Key: "alpha", Value: []byte("A0")}, other, {Key: "gamma", Value: []byte("G")}},
		{{Key: "alpha", Value: []byte("A1")}, other, {Key: "gamma", Value: []byte("G")}},
		{{Key: "alpha", Value: []byte("A1")}, other},
	} {
		if got, err := localView(items, 13, states); err != nil || got != i {
			t.Fatalf("prefix %d: got %d, %v", i, got, err)
		}
	}
	mixed := []harness.Item{{Key: "alpha", Value: []byte("A0")}} // A0 with gamma deleted
	if _, err := localView(mixed, 13, states); err == nil {
		t.Fatal("mix of snapshot sides accepted")
	}
}
