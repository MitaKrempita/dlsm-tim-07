package scenarios

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"dlsm/test/harness"
)

func TestWAL007Params(t *testing.T) {
	p, err := ResolveParams(wal007Params, nil)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := parseIDs(p.String("segment-ids"))
	if err != nil {
		t.Fatal(err)
	}
	counts, err := parseCounts(p.String("records-per-segment"), len(ids))
	if err != nil {
		t.Fatal(err)
	}
	segs := layoutSegments(ids, counts, wal007History(harness.NewGen(1), p.Int("sequence-gap")))
	// The default layout is the spec's: 2 = 1,2; 5 = 3,4; 9 = 5,6.
	want := map[int64][]int64{2: {1, 2}, 5: {3, 4}, 9: {5, 6}}
	for _, s := range segs {
		var seqs []int64
		for _, r := range s.Records {
			seqs = append(seqs, r.Sequence)
		}
		if w := want[s.WalSegmentID]; len(seqs) != len(w) || seqs[0] != w[0] || seqs[1] != w[1] {
			t.Errorf("segment %d: %v", s.WalSegmentID, seqs)
		}
	}
	if segs[1].Records[1].Kind != "DELETE" || segs[1].Records[1].Key != "beta" || segs[2].Records[1].Key != "alpha" {
		t.Errorf("history order: %+v", segs)
	}
	idx, err := resolveInvalid(segs, p.Int("invalid-segment"))
	if err != nil || idx != 2 {
		t.Fatalf("default invalid segment %d, %v", idx, err)
	}

	for _, bad := range []string{"", "0,1", "5,5", "9,2", "x"} {
		if _, err := parseIDs(bad); err == nil {
			t.Errorf("segment-ids %q accepted", bad)
		}
	}
	for _, bad := range []string{"2,2", "2,2,3", "-1,4,3", "a,2,4"} {
		if _, err := parseCounts(bad, 3); err == nil {
			t.Errorf("records-per-segment %q accepted", bad)
		}
	}
}

func TestWAL007LayoutWithGapsAndEmptySegments(t *testing.T) {
	recs := wal007History(harness.NewGen(2), 4)
	segs := layoutSegments([]int64{3, 4, 10, 20}, []int{1, 0, 3, 2}, recs)
	if len(segs[1].Records) != 0 || segs[2].Records[0].Sequence != 6 || segs[3].Records[1].Sequence != 26 {
		t.Fatalf("layout %+v", segs)
	}
	// Index 1 (from 1) has no earlier segment, index 2 is empty.
	for _, p := range []int64{1, 2, 5} {
		if _, err := resolveInvalid(segs, p); err == nil {
			t.Errorf("invalid-segment %d accepted", p)
		}
	}
	if idx, err := resolveInvalid(segs, 3); err != nil || idx != 2 {
		t.Fatalf("invalid-segment 3: %d %v", idx, err)
	}
}

func TestBreakOrder(t *testing.T) {
	segs := layoutSegments([]int64{2, 5, 9}, []int{2, 2, 2}, wal007History(harness.NewGen(3), 0))
	dup := breakOrder(segs, 2, false)
	if dup[2].Records[0].Sequence != 4 || dup[2].Records[1].Sequence != 5 {
		t.Fatalf("duplicate: %+v", dup[2])
	}
	dec := breakOrder(segs, 2, true)
	if dec[2].Records[0].Sequence != 3 || dec[2].Records[1].Sequence != 4 {
		t.Fatalf("decreasing: %+v", dec[2])
	}
	if segs[2].Records[0].Sequence != 5 {
		t.Fatal("breakOrder changed its input")
	}
	// Framing and CRC stay valid: every frame encodes.
	for _, s := range dec {
		if _, err := segmentBytes(s); err != nil {
			t.Fatal(err)
		}
	}
	// Only sequence 1 before the boundary: the earlier records move up,
	// so the decreasing first sequence is 1 below 2, never 0.
	one := layoutSegments([]int64{1, 2}, []int{1, 5}, wal007History(harness.NewGen(4), 0))
	low := breakOrder(one, 1, true)
	if low[0].Records[0].Sequence != 2 || low[1].Records[0].Sequence != 1 {
		t.Fatalf("decreasing after sequence 1: %+v", low)
	}
	if err := orderBroken(low, 1); err != nil {
		t.Fatal(err)
	}
}

// orderBroken checks, independently of breakOrder, that segment idx starts
// at or below the highest sequence of the earlier segments while every
// segment stays strictly increasing inside.
func orderBroken(segs []builtSegment, idx int) error {
	var highest int64
	for i, s := range segs {
		for j, r := range s.Records {
			if r.Sequence < 1 || j > 0 && r.Sequence <= s.Records[j-1].Sequence {
				return fmt.Errorf("segment %d: sequence %d", s.WalSegmentID, r.Sequence)
			}
		}
		if i < idx {
			for _, r := range s.Records {
				highest = max(highest, r.Sequence)
			}
		}
	}
	if first := segs[idx].Records[0].Sequence; first > highest {
		return fmt.Errorf("segment %d starts at %d above %d", segs[idx].WalSegmentID, first, highest)
	}
	return nil
}

// Every records-per-segment the staff may choose gives both invalid
// subcases a boundary to break (§30), with the default invalid-segment.
func TestInvalidLayoutForEveryDistribution(t *testing.T) {
	for _, tc := range []struct {
		ids    []int64
		counts []int
	}{
		{[]int64{2, 5, 9}, []int{6, 0, 0}},
		{[]int64{2, 5, 9}, []int{0, 6, 0}},
		{[]int64{2, 5, 9}, []int{0, 0, 6}},
		{[]int64{2, 5, 9}, []int{1, 5, 0}},
		{[]int64{9}, []int{6}},
		{[]int64{math.MaxInt64}, []int{6}},
		{[]int64{2, 5, 9}, []int{2, 2, 2}},
	} {
		segs := layoutSegments(tc.ids, tc.counts, wal007History(harness.NewGen(6), 0))
		inv := invalidLayout(segs)
		idx, err := resolveInvalid(inv, 0)
		if err != nil {
			t.Errorf("%v %v: %v", tc.ids, tc.counts, err)
			continue
		}
		var total int
		for i, s := range inv {
			total += len(s.Records)
			if i > 0 && s.WalSegmentID <= inv[i-1].WalSegmentID {
				t.Errorf("%v %v: IDs not increasing: %+v", tc.ids, tc.counts, inv)
			}
		}
		if total != wal007Records {
			t.Errorf("%v %v: %d records", tc.ids, tc.counts, total)
		}
		for _, decreasing := range []bool{false, true} {
			if err := orderBroken(breakOrder(inv, idx, decreasing), idx); err != nil {
				t.Errorf("%v %v decreasing=%t: %v", tc.ids, tc.counts, decreasing, err)
			}
		}
	}
	if segs := layoutSegments([]int64{2, 5, 9}, []int{2, 2, 2}, wal007History(harness.NewGen(7), 0)); len(invalidLayout(segs)) != 3 ||
		len(invalidLayout(segs)[0].Records) != 2 {
		t.Error("a layout with two non-empty segments was changed")
	}
}

func TestNamesSegmentAndOffset(t *testing.T) {
	for text, want := range map[string]bool{
		"wal segment 9 corrupt at offset 24: WAL_SEQUENCE_ORDER: first mutation sequence 4 is not above 4": true,
		"wal/wal-00000000000000000009.log: byte 24: sequence order":                                        true,
		"segment 9 corrupt at offset 31":                                                                   false,
		"segment 5 corrupt at offset 24":                                                                   false,
		"sequence order violated":                                                                          false,
	} {
		if got := namesSegmentAndOffset(text, 9); got != want {
			t.Errorf("%q: %t", text, got)
		}
	}
	if namesSegmentAndOffset("segment 24 corrupt", 24) || !namesSegmentAndOffset("segment 24 at offset 24", 24) {
		t.Error("segment ID 24 must appear besides the offset")
	}
}

func TestProtectingSegments(t *testing.T) {
	segs := layoutSegments([]int64{3, 4, 10, 20}, []int{2, 0, 2, 2}, wal007History(harness.NewGen(8), 0))
	if got := protectingSegments(segs); !slices.Equal(got, []int64{3, 10, 20}) {
		t.Fatalf("got %v", got)
	}
}

func TestCheckNoCopies(t *testing.T) {
	segs := layoutSegments([]int64{2, 5}, []int{3, 3}, wal007History(harness.NewGen(5), 0))
	delta := builtRecord{Sequence: 7, Kind: "PUT", Key: "delta", Value: []byte{1}}.inspected()
	seg := func(id int64, recs ...walInspectRecord) walInspectSegment {
		return walInspectSegment{SegmentID: id, Status: "VALID", Records: recs}
	}
	ok := &walInspect{Segments: []walInspectSegment{
		seg(2, inspectedRecords(segs[0].Records)...), seg(5, inspectedRecords(segs[1].Records)...), seg(10, delta)}}
	if err := checkNoCopies(segs, ok, delta); err != nil {
		t.Fatal(err)
	}
	flushed := &walInspect{Segments: []walInspectSegment{seg(10, delta)}}
	if err := checkNoCopies(segs, flushed, delta); err != nil {
		t.Fatalf("covered segments removed: %v", err)
	}
	for name, w := range map[string]*walInspect{
		"copy in new segment":  {Segments: []walInspectSegment{seg(10, segs[0].Records[0].inspected(), delta)}},
		"appended to old":      {Segments: []walInspectSegment{seg(2, append(inspectedRecords(segs[0].Records), delta)...)}},
		"delta missing":        {Segments: []walInspectSegment{seg(10)}},
		"delta twice":          {Segments: []walInspectSegment{seg(10, delta), seg(11, delta)}},
		"old segment cut":      {Segments: []walInspectSegment{seg(2, inspectedRecords(segs[0].Records[:2])...), seg(10, delta)}},
		"reused sequence <= 6": {Segments: []walInspectSegment{seg(10, builtRecord{Sequence: 6, Kind: "PUT", Key: "delta", Value: []byte{1}}.inspected())}},
	} {
		if err := checkNoCopies(segs, w, delta); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}
