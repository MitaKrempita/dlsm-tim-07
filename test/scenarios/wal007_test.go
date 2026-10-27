package scenarios

import (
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
	dup, err := breakOrder(segs, 2, false)
	if err != nil || dup[2].Records[0].Sequence != 4 || dup[2].Records[1].Sequence != 5 {
		t.Fatalf("duplicate: %+v %v", dup[2], err)
	}
	dec, err := breakOrder(segs, 2, true)
	if err != nil || dec[2].Records[0].Sequence != 3 || dec[2].Records[1].Sequence != 4 {
		t.Fatalf("decreasing: %+v %v", dec[2], err)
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
	one := layoutSegments([]int64{1, 2}, []int{1, 5}, wal007History(harness.NewGen(4), 0))
	if _, err := breakOrder(one, 1, true); err == nil {
		t.Error("decreasing below sequence 1 accepted")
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
