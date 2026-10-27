package scenarios

import (
	"slices"
	"strings"
	"testing"
)

func TestParseHookOrder(t *testing.T) {
	hooks, err := parseHookOrder("manifest-load,tail-truncate,replay", 1)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"recovery.after-manifest-load", "recovery.after-wal-tail-truncate",
		"recovery.after-wal-replay.before-ready", "recovery.after-wal-replay.before-ready"}
	if !slices.Equal(hooks, want) {
		t.Fatalf("got %v", hooks)
	}
	if hooks, err = parseHookOrder(" replay , manifest-load", 0); err != nil || len(hooks) != 2 || hooks[1] != "recovery.after-manifest-load" {
		t.Fatalf("got %v, %v", hooks, err)
	}
	for _, bad := range []string{"", "replay,", "recovery.after-manifest-load", strings.Repeat("replay,", 8) + "replay"} {
		if _, err := parseHookOrder(bad, 0); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestWAL008ParamDefaults(t *testing.T) {
	p, err := ResolveParams(wal008Params, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseHookOrder(p.String("hook-order"), p.Int("last-hook-repeats")); err != nil {
		t.Fatal(err)
	}
}

func TestCheckWALCrashStates(t *testing.T) {
	frames := cat(header, n(40, 'a'), n(35, 'b'))
	torn := cat(frames, n(20, 't'))
	s0 := tree(t, map[string][]byte{pathManifest: []byte(testManifest), walRel(1): cat(header, n(31, 'x')), walRel(2): torn})
	tail := &walTail{Rel: walRel(2), ValidEnd: int64(len(frames))}
	protected := map[string]bool{walRel(2): true}
	same := tree(t, map[string][]byte{walRel(1): cat(header, n(31, 'x')), walRel(2): torn})
	cutState := tree(t, map[string][]byte{walRel(1): cat(header, n(31, 'x')), walRel(2): frames})
	newEmpty := tree(t, map[string][]byte{walRel(2): frames, walRel(7): header})

	cut, err := checkWALCrashStates(s0, tail, protected, []*dirState{same, cutState, cutState, newEmpty})
	if err != nil || cut != 2 {
		t.Fatalf("valid sequence: cut=%d err=%v", cut, err)
	}
	if cut, err = checkWALCrashStates(s0, tail, protected, []*dirState{same}); err != nil || cut != 0 {
		t.Fatalf("no cut yet: cut=%d err=%v", cut, err)
	}

	bad := map[string][]*dirState{
		"cut too far":         {tree(t, map[string][]byte{walRel(1): cat(header, n(31, 'x')), walRel(2): frames[:len(frames)-1]})},
		"other segment cut":   {tree(t, map[string][]byte{walRel(1): header, walRel(2): torn})},
		"replay appended":     {tree(t, map[string][]byte{walRel(1): cat(header, n(31, 'x')), walRel(2): cat(frames, n(40, 'a'))})},
		"grew after cut":      {cutState, same},
		"rewritten bytes":     {tree(t, map[string][]byte{walRel(1): cat(header, n(31, 'y')), walRel(2): torn})},
		"protected removed":   {tree(t, map[string][]byte{walRel(1): cat(header, n(31, 'x'))})},
		"new segment records": {tree(t, map[string][]byte{walRel(2): torn, walRel(8): cat(header, n(31, 'z'))})},
		"removed came back":   {tree(t, map[string][]byte{walRel(2): torn}), same},
	}
	for name, states := range bad {
		if _, err := checkWALCrashStates(s0, tail, protected, states); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	// A torn segment without uncovered records may be cut and then removed
	// by step 13 in the same start: that counts as the cut.
	gone := tree(t, map[string][]byte{walRel(1): cat(header, n(31, 'x'))})
	if cut, err := checkWALCrashStates(s0, tail, map[string]bool{}, []*dirState{same, gone}); err != nil || cut != 2 {
		t.Fatalf("removed torn segment: cut=%d err=%v", cut, err)
	}
	// Without a torn tail nothing may shrink.
	if _, err := checkWALCrashStates(s0, nil, protected, []*dirState{cutState}); err == nil {
		t.Error("cut without a torn tail accepted")
	}
}

func TestSameRecords(t *testing.T) {
	rec := func(seq int64, key string) walInspectRecord {
		return walInspectRecord{MutationSequence: seq, Kind: "PUT", Key: key, ValueLength: 3}
	}
	seg := func(id int64, recs ...walInspectRecord) walInspectSegment {
		return walInspectSegment{SegmentID: id, Status: "VALID", Records: recs}
	}
	// Sequences 1..2 are covered (flushedThroughSequence 2), 3..4 are not.
	w0 := &walInspect{Segments: []walInspectSegment{seg(1, rec(1, "a"), rec(2, "b")), seg(2, rec(3, "c"), rec(4, "d"))}}
	if err := sameRecords(w0, w0, 2, 1); err != nil {
		t.Fatal(err)
	}
	coveredGone := &walInspect{Segments: []walInspectSegment{seg(2, rec(3, "c"), rec(4, "d"))}}
	if err := sameRecords(w0, coveredGone, 2, 1); err != nil {
		t.Fatalf("step 13 removed a covered segment: %v", err)
	}
	for name, w := range map[string]*walInspect{
		"uncovered record lost": {Segments: []walInspectSegment{seg(1, rec(1, "a"), rec(2, "b")), seg(2, rec(3, "c"))}},
		"replay appended copy":  {Segments: []walInspectSegment{seg(2, rec(3, "c"), rec(4, "d")), seg(5, rec(3, "c"))}},
		"covered copy":          {Segments: []walInspectSegment{seg(1, rec(1, "a"), rec(2, "b")), seg(2, rec(3, "c"), rec(4, "d")), seg(5, rec(2, "b"))}},
		"covered invented":      {Segments: []walInspectSegment{seg(2, rec(3, "c"), rec(4, "d")), seg(5, rec(1, "z"))}},
	} {
		if err := sameRecords(w0, w, 2, 1); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestWAL008ViewEqual(t *testing.T) {
	model := kvState{"k-empty": {}, "k-a": {0x00, 0xff}}
	keys := []string{"k-a", "k-del", "k-empty"}
	v := modelView(model, keys)
	if err := v.equal(modelView(model, keys)); err != nil {
		t.Fatal(err)
	}
	// An empty value is not absence.
	gone := kvState{"k-a": {0x00, 0xff}}
	if v.equal(modelView(gone, keys)) == nil {
		t.Error("empty value equal to absent key")
	}
	other := kvState{"k-empty": {}, "k-a": {0x00, 0xfe}}
	if v.equal(modelView(other, keys)) == nil {
		t.Error("different bytes accepted")
	}
}
