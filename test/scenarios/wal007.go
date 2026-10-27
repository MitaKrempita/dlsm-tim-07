// Owner: Boki.
//
// wal007.go is CP1-WAL-007, replay of several WAL segments in order (spec
// §29.2), over volumes from the independent builder (walbuild.go).
//
// 1 Initial state: prepared volumes (no engine ever ran on them): node.json,
//   the initial manifest of generation 0, empty sst/ and tmp/, and segments
//   segment-ids holding the six records PUT(alpha,A1), PUT(beta,B1),
//   PUT(alpha,A2), DELETE(beta), PUT(gamma,G), PUT(alpha,A3), spread by
//   records-per-segment (default 2, 5, 9 with 1:2, 3:4, 5:6), every file and
//   directory synced. Values carry non-text bytes (CLAUDE.md §10-K5).
// 2 Operations: valid set: start, READY, GET alpha/beta/gamma, status,
//   PUT(delta,D), SIGKILL, restart, GET all. Two own volumes with a
//   duplicated and a decreasing sequence across the boundary before segment
//   invalid-segment (framing and CRC intact): start only.
// 3 Failpoint or damage: none; the damage of the invalid sets is a history
//   built that way, not an edit of a file.
// 4 Client outcome per mutation: the prepared records are durable by
//   construction; PUT(delta,D) answered 200, so it must survive the SIGKILL.
// 5 Logical model after restart: alpha=A3, beta 404 NOT_FOUND, gamma=G,
//   then also delta=D; the invalid sets have no healthy outcome.
// 6 Files and lifecycle: walRecordsReplayed = 6 and walAppendAttempts = 0 in
//   the fresh process; nextSequence = last prepared sequence + 1 before
//   delta, and delta gets exactly that number; one ACTIVE segment with an
//   ID above every prepared one; the WAL holds no copy of a prepared
//   record. Invalid sets: the process stays alive, ready 503, lifecycle
//   FAILED, lastFatalError.code WAL_SEQUENCE_ORDER, message and log name
//   the segment and offset 24, and the directory is unchanged (no sort, no
//   truncation, no new segment).
// 7 Invariants: I3 (the highest sequence wins, never the segment ID or the
//   listing order), I6, I7 (a wrong history is not repaired), I9. Not
//   proved: durability across an OS crash (CLAUDE.md §10-K13), the recovered
//   immutable's flush (allowed before or after READY), and that the counter
//   interval starts at a reset: replay runs before READY, so the measured
//   interval is the fresh process (counters from 0, resetEpoch recorded).

package scenarios

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
)

var wal007Params = []ParamSpec{
	{Name: "segment-ids", Kind: StringParam, Default: "2,5,9",
		Help: "strogo rastući ID-jevi pripremljenih WAL segmenata, zarezom odvojeni (varijacija: neuzastopni ID-jevi)"},
	{Name: "records-per-segment", Kind: StringParam, Default: "2,2,2",
		Help: "broj od šest zapisa po segmentu, zbir 6; 0 je prazan segment (varijacija: raspodela, granice, prazni segmenti)"},
	{Name: "sequence-gap", Kind: IntParam, Default: "0", Min: 0, Max: 1000,
		Help: "praznina između rednih brojeva: seq_i = 1 + i·(gap+1)"},
	{Name: "invalid-segment", Kind: IntParam, Default: "0", Min: 0, Max: wal007MaxSegments,
		Help: "segment (od 1) čiji prvi zapis krši redosled u podslučajevima nevažećeg redosleda; 0 = poslednji neprazan (varijacija: mesto)"},
}

const (
	wal007NodeID      = "standalone"
	wal007MaxSegments = 16
	wal007Records     = 6
	wal007SequenceOrd = "WAL_SEQUENCE_ORDER"
)

// parseIDs parses a comma-separated, strictly increasing list of WAL
// segment IDs in 1..2^63−1.
func parseIDs(s string) ([]int64, error) {
	parts := strings.Split(s, ",")
	if len(parts) > wal007MaxSegments {
		return nil, fmt.Errorf("segment-ids: %d segmenata, najviše %d", len(parts), wal007MaxSegments)
	}
	ids := make([]int64, 0, len(parts))
	for _, p := range parts {
		id, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil || id < 1 {
			return nil, fmt.Errorf("segment-ids: %q nije ID 1..2^63−1", p)
		}
		if len(ids) > 0 && id <= ids[len(ids)-1] {
			return nil, fmt.Errorf("segment-ids: %d nije veći od %d", id, ids[len(ids)-1])
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// parseCounts parses records-per-segment: n non-negative counts with the
// sum wal007Records.
func parseCounts(s string, n int) ([]int, error) {
	parts := strings.Split(s, ",")
	if len(parts) != n {
		return nil, fmt.Errorf("records-per-segment ima %d brojeva, segment-ids %d", len(parts), n)
	}
	counts := make([]int, 0, n)
	sum := 0
	for _, p := range parts {
		c, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || c < 0 {
			return nil, fmt.Errorf("records-per-segment: %q nije nenegativan ceo broj", p)
		}
		counts = append(counts, c)
		sum += c
	}
	if sum != wal007Records {
		return nil, fmt.Errorf("records-per-segment: zbir %d, mora biti %d", sum, wal007Records)
	}
	return counts, nil
}

// wal007Value is label | 0x00 0xff | six seeded bytes (CLAUDE.md §10-K5).
func wal007Value(gen *harness.Gen, label string) []byte {
	return append(append([]byte(label), 0x00, 0xff), gen.Value(6)...)
}

// wal007History returns the six records of the scenario in order, with
// the sequence 1 + i·(gap+1).
func wal007History(gen *harness.Gen, gap int64) []builtRecord {
	value := func(label string) []byte { return wal007Value(gen, label) }
	recs := []builtRecord{
		{Kind: "PUT", Key: "alpha", Value: value("A1")},
		{Kind: "PUT", Key: "beta", Value: value("B1")},
		{Kind: "PUT", Key: "alpha", Value: value("A2")},
		{Kind: "DELETE", Key: "beta"},
		{Kind: "PUT", Key: "gamma", Value: value("G")},
		{Kind: "PUT", Key: "alpha", Value: value("A3")},
	}
	for i := range recs {
		recs[i].Sequence = 1 + int64(i)*(gap+1)
	}
	return recs
}

// layoutSegments spreads recs over the segments ids, counts[i] records each.
func layoutSegments(ids []int64, counts []int, recs []builtRecord) []builtSegment {
	segs := make([]builtSegment, len(ids))
	next := 0
	for i, id := range ids {
		segs[i] = builtSegment{WalSegmentID: id, Records: slices.Clone(recs[next : next+counts[i]])}
		next += counts[i]
	}
	return segs
}

// resolveInvalid returns the 0-based index of the segment whose first
// record breaks the order: param from 1, or 0 for the last non-empty one.
// It must hold records and follow a segment that holds records.
func resolveInvalid(segs []builtSegment, param int64) (int, error) {
	idx := int(param) - 1
	if param == 0 {
		idx = -1
		for i, s := range segs {
			if len(s.Records) > 0 {
				idx = i
			}
		}
	}
	if idx < 0 || idx >= len(segs) || len(segs[idx].Records) == 0 {
		return 0, fmt.Errorf("invalid-segment %d nije neprazan segment", param)
	}
	for _, s := range segs[:idx] {
		if len(s.Records) > 0 {
			return idx, nil
		}
	}
	return 0, fmt.Errorf("invalid-segment %d nema raniji neprazan segment", param)
}

func cloneSegments(segs []builtSegment) []builtSegment {
	out := make([]builtSegment, len(segs))
	for i, s := range segs {
		out[i] = builtSegment{WalSegmentID: s.WalSegmentID, Records: slices.Clone(s.Records)}
	}
	return out
}

// invalidLayout returns the layout of the invalid-order volumes, which
// are independent of the valid one (spec §29.2): segs itself when two
// segments hold records, otherwise segs with one record moved across a
// boundary, so every records-per-segment the staff may choose (§30) still
// has a boundary to break: the last record to the next segment, else the
// first to the previous one, else (one segment only) the last record into
// a new segment with the next ID.
func invalidLayout(segs []builtSegment) []builtSegment {
	out := cloneSegments(segs)
	var full []int
	for i, s := range out {
		if len(s.Records) > 0 {
			full = append(full, i)
		}
	}
	if len(full) != 1 {
		return out
	}
	i := full[0]
	recs := out[i].Records
	switch {
	case i+1 < len(out):
		out[i].Records = recs[:len(recs)-1]
		out[i+1].Records = []builtRecord{recs[len(recs)-1]}
	case i > 0:
		out[i].Records = recs[1:]
		out[i-1].Records = []builtRecord{recs[0]}
	case out[i].WalSegmentID < math.MaxInt64:
		out[i].Records = recs[:len(recs)-1]
		out = append(out, builtSegment{WalSegmentID: out[i].WalSegmentID + 1, Records: []builtRecord{recs[len(recs)-1]}})
	default: // the largest ID: the new segment goes before it
		out[i].Records = recs[1:]
		out = append([]builtSegment{{WalSegmentID: out[i].WalSegmentID - 1, Records: []builtRecord{recs[0]}}}, out...)
	}
	return out
}

// breakOrder returns a copy of segs whose segment idx restarts its
// sequences at L (duplicate) or L−1 (decreasing), where L is the highest
// sequence of the earlier segments; inside the segment they still rise by
// one, so framing, CRC and the in-segment order stay valid. When L is 1,
// the earlier sequences move up by one first, so L−1 is still a valid
// sequence (never 0).
func breakOrder(segs []builtSegment, idx int, decreasing bool) []builtSegment {
	out := cloneSegments(segs)
	highest := func() int64 {
		var h int64
		for _, s := range out[:idx] {
			for _, r := range s.Records {
				h = max(h, r.Sequence)
			}
		}
		return h
	}
	if decreasing && highest() <= 1 {
		for i := range out[:idx] {
			for j := range out[i].Records {
				out[i].Records[j].Sequence++
			}
		}
	}
	start := highest()
	if decreasing {
		start--
	}
	for j := range out[idx].Records {
		out[idx].Records[j].Sequence = start + int64(j)
	}
	return out
}

// inspected is r as "inspect wal" shows it.
func (r builtRecord) inspected() walInspectRecord {
	vl := len(r.Value)
	if r.Kind == "DELETE" {
		vl = 0
	}
	return walInspectRecord{MutationSequence: r.Sequence, Kind: r.Kind, Tombstone: r.Kind == "DELETE", Key: r.Key, ValueLength: vl}
}

func inspectedRecords(recs []builtRecord) []walInspectRecord {
	out := make([]walInspectRecord, 0, len(recs))
	for _, r := range recs {
		out = append(out, r.inspected())
	}
	return out
}

// protectingSegments returns the IDs of the segments that hold records, in
// ascending order: over the initial manifest (flushedThroughSequence 0)
// every record is replayed, so these are the segments that protect it.
func protectingSegments(segs []builtSegment) []int64 {
	ids := make([]int64, 0, len(segs))
	for _, s := range segs {
		if len(s.Records) > 0 {
			ids = append(ids, s.WalSegmentID)
		}
	}
	return ids
}

// checkPrepared requires "inspect wal" of a prepared volume to show
// exactly the built segments, VALID, with the built records.
func checkPrepared(segs []builtSegment, w *walInspect) error {
	if len(w.Segments) != len(segs) {
		return fmt.Errorf("%d segmenata, izgrađeno %d", len(w.Segments), len(segs))
	}
	for i, s := range w.Segments {
		want := segs[i]
		if s.SegmentID != want.WalSegmentID || s.Status != "VALID" || !slices.Equal(s.Records, inspectedRecords(want.Records)) {
			return fmt.Errorf("segment %d (%s, %d zapisa) ≠ izgrađen %d (%d zapisa)", s.SegmentID, s.Status, len(s.Records), want.WalSegmentID, len(want.Records))
		}
	}
	return nil
}

// checkNoCopies requires every prepared segment still on disk to hold
// exactly its built records (recovery never appends to an old segment) and
// every other segment together to hold exactly the record delta.
func checkNoCopies(segs []builtSegment, w *walInspect, delta walInspectRecord) error {
	built := map[int64][]walInspectRecord{}
	for _, s := range segs {
		built[s.WalSegmentID] = inspectedRecords(s.Records)
	}
	var others []walInspectRecord
	for _, s := range w.Segments {
		if s.Status != "VALID" {
			return fmt.Errorf("segment %d: status %s", s.SegmentID, s.Status)
		}
		if want, ok := built[s.SegmentID]; ok {
			if !slices.Equal(s.Records, want) {
				return fmt.Errorf("pripremljen segment %d ima %d zapisa, izgrađen sa %d", s.SegmentID, len(s.Records), len(want))
			}
			continue
		}
		others = append(others, s.Records...)
	}
	if !slices.Equal(others, []walInspectRecord{delta}) {
		return fmt.Errorf("novi segmenti imaju %d zapisa %v, očekivan samo %s seq %d", len(others), others, delta.Key, delta.MutationSequence)
	}
	return nil
}

type wal007Run struct {
	walCase
}

func runWAL007(ctx context.Context, env *Env) error {
	env.Phase("params")
	ids, err := parseIDs(env.Params.String("segment-ids"))
	if err != nil {
		return Fail("params", "%v", err)
	}
	counts, err := parseCounts(env.Params.String("records-per-segment"), len(ids))
	if err != nil {
		return Fail("params", "%v", err)
	}
	gen := harness.NewGen(env.Seed)
	recs := wal007History(gen, env.Params.Int("sequence-gap"))
	deltaValue := wal007Value(gen, "D")
	segs := layoutSegments(ids, counts, recs)
	invSegs := invalidLayout(segs)
	invalid, err := resolveInvalid(invSegs, env.Params.Int("invalid-segment"))
	if err != nil {
		return Fail("params", "%v", err)
	}
	r := &wal007Run{walCase{ctx: ctx, env: env, opts: harness.StartOptions{NodeID: wal007NodeID, TestMode: true}}}
	// Independent volumes; the invalid sets first, so a report also shows
	// how far the cases that need no mutation path got.
	for _, decreasing := range []bool{false, true} {
		if err := r.invalidOrder(invSegs, invalid, decreasing); err != nil {
			return err
		}
	}
	return r.valid(segs, recs, deltaValue)
}

// prepare creates a subcase with a node over a freshly built volume.
func (r *wal007Run) prepare(name string, segs []builtSegment) (*walNode, *dirState, error) {
	r.env.Phase(name + "/build")
	n, err := r.newNode(name)
	if err != nil {
		return nil, nil, err
	}
	if err = buildVolume(n.sub.DataDir, wal007NodeID, segs); err != nil {
		return nil, nil, Fail(name+"/build", "graditelj: %v", err)
	}
	n.sub.Note(fmt.Sprintf("prepared volume: %d WAL segments from walbuild.go", len(segs)))
	if err = r.save(n, "prepared", segs); err != nil {
		return nil, nil, err
	}
	d0, err := r.disk(n, "prepared")
	return n, d0, err
}

func (r *wal007Run) invalidOrder(segs []builtSegment, idx int, decreasing bool) error {
	name := "order-duplicate"
	if decreasing {
		name = "order-decreasing"
	}
	bad := breakOrder(segs, idx, decreasing)
	n, d0, err := r.prepare(name, bad)
	if err != nil {
		return err
	}
	badID := bad[idx].WalSegmentID
	r.env.RecordID(name+".walSegmentId", strconv.FormatInt(badID, 10))

	// The inspector sees the same violation in the same place.
	w, code, err := r.inspectWALAnyExit(n, "prepared")
	if err != nil {
		return err
	}
	if code == 0 {
		return Fail(name+"/build", "inspect wal prihvata nevažeći redosled (exit 0)")
	}
	if err = orderViolationAt(w, bad, idx); err != nil {
		return Fail(name+"/build", "inspect wal: %v", err)
	}

	phase := name + "/recovery"
	r.env.Phase(phase)
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	if err = harness.Restart(ctx, n.node, r.opts); err != nil {
		return err
	}
	st, err := harness.WaitFailed(ctx, n.cl, n.node)
	if err != nil {
		return Fail(phase, "nevažeći redosled ne daje živ FAILED: %v%s", err, stderrTail(n.node))
	}
	if err = r.save(n, "status-failed", st); err != nil {
		return err
	}
	// The category is compared exactly (CLAUDE.md §10-G13); the message
	// only has to name the segment and the offset, in any wording.
	if st.LastFatalError == nil || st.LastFatalError.Code != wal007SequenceOrd || !namesSegmentAndOffset(st.LastFatalError.Message, badID) {
		return Fail(phase, "lastFatalError=%+v, očekivan %s sa segmentom %d i offset-om %d", st.LastFatalError, wal007SequenceOrd, badID, walSegmentHeaderBytes)
	}
	if err = waitFailedLog(ctx, n.node.StdoutPath(n.node.Starts()), wal007SequenceOrd, badID); err != nil {
		return Fail(phase, "log: %v", err)
	}
	d1, err := readDirState(n.sub.DataDir, true)
	if err != nil {
		return err
	}
	if err = sameFiles(d0, d1, "LOCK"); err != nil {
		return Fail(phase, "oporavak nevažećeg redosleda je menjao direktorijum: %v", err)
	}
	if err = r.stop(n); err != nil {
		return err
	}
	r.env.OraclePassed(name + ": FAILED " + wal007SequenceOrd + " na segmentu " + strconv.FormatInt(badID, 10) + ", direktorijum nepromenjen")
	return nil
}

// orderViolationAt requires the segments before idx VALID and segment idx
// CORRUPT with WAL_SEQUENCE_ORDER at offset 24, its first frame.
func orderViolationAt(w *walInspect, segs []builtSegment, idx int) error {
	if len(w.Segments) != len(segs) {
		return fmt.Errorf("%d segmenata, izgrađeno %d", len(w.Segments), len(segs))
	}
	for i, s := range w.Segments[:idx+1] {
		if s.SegmentID != segs[i].WalSegmentID {
			return fmt.Errorf("segment %d na mestu %d, očekivan %d", s.SegmentID, i, segs[i].WalSegmentID)
		}
		if i < idx && s.Status != "VALID" {
			return fmt.Errorf("segment %d: status %s", s.SegmentID, s.Status)
		}
	}
	s := w.Segments[idx]
	if s.Status != "CORRUPT" || s.Corruption == nil || s.Corruption.Category != wal007SequenceOrd || s.Corruption.Offset != walSegmentHeaderBytes {
		return fmt.Errorf("segment %d: status %s, corruption %+v", s.SegmentID, s.Status, s.Corruption)
	}
	return nil
}

// namesSegmentAndOffset reports whether text holds the segment ID and the
// offset of the first frame (24) as numbers, in any wording: "segment 9",
// a file name with the 20-digit ID, "offset 24" or "byte 24" all count.
// When the ID is 24 itself, the number must appear twice.
func namesSegmentAndOffset(text string, walSegmentID int64) bool {
	idSeen, offsetSeen := 0, 0
	for _, tok := range strings.FieldsFunc(text, func(r rune) bool { return r < '0' || r > '9' }) {
		v, err := strconv.ParseInt(tok, 10, 64)
		if err != nil {
			continue
		}
		if v == walSegmentID {
			idSeen++
		}
		if v == walSegmentHeaderBytes {
			offsetSeen++
		}
	}
	if walSegmentID == walSegmentHeaderBytes {
		return idSeen >= 2
	}
	return idSeen > 0 && offsetSeen > 0
}

// waitFailedLog polls the JSON Lines log at path (bounded by ctx) for the
// engine.failed event with category whose message names the segment and
// offset 24. The event is written next to the status change, so it may
// trail it.
func waitFailedLog(ctx context.Context, path, category string, walSegmentID int64) error {
	tick := time.NewTicker(harness.DefaultPollInterval)
	defer tick.Stop()
	for {
		found, err := hasFailedLog(path, category, walSegmentID)
		if err != nil || found {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("nema engine.failed sa category=%s, segmentom %d i offset-om 24 u %s: %w", category, walSegmentID, path, ctx.Err())
		case <-tick.C:
		}
	}
}

func hasFailedLog(path, category string, walSegmentID int64) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		var line struct {
			Event    string `json:"event"`
			Category string `json:"category"`
			Message  string `json:"message"`
		}
		if json.Unmarshal(sc.Bytes(), &line) == nil && line.Event == "engine.failed" &&
			line.Category == category && namesSegmentAndOffset(line.Message, walSegmentID) {
			return true, nil
		}
	}
	return false, sc.Err()
}

func (r *wal007Run) valid(segs []builtSegment, recs []builtRecord, deltaValue []byte) error {
	n, _, err := r.prepare("valid", segs)
	if err != nil {
		return err
	}
	w0, err := r.inspectWAL(n, "prepared")
	if err != nil {
		return Fail("valid/build", "%v", err)
	}
	if err = checkPrepared(segs, w0); err != nil {
		return Fail("valid/build", "inspect wal ne vidi izgrađene zapise: %v", err)
	}
	maxSeq := recs[len(recs)-1].Sequence
	maxID := segs[len(segs)-1].WalSegmentID
	model := kvState{}
	for _, rec := range recs {
		model.apply(mutation{Kind: rec.Kind, Key: rec.Key, Value: rec.Value})
	}
	keys := []string{"alpha", "beta", "gamma"}

	r.env.Phase("valid/recovery")
	if err = r.startReady(n, nil); err != nil {
		return err
	}
	st, err := r.status(n, "ready")
	if err != nil {
		return err
	}
	r.env.RecordID("resetEpoch", strconv.FormatInt(st.Stats.ResetEpoch, 10))
	if err = recoveryCounters(st, wal007Records, 0); err != nil {
		return Fail("valid/recovery", "%v", err)
	}
	if st.NextSequence == nil || *st.NextSequence != maxSeq+1 {
		return Fail("valid/recovery", "nextSequence %s, očekivano %d", showSeq(st.NextSequence), maxSeq+1)
	}
	active, err := oneActive(st, maxID)
	if err != nil {
		return Fail("valid/recovery", "%v", err)
	}
	r.env.RecordID("activeWalSegmentId", strconv.FormatInt(active, 10))
	if im := st.ImmutableMemtable; im != nil {
		if im.EntryCount != int64(len(keys)) {
			return Fail("valid/recovery", "oporavljena nepromenljiva MemTable ima %d ključeva, očekivano %d", im.EntryCount, len(keys))
		}
		// Bound to every old segment that protects it (§21.2 step 10): with
		// flushedThroughSequence 0 that is every non-empty prepared segment.
		if want := protectingSegments(segs); !slices.Equal(im.WalSegmentIDs, want) {
			return Fail("valid/recovery", "oporavljena MemTable vezana za segmente %v, očekivano %v", im.WalSegmentIDs, want)
		}
	}
	r.env.OraclePassed("valid: replay 6 zapisa, nextSequence, nov ACTIVE segment")

	r.env.Phase("valid/read")
	if err = r.expectModel(n, model, keys); err != nil {
		return err
	}
	r.env.OraclePassed("valid: alpha=A3, beta NOT_FOUND, gamma=G")

	r.env.Phase("valid/delta")
	if err = n.cl.Put(r.ctx, "delta", deltaValue).Expect(http.StatusOK, ""); err != nil {
		return Fail("valid/delta", "PUT delta: %v", err)
	}
	model.apply(mutation{Kind: "PUT", Key: "delta", Value: deltaValue})
	keys = append(keys, "delta")
	st, err = r.status(n, "after-delta")
	if err != nil {
		return err
	}
	if st.ActiveMemtable == nil || st.ActiveMemtable.MaxSequence == nil || *st.ActiveMemtable.MaxSequence != maxSeq+1 {
		return Fail("valid/delta", "delta nije dobila redni broj %d (nijedan <= %d ne sme ponovo)", maxSeq+1, maxSeq)
	}

	r.env.Phase("valid/kill")
	if err = r.stop(n); err != nil {
		return err
	}
	w1, err := r.inspectWAL(n, "after-kill")
	if err != nil {
		return err
	}
	delta := builtRecord{Sequence: maxSeq + 1, Kind: "PUT", Key: "delta", Value: deltaValue}.inspected()
	if err = checkNoCopies(segs, w1, delta); err != nil {
		return Fail("valid/kill", "%v", err)
	}
	r.env.OraclePassed("valid: WAL bez kopija pripremljenih zapisa, delta jednom")

	r.env.Phase("valid/restart")
	if err = r.startReady(n, nil); err != nil {
		return err
	}
	st, err = r.status(n, "restart")
	if err != nil {
		return err
	}
	if st.NextSequence == nil || *st.NextSequence != maxSeq+2 {
		return Fail("valid/restart", "nextSequence %s, očekivano %d", showSeq(st.NextSequence), maxSeq+2)
	}
	if err = r.expectModel(n, model, keys); err != nil {
		return err
	}
	r.env.OraclePassed("valid: posle drugog restarta i delta=D")
	return r.stop(n)
}

// expectModel GETs every key and compares exact bytes; an absent key must
// be 404 NOT_FOUND (an empty value would be 200 "").
func (r *wal007Run) expectModel(n *walNode, model kvState, keys []string) error {
	phase := n.sub.Name + "/read"
	for _, k := range keys {
		res := n.cl.Get(r.ctx, k)
		want, ok := model[k]
		if !ok {
			if err := res.Expect(http.StatusNotFound, "NOT_FOUND"); err != nil {
				return Fail(phase, "GET %s: %v", k, err)
			}
			continue
		}
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return Fail(phase, "GET %s: %v", k, err)
		}
		if !bytes.Equal(res.Value, want) {
			return Fail(phase, "GET %s: bajtovi se razlikuju od modela", k)
		}
	}
	return nil
}
