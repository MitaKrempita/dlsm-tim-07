// Owner: Paja.
//
// wal003.go is CP1-WAL-003 (spec §29.2): one changed byte in a complete
// WAL frame or in the segment header is corruption, never a torn tail: the
// node stays FAILED with a stable category, the file keeps its length and
// no later frame is applied.

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
)

var wal003Params = []ParamSpec{
	{Name: "subcases", Kind: StringParam, Default: "a,b,c,d", Help: "a bajt pod CRC-om, b CRC okvira, c dužina ili komplement, d zaglavlje segmenta (§29.2)"},
	{Name: "a-field", Kind: StringParam, Default: "value", Choices: []string{"value", "key", "kind", "sequence"}, Help: "polje pod CRC-om za (a) (§29.2 varijacije)"},
	{Name: "c-field", Kind: StringParam, Default: "complement", Choices: []string{"length", "complement"}, Help: "zaštićena dužina ili njen komplement za (c) (§29.2 varijacije)"},
	{Name: "d-field", Kind: StringParam, Default: "magic", Choices: []string{"magic", "version", "segment-id", "checksum"}, Help: "polje zaglavlja segmenta za (d) (§29.2 varijacije)"},
	{Name: "mask", Kind: IntParam, Default: "1", Min: 1, Max: 255, Help: "XOR maska izmenjenog bajta (§29.2 varijacije)"},
	{Name: "target", Kind: StringParam, Default: "inner", Choices: []string{"inner", "last"}, Help: "ciljni okvir unutrašnji (iza njega kompletan okvir) ili fizički poslednji (§29.2 varijacije)"},
	{Name: "target-op", Kind: StringParam, Default: "PUT", Choices: []string{"PUT", "DELETE"}, Help: "vrsta ciljnog okvira (§29.2 varijacije)"},
}

// wal003Frame is the byte layout of one frame (FORMAT.md, "Okvir zapisa"):
// totalFrameLength u32 | complement u32 | record version u16 | kind u8 |
// reserved u8 | sequence u64 | k u16 | v u32 | key | value | CRC32C u32.
const (
	wal003OffKind     = 10
	wal003OffSequence = 12
	wal003OffKey      = 26
)

// wal003KeyByte reports whether b may appear in a key.
func wal003KeyByte(b byte) bool {
	return b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || strings.IndexByte("._~-", b) >= 0
}

// wal003Edit is the planned change of one subcase: the byte, its offset in
// the segment, the offset inspect must report and the category the first
// failing check of FORMAT.md "Redosled provera" gives.
type wal003Edit struct {
	offset, reported int64
	category, what   string
}

// 1 One prepared volume: three acknowledged mutations only in the WAL
// (first, target, after; with target=last the target is the third), the
// target's frame boundaries computed independently from the sequence of
// frames (header 24 B, each 30 + k + v), SIGKILL; per subcase a clone of
// that stopped volume; 2 one byte XOR mask at the planned offset (file
// length unchanged), inspect wal, start, status, GET/SCAN, SIGKILL, file
// check; 3 the byte change (a) under the CRC (a-field), (b) frame CRC,
// (c) length or complement, (d) segment header field; 4 nothing is served:
// ready 503, GET and SCAN 503 NODE_NOT_READY; 5 no logical state is
// exposed; 6 inspect wal exit ≠ 0 and CORRUPT at the frame start (0 for
// the header) with the expected category; lifecycle FAILED, lastFatalError
// code = that category, message without an absolute path; segment file
// unchanged (no truncation, no repair); walRecordsReplayed 0; 7 I7.
// Expected categories: (a) WAL_FRAME when the changed byte fails a field
// check (kind, key character), else CHECKSUM; (b) CHECKSUM; (c)
// WAL_LENGTH_GUARD; (d) CHECKSUM, the header CRC is checked first. Not
// proven: corruption of an SSTable or the manifest (SST-006).
func runWAL003(ctx context.Context, env *Env) error {
	env.Phase("prepare")
	gen := harness.NewGen(env.Seed)
	base, err := newWALRun(ctx, env, "wal003-base")
	if err != nil {
		return err
	}
	if err := base.start(); err != nil {
		return err
	}
	target := mutation{Kind: "PUT", Key: "target", Value: gen.Value(32)}
	if env.Params.String("target-op") == "DELETE" {
		target = mutation{Kind: "DELETE", Key: "target"}
	}
	plan := []mutation{{Kind: "PUT", Key: "first", Value: gen.Value(32)}, target, {Kind: "PUT", Key: "after", Value: gen.Value(32)}}
	if env.Params.String("target") == "last" {
		plan[1], plan[2] = plan[2], plan[1]
	}
	model := kvState{}
	offset := int64(walSegmentHeaderBytes)
	var frameStart, frameLen int64
	for _, m := range plan {
		if err := base.mutate(model, m); err != nil {
			return err
		}
		if m.Key == "target" {
			frameStart, frameLen = offset, walFrameLength(m)
		}
		offset += walFrameLength(m)
	}
	st, err := base.status()
	if err != nil {
		return err
	}
	active, _ := activeSegment(st)
	rel := walRel(active)
	if err := base.kill(); err != nil {
		return err
	}
	size, _, err := base.fileSize(rel)
	if err != nil {
		return err
	}
	if size != offset {
		return Fail("prepare", "%s ima %d B, a nezavisno izračunato %d (zaglavlje + tri okvira)", rel, size, offset)
	}
	env.RecordID("segment", rel)
	env.RecordID("targetFrame", fmt.Sprintf("%d..%d", frameStart, frameStart+frameLen))

	mask := byte(env.Params.Int("mask"))
	orig, err := readFileBytes(base.sub.DataDir, rel)
	if err != nil {
		return err
	}
	plan2 := func(sc string) (wal003Edit, error) {
		switch sc {
		case "a":
			switch f := env.Params.String("a-field"); f {
			case "value":
				if target.Kind == "DELETE" {
					return wal003Edit{}, errors.New("a-field=value traži target-op=PUT")
				}
				return wal003Edit{frameStart + wal003OffKey + int64(len(target.Key)), frameStart, "CHECKSUM", "prvi bajt vrednosti"}, nil
			case "key":
				off := frameStart + wal003OffKey
				cat := "CHECKSUM"
				if !wal003KeyByte(orig[off] ^ mask) {
					cat = "WAL_FRAME"
				}
				return wal003Edit{off, frameStart, cat, "prvi bajt ključa"}, nil
			case "kind":
				cat := "CHECKSUM"
				if k := orig[frameStart+wal003OffKind] ^ mask; k != 1 && k != 2 || k == 2 && target.Kind == "PUT" && len(target.Value) > 0 {
					cat = "WAL_FRAME" // unknown kind, or DELETE with a value
				}
				return wal003Edit{frameStart + wal003OffKind, frameStart, cat, "vrsta"}, nil
			default: // sequence: the lowest byte keeps the value in range unless it becomes 0
				off := frameStart + wal003OffSequence + 7
				cat := "CHECKSUM"
				allZero := orig[off]^mask == 0
				for i := int64(0); i < 7; i++ {
					allZero = allZero && orig[frameStart+wal003OffSequence+i] == 0
				}
				if allZero {
					cat = "WAL_FRAME"
				}
				return wal003Edit{off, frameStart, cat, "najniži bajt sequence"}, nil
			}
		case "b":
			return wal003Edit{frameStart + frameLen - 1, frameStart, "CHECKSUM", "CRC okvira"}, nil
		case "c":
			if env.Params.String("c-field") == "length" {
				return wal003Edit{frameStart + 3, frameStart, "WAL_LENGTH_GUARD", "najniži bajt dužine"}, nil
			}
			return wal003Edit{frameStart + 7, frameStart, "WAL_LENGTH_GUARD", "najniži bajt komplementa"}, nil
		case "d":
			off := map[string]int64{"magic": 0, "version": 9, "segment-id": 19, "checksum": 23}[env.Params.String("d-field")]
			return wal003Edit{off, 0, "CHECKSUM", "zaglavlje segmenta (" + env.Params.String("d-field") + ")"}, nil
		}
		return wal003Edit{}, fmt.Errorf("nepoznat podslučaj %q (a, b, c, d)", sc)
	}

	for _, sc := range strings.Split(env.Params.String("subcases"), ",") {
		sc = strings.TrimSpace(sc)
		e, err := plan2(sc)
		if err != nil {
			return Fail("setup", "%v", err)
		}
		if err := runWAL003Subcase(ctx, env, base, sc, rel, mask, e); err != nil {
			return fmt.Errorf("podslučaj %s: %w", sc, err)
		}
	}
	return nil
}

func runWAL003Subcase(ctx context.Context, env *Env, base *walRun, sc, rel string, mask byte, e wal003Edit) error {
	p := sc + "/edit"
	env.Phase(p)
	w, err := newWALRun(ctx, env, "wal003-"+sc)
	if err != nil {
		return err
	}
	if err := w.sub.CloneDataFrom(base.sub); err != nil {
		return err
	}
	edit, err := w.sub.FlipByte(rel, e.offset, mask)
	if err != nil {
		return err
	}
	if edit.LengthAfter != edit.LengthBefore {
		return Fail(p, "izmena je promenila dužinu fajla")
	}
	env.RecordID(sc+".edit", fmt.Sprintf("%s offset %d (%s) %#02x->%#02x, očekivano %s na %d",
		rel, e.offset, e.what, *edit.OldByte, *edit.NewByte, e.category, e.reported))
	before, err := readFileBytes(w.sub.DataDir, rel)
	if err != nil {
		return err
	}

	p = sc + "/inspect"
	env.Phase(p)
	ins, code, err := w.inspectWAL()
	if err != nil {
		return err
	}
	var found bool
	for _, s := range ins.Segments {
		if s.Status == "CORRUPT" {
			found = s.Corruption != nil && s.Corruption.Offset == e.reported && s.Corruption.Category == e.category
		}
	}
	if code == 0 || !found {
		return Fail(p, "inspect wal izlaz %d, segmenti %+v; očekivano CORRUPT %s na %d i izlaz ≠ 0", code, ins.Segments, e.category, e.reported)
	}

	p = sc + "/start"
	env.Phase(p)
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := harness.Restart(sctx, w.node, w.opts); err != nil {
		return err
	}
	st, err := harness.WaitFailed(sctx, w.client, w.node)
	if err != nil {
		return Fail(p, "čvor nije prešao u FAILED: %v", err)
	}
	if err := w.save("status-failed", st); err != nil {
		return err
	}
	if st.LastFatalError == nil || st.LastFatalError.Code != e.category || strings.Contains(st.LastFatalError.Message, w.sub.DataDir) {
		return Fail(p, "lastFatalError %+v; očekivana kategorija %s bez apsolutne putanje", st.LastFatalError, e.category)
	}
	if !strings.Contains(st.LastFatalError.Message, strconv.FormatInt(e.reported, 10)) {
		return Fail(p, "lastFatalError.message %q ne navodi offset %d", st.LastFatalError.Message, e.reported)
	}
	if st.Stats != nil && (st.Stats.WalRecordsReplayed != 0 || st.Stats.WalTornTailsTruncated != 0) {
		return Fail(p, "walRecordsReplayed %d, walTornTailsTruncated %d; očekivano 0 (ništa primenjeno ni odsečeno)",
			st.Stats.WalRecordsReplayed, st.Stats.WalTornTailsTruncated)
	}
	if err := w.client.Ready(ctx).Expect(http.StatusServiceUnavailable, ""); err != nil {
		return Fail(p, "ready: %v", err)
	}
	if err := w.client.Get(ctx, "first").Expect(http.StatusServiceUnavailable, "NODE_NOT_READY"); err != nil {
		return Fail(p, "GET: %v", err)
	}
	if err := w.client.Scan(ctx, "a", "z", 10).Expect(http.StatusServiceUnavailable, "NODE_NOT_READY"); err != nil {
		return Fail(p, "SCAN: %v", err)
	}
	if err := w.kill(); err != nil {
		return err
	}
	after, err := readFileBytes(w.sub.DataDir, rel)
	if err != nil {
		return err
	}
	if string(after) != string(before) {
		return Fail(p, "%s promenjen tokom neuspelog oporavka (%d → %d B)", rel, len(before), len(after))
	}
	env.OraclePassed("WAL-003 " + sc + " " + e.category + " na " + strconv.FormatInt(e.reported, 10) + ", FAILED, fajl netaknut")
	return nil
}
