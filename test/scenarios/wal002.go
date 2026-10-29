// Owner: Paja.
//
// wal002.go is CP1-WAL-002 (spec §29.2): a CRASH that leaves only a strict
// prefix of the last frame is a torn tail; recovery cuts exactly to the
// start of that frame, once, and every earlier complete frame stays.

package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
)

var wal002Params = []ParamSpec{
	{Name: "cuts", Kind: StringParam, Default: "header,after-header,last-byte",
		Help: "preseci: header (unutar 8-bajtne zaštićene dužine), after-header (tačno 8), last-byte (frameLength-1) (§29.2)"},
	{Name: "header-prefix", Kind: IntParam, Default: "4", Min: 1, Max: 7, Help: "prefiks za presek header, 1..7 (§29.2 varijacije)"},
	{Name: "torn-op", Kind: StringParam, Default: "PUT", Choices: []string{"PUT", "DELETE"}, Help: "vrsta prekinutog okvira (§29.2 varijacije)"},
	{Name: "key", Kind: StringParam, Default: "torn", Help: "ključ prekinutog okvira (§29.2 varijacije)"},
	{Name: "value-bytes", Kind: IntParam, Default: "32", Min: 0, Max: 262144, Help: "vrednost prekinutog PUT okvira (§29.2 varijacije)"},
	{Name: "restarts", Kind: IntParam, Default: "1", Min: 1, Max: 5, Help: "restarti posle prvog oporavka; nijedan ne sme odseći ništa (§29.2 varijacije)"},
}

// walInspectView is the part of "dlsm inspect wal" the WAL scenarios read.
type walInspectView struct {
	Segments []struct {
		SegmentID int64  `json:"segmentId"`
		Status    string `json:"status"`
		FileSize  int64  `json:"fileSize"`
		ValidEnd  int64  `json:"validEnd"`
		TornTail  *struct {
			FrameOffset int64 `json:"frameOffset"`
			EOF         int64 `json:"eof"`
		} `json:"tornTail"`
		Corruption *struct {
			Offset   int64  `json:"offset"`
			Category string `json:"category"`
		} `json:"corruption"`
	} `json:"segments"`
}

// inspectWAL runs "dlsm inspect wal" over the stopped subcase.
func (w *walRun) inspectWAL() (walInspectView, int, error) {
	var out walInspectView
	res, err := w.env.Case.Inspect(w.ctx, w.sub, "wal", "")
	if err != nil {
		return out, res.ExitCode, err
	}
	if err := json.Unmarshal([]byte(res.Stdout), &out); err != nil {
		return out, res.ExitCode, fmt.Errorf("inspect wal: %w", err)
	}
	return out, res.ExitCode, nil
}

// fileSize is the length of a file of the subcase's data directory.
func (w *walRun) fileSize(rel string) (int64, bool, error) {
	fi, err := os.Stat(filepath.Join(w.sub.DataDir, rel))
	if os.IsNotExist(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return fi.Size(), true, nil
}

// Per cut: 1 clean volume; PUT base1=V1, PUT base2=V2 acknowledged; L =
// length of the active segment; the torn frame's length computed
// independently (30 + k + v); CRASH armed on wal.after-record-prefix with
// prefixBytes for that cut, filtered on the torn request; 2 torn-op on key,
// CRASH exit, inspect wal, start with a bootstrap PAUSE on
// recovery.after-wal-tail-truncate, file length checked there, release,
// READY, reads, `restarts` × (SIGKILL, restart, reads); 3 cuts at
// header-prefix (1..7), 8 and frameLength-1; 4 no response for torn;
// 5 base1=V1, base2=V2, key NOT_FOUND after every restart (absent before
// for DELETE as well, the key was never written); 6 the crash left L +
// prefix bytes and the activation shows prefixBytes and frameLength;
// inspect wal: exit 0, TORN_TAIL at frameOffset L, eof L + prefix; at the
// paused hook the segment is exactly L; first recovery READY without
// lastFatalError, walTornTailsTruncated 1, walRecordsReplayed 2; every
// later recovery walTornTailsTruncated 0 and, while the segment exists, its
// length stays L; 7 I6 and the narrow torn-tail rule (CLAUDE.md §10-B11).
// Not proven: a complete frame with a bad checksum (WAL-003).
func runWAL002(ctx context.Context, env *Env) error {
	env.Phase("setup")
	key := env.Params.String("key")
	if !api001ValidKey(key) || key == "base1" || key == "base2" {
		return Fail("setup", "key %q nije važeći ključ različit od base1 i base2", key)
	}
	for _, cut := range strings.Split(env.Params.String("cuts"), ",") {
		cut = strings.TrimSpace(cut)
		if err := runWAL002Cut(ctx, env, cut, key); err != nil {
			return fmt.Errorf("presek %s: %w", cut, err)
		}
	}
	return nil
}

func runWAL002Cut(ctx context.Context, env *Env, cut, key string) error {
	phase := func(p string) string { env.Phase(cut + "/" + p); return cut + "/" + p }
	gen := harness.NewGen(env.Seed + uint64(len(cut)))
	torn := mutation{Kind: "PUT", Key: key, Value: gen.Value(int(env.Params.Int("value-bytes")))}
	if env.Params.String("torn-op") == "DELETE" {
		torn = mutation{Kind: "DELETE", Key: key}
	}
	frame := walFrameLength(torn)
	var prefix int64
	switch cut {
	case "header":
		prefix = env.Params.Int("header-prefix")
	case "after-header":
		prefix = 8
	case "last-byte":
		prefix = frame - 1
	default:
		return Fail("setup", "nepoznat presek %q (header, after-header, last-byte)", cut)
	}

	p := phase("setup")
	w, err := newWALRun(ctx, env, "wal002-"+cut)
	if err != nil {
		return err
	}
	if err := w.start(); err != nil {
		return err
	}
	model := kvState{}
	keys := []string{"base1", "base2", key}
	for _, k := range []string{"base1", "base2"} {
		if err := w.mutate(model, mutation{Kind: "PUT", Key: k, Value: gen.Value(16)}); err != nil {
			return err
		}
	}
	st, err := w.status()
	if err != nil {
		return err
	}
	active, _ := activeSegment(st)
	rel := walRel(active)
	var length int64
	for _, s := range st.WALSegments {
		if s.SegmentID == active {
			length = s.SizeBytes
		}
	}
	env.RecordID(cut+".L", strconv.FormatInt(length, 10))
	env.RecordID(cut+".prefixBytes", strconv.FormatInt(prefix, 10))

	p = phase("crash")
	requestID := "CP1-WAL-002-" + cut
	token := "wal002-" + cut
	if _, err := w.client.ArmFailpoint(ctx, token, harness.FailpointRule{Name: "wal.after-record-prefix", Action: harness.ActionCrash,
		Filters:    &harness.FailpointFilters{RequestID: harness.String(requestID)},
		Parameters: &harness.FailpointParameters{PrefixBytes: harness.Int64(prefix)}}); err != nil {
		return err
	}
	req := harness.PutRequest(key, torn.Value).WithRequestID(requestID)
	if torn.Kind == "DELETE" {
		req = harness.DeleteRequest(key).WithRequestID(requestID)
	}
	resp := w.client.Send(ctx, req)
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	_, trig, err := harness.WaitCrash(waitCtx, w.client, w.node, token)
	if err != nil {
		return Fail(p, "%v", err)
	}
	if res := resp.Wait(); res.Outcome == harness.OutcomeResponse {
		return Fail(p, "prekinut zahtev dobio HTTP %d", res.HTTPStatus)
	}
	if trig.PrefixBytes == nil || *trig.PrefixBytes != prefix || trig.FrameLength == nil || *trig.FrameLength != frame {
		return Fail(p, "aktiviranje ne pokazuje prefixBytes %d i frameLength %d: %+v", prefix, frame, trig)
	}
	if size, _, err := w.fileSize(rel); err != nil || size != length+prefix {
		return Fail(p, "%s ima %d B posle pada, očekivano %d (L + prefiks): %v", rel, size, length+prefix, err)
	}
	ins, code, err := w.inspectWAL()
	if err != nil {
		return err
	}
	var seen bool
	for _, s := range ins.Segments {
		if s.SegmentID != active {
			continue
		}
		seen = true
		if s.Status != "TORN_TAIL" || s.TornTail == nil || s.TornTail.FrameOffset != length || s.TornTail.EOF != length+prefix || code != 0 {
			return Fail(p, "inspect wal (izlaz %d): segment %d %s, tornTail %+v; očekivano TORN_TAIL na %d, eof %d, izlaz 0",
				code, active, s.Status, s.TornTail, length, length+prefix)
		}
	}
	if !seen {
		return Fail(p, "inspect wal ne prikazuje segment %d", active)
	}
	env.OraclePassed("WAL-002 " + cut + " strogi prefiks, inspect TORN_TAIL na L")

	p = phase("recovery")
	pause := "wal002-" + cut + "-truncated"
	opts := w.opts
	opts.BootstrapRules = []harness.FailpointRule{{Token: pause, Name: "recovery.after-wal-tail-truncate", Action: "PAUSE",
		MaxTriggers: harness.Int64(1), PauseTimeoutMs: harness.Int64(30000)}}
	if err := w.node.Start(ctx, opts); err != nil {
		return err
	}
	tokCtx, cancelTok := context.WithTimeout(ctx, 20*time.Second)
	defer cancelTok()
	if tok, err := harness.WaitToken(tokCtx, w.client, w.node, pause); err != nil || tok.State != harness.TokenTriggered {
		return Fail(p, "oporavak nije stigao do recovery.after-wal-tail-truncate: %+v %v", tok, err)
	}
	if size, _, err := w.fileSize(rel); err != nil || size != length {
		return Fail(p, "posle odsecanja %s ima %d B, očekivano tačno L = %d: %v", rel, size, length, err)
	}
	if _, err := w.client.ReleaseFailpoint(ctx, pause); err != nil {
		return err
	}
	readyCtx, cancelReady := context.WithTimeout(ctx, 20*time.Second)
	defer cancelReady()
	if err := harness.WaitReady(readyCtx, w.client, w.node); err != nil {
		return err
	}
	st, err = w.status()
	if err != nil {
		return err
	}
	if err := w.save(cut+"-status-after-recovery", st); err != nil {
		return err
	}
	if st.LastFatalError != nil || st.Stats.WalTornTailsTruncated != 1 || st.Stats.WalRecordsReplayed != 2 {
		return Fail(p, "lastFatalError %v, walTornTailsTruncated %d, walRecordsReplayed %d; očekivano null, 1, 2",
			st.LastFatalError, st.Stats.WalTornTailsTruncated, st.Stats.WalRecordsReplayed)
	}
	if err := w.checkModel(model, keys, "posle prvog oporavka"); err != nil {
		return Fail(p, "%v", err)
	}
	env.OraclePassed("WAL-002 " + cut + " odsečeno tačno na L, osnovne vrednosti, torn odsutan")

	for i := range int(env.Params.Int("restarts")) {
		p = phase("restart-" + strconv.Itoa(i+1))
		if err := w.kill(); err != nil {
			return err
		}
		if err := w.start(); err != nil {
			return err
		}
		st, err := w.status()
		if err != nil {
			return err
		}
		if st.Stats.WalTornTailsTruncated != 0 || st.LastFatalError != nil {
			return Fail(p, "ponovljen oporavak: walTornTailsTruncated %d, lastFatalError %v", st.Stats.WalTornTailsTruncated, st.LastFatalError)
		}
		// The repaired segment may be removed once its records are
		// flushed (§29.2 allowed outcomes); while it exists its end is L.
		if size, ok, err := w.fileSize(rel); err != nil || ok && size != length {
			return Fail(p, "%s ima %d B, očekivano L = %d: %v", rel, size, length, err)
		}
		if err := w.checkModel(model, keys, fmt.Sprintf("posle restarta %d", i+1)); err != nil {
			return Fail(p, "%v", err)
		}
	}
	env.OraclePassed("WAL-002 " + cut + " ponovljen oporavak ne odseca ništa")
	return nil
}
