package scenarios

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
)

var maintenanceParams = []ParamSpec{
	{Name: "key-prefix", Kind: StringParam, Default: "mita-", Help: "prefiks važećih ključeva (§30)"},
	{Name: "value-bytes", Kind: IntParam, Default: "4097", Min: 8, Max: 262144, Help: "veličina binarnih vrednosti i SST blokova (§30)"},
	{Name: "extra-keys", Kind: IntParam, Default: "0", Min: 0, Max: 64, Help: "dodatni ključevi pripremljene generacije (§30)"},
	{Name: "memtable-max-bytes", Kind: IntParam, Default: "33554432", Min: 1024, Max: 1 << 30, Help: "prag MemTable; mora zadržati jednu pripremljenu generaciju (§30)"},
}

type maintenanceRecord struct {
	Key      string `json:"key"`
	Sequence int64  `json:"sequence"`
	Kind     string `json:"kind"`
	Value    []byte `json:"value"`
}

type maintenanceCase struct {
	ctx         context.Context
	env         *Env
	sub         *harness.Subcase
	node        *harness.ChildProcess
	client      *harness.Client
	opts        harness.StartOptions
	gen         *harness.Gen
	prefix      string
	model       kvState
	records     map[string]maintenanceRecord
	history     []maintenanceRecord
	mutationWAL map[int64]int64
	sequence    int64
	writes      int64
	artifact    int
}

func newMaintenanceCase(ctx context.Context, env *Env, name string) (*maintenanceCase, error) {
	env.Phase(name + "/setup")
	prefix := env.Params.String("key-prefix")
	if len(prefix) == 0 || len(prefix) > 64 || strings.IndexFunc(prefix, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._~-", r))
	}) >= 0 {
		return nil, errors.New("key-prefix mora imati 1..64 važeća ASCII znaka")
	}
	bound := (env.Params.Int("extra-keys") + 12) * (env.Params.Int("value-bytes") + 160)
	if env.Params.Int("memtable-max-bytes") <= bound {
		return nil, fmt.Errorf("memtable-max-bytes mora biti veći od %d za kontrolisanu pripremu", bound)
	}
	s, err := env.Case.Subcase(name)
	if err != nil {
		return nil, err
	}
	node, err := env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return nil, err
	}
	r := &maintenanceCase{ctx: ctx, env: env, sub: s, node: node, client: env.Case.NewClient(s, node),
		opts: harness.StartOptions{TestMode: true, MemtableMaxBytes: env.Params.Int("memtable-max-bytes")},
		gen:  harness.NewGen(env.Seed), prefix: prefix, model: kvState{}, records: map[string]maintenanceRecord{}, mutationWAL: map[int64]int64{}}
	if err := r.start(nil); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *maintenanceCase) phase(name string)      { r.env.Phase(r.sub.Name + "/" + name) }
func (r *maintenanceCase) key(name string) string { return r.prefix + name }
func (r *maintenanceCase) value(label string) []byte {
	v := r.gen.Value(int(r.env.Params.Int("value-bytes")))
	copy(v, label)
	v[len(v)-1] = 0xff
	return v
}
func (r *maintenanceCase) save(name string, v any) error {
	r.artifact++
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = r.env.Case.SaveArtifact(fmt.Sprintf("%s/%03d-%s.json", r.sub.Name, r.artifact, name), b)
	return err
}
func (r *maintenanceCase) start(rules []harness.FailpointRule) error {
	opts := r.opts
	opts.BootstrapRules = rules
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	if err := harness.Restart(ctx, r.node, opts); err != nil {
		return err
	}
	return harness.WaitReady(ctx, r.client, r.node)
}
func (r *maintenanceCase) stop() error {
	if !r.node.Running() {
		return nil
	}
	if err := r.node.Kill(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	defer cancel()
	_, err := harness.WaitExit(ctx, r.node)
	return err
}
func (r *maintenanceCase) status() (*harness.StorageStatus, error) {
	st, _, err := r.client.StorageStatus(r.ctx)
	if err != nil {
		return nil, err
	}
	if st.ProtocolVersion != 1 || st.Manifest == nil || st.Stats == nil || st.Maintenance == nil || st.Manifest.SSTableCount != int64(len(st.SSTables)) {
		return nil, errors.New("nepotpun ili nekonzistentan storage status")
	}
	if st.Lifecycle == "READY" && st.ActiveMemtable == nil {
		return nil, errors.New("READY nema aktivnu MemTable")
	}
	var previous int64
	for _, table := range st.SSTables {
		if table.TableID <= previous {
			return nil, errors.New("SST status nije strogo uređen po ID-ju")
		}
		previous = table.TableID
	}
	r.env.RecordID("manifestGeneration", strconv.FormatInt(st.Manifest.ManifestGeneration, 10))
	r.env.RecordID("flushedThroughSequence", strconv.FormatInt(st.Manifest.FlushedThroughSequence, 10))
	return st, r.save("status", st)
}
func (r *maintenanceCase) idle() (*harness.StorageStatus, error) {
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	_, err := harness.WaitStatus(ctx, r.client, r.node, "maintenance-idle", func(st *harness.StorageStatus) (bool, string) {
		return st.Lifecycle == "READY" && st.Maintenance != nil && st.Maintenance.Operation == "NONE" && !st.Maintenance.AutoCompactionQueued && st.ImmutableMemtable == nil, "čeka se READY i mirovanje"
	})
	if err != nil {
		return nil, err
	}
	return r.status()
}
func (r *maintenanceCase) apply(kind, name string, value []byte) error {
	key := r.key(name)
	var res *harness.Result
	if kind == "PUT" {
		res = r.client.Put(r.ctx, key, value)
	} else {
		res = r.client.Delete(r.ctx, key)
	}
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	r.env.RecordOperation(int64(res.Index))
	r.model.apply(mutation{Kind: kind, Key: key, Value: value})
	st, err := r.status()
	if err != nil {
		return err
	}
	seq := st.Manifest.FlushedThroughSequence
	if st.ActiveMemtable != nil && st.ActiveMemtable.MaxSequence != nil {
		seq = max(seq, *st.ActiveMemtable.MaxSequence)
	}
	if st.ImmutableMemtable != nil && st.ImmutableMemtable.MaxSequence != nil {
		seq = max(seq, *st.ImmutableMemtable.MaxSequence)
	}
	if seq <= r.sequence {
		return fmt.Errorf("redni broj nije porastao: %d <= %d", seq, r.sequence)
	}
	r.sequence = seq
	r.writes++
	r.records[key] = maintenanceRecord{Key: key, Sequence: seq, Kind: kind, Value: bytes.Clone(value)}
	r.history = append(r.history, r.records[key])
	r.mutationWAL[seq] = st.ActiveMemtable.WalSegmentID
	return r.env.RecordModel(map[string]any{"digest": r.model.digest(), "keys": len(r.model)})
}
func (r *maintenanceCase) fixture() error {
	for _, m := range []mutation{
		{Kind: "PUT", Key: "alpha", Value: r.value("A1")}, {Kind: "PUT", Key: "beta", Value: r.value("B1")},
		{Kind: "PUT", Key: "alpha", Value: r.value("A2")}, {Kind: "PUT", Key: "empty", Value: []byte{}},
		{Kind: "PUT", Key: "binary", Value: r.value("binary")}, {Kind: "DELETE", Key: "beta"}, {Kind: "DELETE", Key: "ghost"},
	} {
		if err := r.apply(m.Kind, m.Key, m.Value); err != nil {
			return err
		}
	}
	for i := int64(0); i < r.env.Params.Int("extra-keys"); i++ {
		if err := r.apply("PUT", fmt.Sprintf("extra-%03d", i), r.value("extra")); err != nil {
			return err
		}
	}
	st, err := r.status()
	if err == nil && (len(st.SSTables) != 0 || st.ImmutableMemtable != nil) {
		err = errors.New("priprema je neočekivano objavila SSTable ili rotirala MemTable")
	}
	return err
}
func (r *maintenanceCase) verify() error {
	r.phase("logical-oracle")
	for _, key := range slices.Sorted(maps.Keys(r.records)) {
		got := r.client.Get(r.ctx, key)
		value, present := r.model[key]
		if !present {
			if err := got.Expect(404, "NOT_FOUND"); err != nil {
				return err
			}
			continue
		}
		if err := got.Expect(200, ""); err != nil {
			return err
		}
		if !bytes.Equal(got.Value, value) {
			return fmt.Errorf("GET %s se razlikuje od nezavisnog modela", key)
		}
	}
	got := r.client.Scan(r.ctx, r.prefix+"-", r.prefix+"~", 1000)
	if err := got.Expect(200, ""); err != nil {
		return err
	}
	keys := slices.Sorted(maps.Keys(r.model))
	if len(got.Items) != len(keys) {
		return fmt.Errorf("SCAN ima %d stavki, model %d", len(got.Items), len(keys))
	}
	for i, key := range keys {
		if got.Items[i].Key != key || !bytes.Equal(got.Items[i].Value, r.model[key]) {
			return fmt.Errorf("SCAN razlika na indeksu %d", i)
		}
	}
	r.env.OraclePassed(r.sub.Name + ": tačan GET/SCAN model")
	return nil
}
func maintenanceBody(res *harness.Result, op string, fields ...string) (map[string]json.RawMessage, error) {
	if err := res.Expect(200, ""); err != nil {
		return nil, err
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(res.Body, &body); err != nil {
		return nil, err
	}
	for _, key := range append([]string{"protocolVersion", "status", "operation", "result", "manifestGeneration"}, fields...) {
		if _, ok := body[key]; !ok {
			return nil, fmt.Errorf("odgovor %s nema %s", op, key)
		}
	}
	if string(body["protocolVersion"]) != "1" || string(body["status"]) != `"OK"` || string(body["operation"]) != strconv.Quote(op) {
		return nil, fmt.Errorf("neispravan %s omotač", op)
	}
	var generation *int64
	if err := json.Unmarshal(body["manifestGeneration"], &generation); err != nil || generation == nil || *generation < 0 {
		return nil, errors.New("manifestGeneration nije nenegativan ceo broj")
	}
	return body, nil
}
func decodeFlush(res *harness.Result) (*harness.FlushResult, error) {
	body, err := maintenanceBody(res, "FLUSH", "targetSequence", "publishedTableIds", "flushedThroughSequence")
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(body["publishedTableIds"])) == 0 || bytes.TrimSpace(body["publishedTableIds"])[0] != '[' {
		return nil, errors.New("publishedTableIds nije niz")
	}
	var out harness.FlushResult
	if err = json.Unmarshal(res.Body, &out); err != nil {
		return nil, err
	}
	var highWater *int64
	if err = json.Unmarshal(body["flushedThroughSequence"], &highWater); err != nil || highWater == nil {
		return nil, errors.New("flushedThroughSequence nije ceo broj")
	}
	if out.TargetSequence == nil || *out.TargetSequence < 0 || out.FlushedThroughSequence < *out.TargetSequence || (out.Result != "PUBLISHED" && out.Result != "NO_OP") || (out.Result == "PUBLISHED") != (len(out.PublishedTableIDs) > 0) {
		return nil, errors.New("neispravan flush rezultat/cilj")
	}
	seen := map[int64]bool{}
	for _, id := range out.PublishedTableIDs {
		if id < 1 || seen[id] {
			return nil, errors.New("neispravni/dupli flush table IDs")
		}
		seen[id] = true
	}
	return &out, nil
}
func decodeCompact(res *harness.Result) (*harness.CompactResult, error) {
	body, err := maintenanceBody(res, "COMPACTION", "inputTableIds", "outputTableId")
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(body["inputTableIds"])) == 0 || bytes.TrimSpace(body["inputTableIds"])[0] != '[' {
		return nil, errors.New("inputTableIds nije niz")
	}
	var out harness.CompactResult
	if err = json.Unmarshal(res.Body, &out); err != nil {
		return nil, err
	}
	if (out.Result != "PUBLISHED" && out.Result != "NO_OP") || (out.Result == "PUBLISHED") != (out.OutputTableID != nil) || out.Result == "NO_OP" && len(out.InputTableIDs) > 1 || out.Result == "PUBLISHED" && len(out.InputTableIDs) < 2 {
		return nil, errors.New("neispravan compaction rezultat")
	}
	seen := map[int64]bool{}
	for _, id := range out.InputTableIDs {
		if id < 1 || seen[id] {
			return nil, errors.New("neispravni/dupli compaction input IDs")
		}
		seen[id] = true
	}
	if out.OutputTableID != nil && (*out.OutputTableID < 1 || seen[*out.OutputTableID]) {
		return nil, errors.New("compaction izlaz nije nov pozitivan ID")
	}
	return &out, nil
}
func (r *maintenanceCase) flush() (*harness.FlushResult, error) {
	_, raw, _ := r.client.Flush(r.ctx, 10000)
	out, err := decodeFlush(raw)
	if err != nil {
		return nil, err
	}
	if *out.TargetSequence != r.sequence {
		return nil, fmt.Errorf("targetSequence=%d, očekivano %d", *out.TargetSequence, r.sequence)
	}
	return out, r.save("flush", out)
}
func (r *maintenanceCase) compact() (*harness.CompactResult, error) {
	_, raw, _ := r.client.Compact(r.ctx, 10000)
	out, err := decodeCompact(raw)
	if err != nil {
		return nil, err
	}
	return out, r.save("compact", out)
}
func (r *maintenanceCase) reset() (int64, error) {
	out, _, err := r.client.ResetStats(r.ctx)
	if err != nil {
		return 0, err
	}
	return out.ResetEpoch, r.save("reset", out)
}
func (r *maintenanceCase) arm(token, hook, action string) error {
	_, err := r.client.ArmFailpoint(r.ctx, token, harness.FailpointRule{Name: hook, Action: action, AfterHits: harness.Int64(0), MaxTriggers: harness.Int64(1), PauseTimeoutMs: harness.Int64(60000)})
	return err
}
func (r *maintenanceCase) paused(token string) error {
	ctx, cancel := context.WithTimeout(r.ctx, 15*time.Second)
	defer cancel()
	st, err := harness.WaitToken(ctx, r.client, r.node, token)
	if err != nil {
		return err
	}
	if st.State != harness.TokenTriggered {
		return fmt.Errorf("pauza %s više nije TRIGGERED: %s", token, st.State)
	}
	return nil
}
func (r *maintenanceCase) release(token string) error {
	_, err := r.client.ReleaseFailpoint(r.ctx, token)
	return err
}
func (r *maintenanceCase) send(op string) *harness.Pending {
	path := "/admin/v1/storage/flush"
	if op == "COMPACTION" {
		path = "/admin/v1/storage/compact"
	}
	return r.client.Send(r.ctx, harness.Request{Port: harness.AdminPort, Method: http.MethodPost, Path: path, Op: op, TimeoutMs: 10000})
}
func (r *maintenanceCase) crash(op, token string) error {
	p := r.send(op)
	ctx, cancel := context.WithTimeout(r.ctx, 15*time.Second)
	defer cancel()
	_, _, err := harness.WaitCrash(ctx, r.client, r.node, token)
	if err != nil {
		return err
	}
	res := p.Wait()
	if res.Outcome == harness.OutcomeResponse {
		return fmt.Errorf("CRASH %s dao HTTP %d", token, res.HTTPStatus)
	}
	return nil
}
func (r *maintenanceCase) disk() (*dirState, error) {
	d, err := readDirState(r.sub.DataDir, r.node.Running())
	if err != nil {
		return nil, err
	}
	if d.ManifestErr != nil || d.Manifest == nil {
		return nil, fmt.Errorf("manifest: %v", d.ManifestErr)
	}
	return d, r.save("files", d)
}
func maintenanceIDs(st *harness.StorageStatus) []int64 {
	ids := make([]int64, 0, len(st.SSTables))
	for _, t := range st.SSTables {
		ids = append(ids, t.TableID)
	}
	slices.Sort(ids)
	return ids
}
func manifestIDs(m *manifestFile) []int64 {
	ids := make([]int64, 0, len(m.Tables))
	for _, t := range m.Tables {
		ids = append(ids, t.TableID)
	}
	slices.Sort(ids)
	return ids
}
func sameManifest(old, cur *dirState) error {
	a, b := old.Files[pathManifest], cur.Files[pathManifest]
	if a.Size != b.Size || a.SHA != b.SHA {
		return errors.New("stari manifest se promenio pre objave")
	}
	return nil
}
func retainedInputs(old, cur *dirState) error {
	for rel, f := range old.Files {
		_, wal := walSegmentID(rel)
		_, sst := sstTableID(rel)
		got, ok := cur.Files[rel]
		if (wal || sst) && (!ok || got.Size != f.Size || got.SHA != f.SHA) {
			return fmt.Errorf("zaštitni ulaz %s promenjen ili obrisan", rel)
		}
	}
	return nil
}
func (r *maintenanceCase) inspect(kind, target string) (harness.InspectResult, error) {
	res, err := r.env.Case.Inspect(r.ctx, r.sub, kind, target)
	if err == nil && res.ExitCode != 0 {
		err = fmt.Errorf("inspect %s %s: exit %d: %s", kind, target, res.ExitCode, res.Stderr)
	}
	return res, err
}
func (r *maintenanceCase) inspectBase() error {
	res, err := r.inspect("manifest", "")
	if err != nil {
		return err
	}
	inspected, err := parseManifest([]byte(res.Stdout))
	if err != nil {
		return fmt.Errorf("inspect manifest JSON: %w", err)
	}
	disk, err := r.disk()
	if err != nil {
		return err
	}
	wantTables := slices.Clone(disk.Manifest.Tables)
	slices.SortFunc(wantTables, func(a, b manifestTable) int { return strings.Compare(a.File, b.File) })
	if inspected.FormatVersion != disk.Manifest.FormatVersion || inspected.Generation != disk.Manifest.Generation || inspected.FlushedThrough != disk.Manifest.FlushedThrough || inspected.NextTableID != disk.Manifest.NextTableID || !slices.Equal(inspected.Tables, wantTables) {
		return errors.New("inspect manifest ne prikazuje stvarni manifest")
	}
	_, err = r.inspect("wal", "")
	return err
}
func (r *maintenanceCase) restartVerify() error {
	if err := r.stop(); err != nil {
		return err
	}
	if err := r.inspectBase(); err != nil {
		return err
	}
	if err := r.start(nil); err != nil {
		return err
	}
	return r.verify()
}

func (r *maintenanceCase) recoverStopped(stopped *dirState) error {
	r.phase("recovery")
	var replay int64
	expectedWALs := map[int64]bool{}
	for _, m := range r.history {
		if m.Sequence > stopped.Manifest.FlushedThrough {
			replay++
			expectedWALs[r.mutationWAL[m.Sequence]] = true
		}
	}
	var rules []harness.FailpointRule
	if replay > 0 {
		rules = []harness.FailpointRule{{Token: "recovery-flush", Name: "sstable.after-write.before-sync", Action: harness.ActionPause, MaxTriggers: harness.Int64(1), PauseTimeoutMs: harness.Int64(60000)}}
	}
	if err := r.start(rules); err != nil {
		return err
	}
	if replay > 0 {
		if err := r.paused("recovery-flush"); err != nil {
			return err
		}
	}
	st, err := r.status()
	if err != nil {
		return err
	}
	if st.Manifest.ManifestGeneration != stopped.Manifest.Generation || st.Manifest.FlushedThroughSequence != stopped.Manifest.FlushedThrough || !slices.Equal(maintenanceIDs(st), manifestIDs(stopped.Manifest)) {
		return errors.New("oporavak je izmenio merodavan manifest pre novog flush-a")
	}
	if st.Stats.WalRecordsReplayed != replay {
		return fmt.Errorf("replay=%d, očekivano %d nepokrivenih WAL zapisa", st.Stats.WalRecordsReplayed, replay)
	}
	after, err := r.disk()
	if err != nil {
		return err
	}
	orphans, temps := stopped.unreferencedTables(), stopped.tmpFiles()
	for _, id := range orphans {
		if _, ok := after.Files[sstRel(id)]; ok {
			return fmt.Errorf("orphan %d nije uklonjen", id)
		}
	}
	for _, name := range temps {
		if _, ok := after.Files[dirTmp+"/"+name]; ok {
			return fmt.Errorf("napušten tmp %s nije uklonjen", name)
		}
	}
	if st.Stats.OrphanFilesRemoved < int64(len(orphans)) || st.Stats.TemporaryFilesRemoved < int64(len(temps)) {
		return errors.New("cleanup brojači ne opisuju uklonjene fajlove")
	}
	if err := r.verify(); err != nil {
		return err
	}
	if replay > 0 {
		if st.ImmutableMemtable == nil {
			return errors.New("nepokriveni WAL nema recovery immutable")
		}
		if !slices.Equal(st.ImmutableMemtable.WalSegmentIDs, slices.Sorted(maps.Keys(expectedWALs))) {
			return errors.New("recovery immutable ne čuva tačan skup nepokrivenih WAL segmenata")
		}
		for _, id := range st.ImmutableMemtable.WalSegmentIDs {
			if _, ok := after.Files[walRel(id)]; !ok {
				return fmt.Errorf("nepokriveni WAL %d nedostaje", id)
			}
		}
		if err := r.release("recovery-flush"); err != nil {
			return err
		}
		st, err = r.idle()
		if err != nil {
			return err
		}
		for _, t := range st.SSTables {
			if slices.Contains(orphans, t.TableID) || slices.Contains(stopped.tmpTableIDs(), t.TableID) {
				return errors.New("napušten SST ID ponovo objavljen")
			}
			if !slices.Contains(manifestIDs(stopped.Manifest), t.TableID) && t.TableID <= stopped.maxTableID() {
				return errors.New("nov recovery flush nije preskočio najveći napušteni ID")
			}
		}
	}
	r.env.OraclePassed(r.sub.Name + ": recovery merodavnost/replay/cleanup")
	return nil
}

func storageIO(res *harness.Result) error {
	if err := res.Expect(500, "STORAGE_IO"); err != nil {
		return err
	}
	e := res.Envelope
	if e.Status != "ERROR" || e.Message == nil || *e.Message == "" || e.RequestID == nil || *e.RequestID == "" || e.Retryable == nil || *e.Retryable || e.PartitionID == nil || *e.PartitionID != 0 || e.Epoch == nil || *e.Epoch != 0 {
		return errors.New("STORAGE_IO omotač nije potpun")
	}
	return nil
}

func (r *maintenanceCase) filesGone(paths ...string) error {
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	_, err := harness.WaitStatus(ctx, r.client, r.node, "retired-files-removed", func(*harness.StorageStatus) (bool, string) {
		for _, rel := range paths {
			if _, err := os.Stat(filepath.Join(r.sub.DataDir, filepath.FromSlash(rel))); !errors.Is(err, os.ErrNotExist) {
				return false, rel + " još postoji ili se ne može proveriti"
			}
		}
		return true, "fajlovi uklonjeni"
	})
	return err
}

// Proposed SST inspector JSON contract; a missing inspector is a real failure.
type maintenanceSST struct {
	FormatVersion int64               `json:"formatVersion"`
	TableID       int64               `json:"tableId"`
	Records       []maintenanceRecord `json:"records"`
	Bloom         struct {
		M        uint64 `json:"m"`
		K        uint64 `json:"k"`
		Bits     string `json:"bits"`
		BitOrder string `json:"bitOrder"`
		Hash     string `json:"hash"`
	} `json:"bloom"`
}

func checkMaintenanceSST(data []byte, tableID int64, want map[string]maintenanceRecord) error {
	var out maintenanceSST
	if err := json.Unmarshal(data, &out); err != nil {
		return err
	}
	if out.FormatVersion != 1 || out.TableID != tableID || len(out.Records) != len(want) {
		return errors.New("inspect SST identitet/broj zapisa nije očekivan")
	}
	bits, err := base64.StdEncoding.Strict().DecodeString(out.Bloom.Bits)
	if err != nil || out.Bloom.M < 64 || out.Bloom.M%8 != 0 || out.Bloom.M/8 != uint64(len(bits)) || out.Bloom.K != 7 || out.Bloom.BitOrder != "LSB0" || out.Bloom.Hash != "SHA256-BE64-ODD" {
		return errors.New("inspect Bloom metapodaci nisu potpuni/važeći")
	}
	last := ""
	for _, got := range out.Records {
		w, ok := want[got.Key]
		if !ok || got.Key <= last || got.Sequence != w.Sequence || got.Kind != w.Kind || got.Kind == "PUT" && got.Value == nil || !bytes.Equal(got.Value, w.Value) {
			return fmt.Errorf("neispravan izlazni zapis %q", got.Key)
		}
		last = got.Key
		digest := sha256.Sum256([]byte(got.Key))
		h1 := binary.BigEndian.Uint64(digest[:8])
		h2 := binary.BigEndian.Uint64(digest[8:16]) | 1
		for i := uint64(0); i < 7; i++ {
			p := (h1 + i*h2) % out.Bloom.M
			if bits[p/8]&(1<<(p%8)) == 0 {
				return fmt.Errorf("Bloom izostavlja ključ %q", got.Key)
			}
		}
	}
	return nil
}
