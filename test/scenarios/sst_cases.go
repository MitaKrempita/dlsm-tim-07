// Owner: Dimi.
//
// sst_cases.go holds the bodies of CP1-SST-001 … CP1-SST-006 (spec §29.4)
// and the small helper they share. Every scenario runs the production
// binary as a child process (CLAUDE.md §10-K15), fills one table through
// the public API, publishes it with a manual flush and restarts, so the
// table is served from disk with an empty active MemTable. Oracles use
// only HTTP responses, the §24 counters after a reset, the inspectors and
// the files (spec §29, "Zajednička pravila"); nothing here imports the
// storage packages (CLAUDE.md §0.9). The inspect JSON shapes below mirror
// cmd/dlsm/inspect_sstable.go by name only.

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
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"dlsm/test/harness"
)

// Parameters the staff may vary (spec §30). Each scenario lists the subset
// it reads; defaults are the spec minimums.
var (
	sstParamPrefix    = ParamSpec{Name: "key-prefix", Kind: StringParam, Default: "k", Help: "prefiks ključeva; ključ je prefiks + indeks sa 5 cifara (§30)"}
	sstParamValue     = ParamSpec{Name: "value-bytes", Kind: IntParam, Default: "64", Min: 8, Max: 262144, Help: "veličina binarnih vrednosti; određuje pakovanje blokova (§30)"}
	sstParamMemtable  = ParamSpec{Name: "memtable-max-bytes", Kind: IntParam, Default: "33554432", Min: 1024, Max: 1 << 30, Help: "prag MemTable; mora primiti celu pripremljenu tabelu (§30)"}
	sstParamKeys      = ParamSpec{Name: "table-keys", Kind: IntParam, Default: "300", Min: 3, Max: 100000, Help: "broj ključeva pripremljene tabele (§30)"}
	sstParamTombstone = ParamSpec{Name: "tombstone-keys", Kind: IntParam, Default: "0", Min: 0, Max: 1000, Help: "broj ključeva koji u tabeli ostaju kao tombstone (§30)"}
)

var sst001Params = []ParamSpec{sstParamPrefix, sstParamValue, sstParamMemtable, sstParamKeys, sstParamTombstone,
	{Name: "absent-suffix", Kind: StringParam, Default: "x", Help: "sufiks koji od srednjeg ključa pravi odsutan ključ unutar opsega (§30)"}}

var sst002Params = []ParamSpec{sstParamPrefix, sstParamMemtable,
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 8, Max: 262144, Help: "veličina binarnih vrednosti (§30)"},
	{Name: "stored-keys", Kind: IntParam, Default: "2000", Min: 2000, Max: 100000, Help: "N fizički sačuvanih ključeva (§29.4)"},
	{Name: "absent-keys", Kind: IntParam, Default: "10000", Min: 10000, Max: 200000, Help: "M odsutnih ključeva unutar opsega (§29.4)"},
	{Name: "tombstone-percent", Kind: IntParam, Default: "10", Min: 0, Max: 90, Help: "udeo tombstone zapisa među sačuvanim ključevima (§30)"}}

var sst003Params = []ParamSpec{sstParamPrefix, sstParamValue, sstParamMemtable,
	{Name: "table-keys", Kind: IntParam, Default: "10000", Min: 10000, Max: 100000, Help: "broj ključeva pripremljene tabele (§29.4)"},
	{Name: "probe-indexes", Kind: StringParam, Default: "0,5000,9999", Help: "indeksi prisutnih ključeva za GET, razdvojeni zarezom (§30)"}}

var sst004Params = []ParamSpec{sstParamPrefix, sstParamMemtable, sstParamTombstone,
	{Name: "value-bytes", Kind: IntParam, Default: "32", Min: 8, Max: 262144, Help: "veličina binarnih vrednosti (§30)"},
	{Name: "table-keys", Kind: IntParam, Default: "20000", Min: 20000, Max: 100000, Help: "broj ključeva pripremljene tabele (§29.4)"},
	{Name: "tail-percent", Kind: IntParam, Default: "5", Min: 1, Max: 10, Help: "početak skeniranja toliko procenata pre kraja tabele (§30)"},
	{Name: "scan-limit", Kind: IntParam, Default: "20", Min: 1, Max: 1000, Help: "limit skeniranja (§30)"}}

var sst005Params = []ParamSpec{sstParamMemtable,
	{Name: "value-bytes", Kind: IntParam, Default: "16", Min: 8, Max: 262144, Help: "veličina binarnih vrednosti (§30)"},
	{Name: "scan-limit", Kind: IntParam, Default: "100", Min: 4, Max: 1000, Help: "limit skeniranja [alpha,zzzz) (§30)"}}

var sst006Params = []ParamSpec{sstParamPrefix, sstParamValue, sstParamMemtable,
	{Name: "table-keys", Kind: IntParam, Default: "400", Min: 100, Max: 100000, Help: "broj ključeva tabele sa više blokova (§30)"},
	{Name: "flip-mask", Kind: IntParam, Default: "255", Min: 1, Max: 255, Help: "maska XOR za izmenjeni bajt (§30)"},
	{Name: "truncate-bytes", Kind: IntParam, Default: "100", Min: 1, Max: 1000000, Help: "koliko bajtova se odseca sa kraja SSTable (§30)"},
	{Name: "block-offset", Kind: IntParam, Default: "20", Min: 12, Max: 4000, Help: "offset izmenjenog bajta unutar bloka podataka (§30)"}}

// sstInspection mirrors the JSON of dlsm inspect sstable.
type sstInspection struct {
	Format        string `json:"format"`
	FormatVersion int    `json:"formatVersion"`
	TableID       int64  `json:"tableId"`
	Status        string `json:"status"`
	FileSize      int64  `json:"fileSize"`
	Checksums     struct {
		Header, Footer, Index, Bloom, Blocks string
	} `json:"checksums"`
	Footer *struct {
		DataOffset, DataLength, IndexOffset, IndexLength, BloomOffset, BloomLength int64
		BlockCount, EntryCount, MinSequence, MaxSequence                           int64
		MinKey, MaxKey                                                             string
	} `json:"footer"`
	Index []struct {
		FirstKey string `json:"firstKey"`
		Offset   int64  `json:"offset"`
		Length   int64  `json:"length"`
	} `json:"index"`
	Blocks []struct {
		Block       int    `json:"block"`
		Offset      int64  `json:"offset"`
		Length      int64  `json:"length"`
		RecordCount int    `json:"recordCount"`
		Checksum    string `json:"checksum"`
	} `json:"blocks"`
	Records []struct {
		Block       int     `json:"block"`
		Key         string  `json:"key"`
		Sequence    int64   `json:"sequence"`
		Kind        string  `json:"kind"`
		Tombstone   bool    `json:"tombstone"`
		ValueLength int     `json:"valueLength"`
		Value       *string `json:"value"`
		BloomMaybe  bool    `json:"bloomMaybe"`
	} `json:"records"`
	Bloom *struct {
		Hash     string `json:"hash"`
		K        uint64 `json:"k"`
		M        uint64 `json:"m"`
		N        uint64 `json:"n"`
		BitOrder string `json:"bitOrder"`
		Bits     string `json:"bits"`
	} `json:"bloom"`
	Corruption *struct {
		Category string `json:"category"`
		Region   string `json:"region"`
		Offset   int64  `json:"offset"`
		Reason   string `json:"reason"`
	} `json:"corruption"`
}

// blockOf returns the block the sparse index assigns to key: the last
// entry whose first key is not greater than key (FORMAT.md, "Retki
// indeks"); -1 below the first entry.
func (in *sstInspection) blockOf(key string) int {
	b := -1
	for i, e := range in.Index {
		if e.FirstKey <= key {
			b = i
		}
	}
	return b
}

// sstCase is one running standalone instance with its model.
type sstCase struct {
	ctx      context.Context
	env      *Env
	sub      *harness.Subcase
	node     *harness.ChildProcess
	client   *harness.Client
	opts     harness.StartOptions
	gen      *harness.Gen
	prefix   string
	model    kvState
	artifact int
}

func newSSTCase(ctx context.Context, env *Env, name string) (*sstCase, error) {
	env.Phase(name + "/setup")
	prefix := "k"
	if env.Params.Has("key-prefix") {
		prefix = env.Params.String("key-prefix")
	}
	if len(prefix) == 0 || len(prefix) > 64 || strings.IndexFunc(prefix, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._~-", r))
	}) >= 0 {
		return nil, errors.New("key-prefix mora imati 1..64 važeća ASCII znaka")
	}
	s, err := env.Case.Subcase(name)
	if err != nil {
		return nil, err
	}
	node, err := env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return nil, err
	}
	r := &sstCase{ctx: ctx, env: env, sub: s, node: node, client: env.Case.NewClient(s, node),
		opts: harness.StartOptions{TestMode: true, MemtableMaxBytes: env.Params.Int("memtable-max-bytes")},
		gen:  harness.NewGen(env.Seed), prefix: prefix, model: kvState{}}
	return r, r.start(nil)
}

func (r *sstCase) phase(name string) { r.env.Phase(r.sub.Name + "/" + name) }

// key returns prefix + 5-digit index: the fixed-width keys of §29.4.
func (r *sstCase) key(i int64) string { return fmt.Sprintf("%s%05d", r.prefix, i) }

// value returns value-bytes random non-text bytes stamped with i, so every
// key has a different value (CLAUDE.md §10-K5).
func (r *sstCase) value(i int64) []byte {
	v := r.gen.Value(int(r.env.Params.Int("value-bytes")))
	copy(v, fmt.Sprintf("%08d", i))
	v[len(v)-1] = 0xff
	return v
}

func (r *sstCase) save(name string, v any) error {
	r.artifact++
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = r.env.Case.SaveArtifact(fmt.Sprintf("%s/%03d-%s.json", r.sub.Name, r.artifact, name), b)
	return err
}

func (r *sstCase) start(rules []harness.FailpointRule) error {
	opts := r.opts
	opts.BootstrapRules = rules
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	if err := harness.Restart(ctx, r.node, opts); err != nil {
		return err
	}
	return harness.WaitReady(ctx, r.client, r.node)
}

// stop kills the process (never a graceful shutdown, CLAUDE.md §10-K2).
func (r *sstCase) stop() error {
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

func (r *sstCase) status() (*harness.StorageStatus, error) {
	st, _, err := r.client.StorageStatus(r.ctx)
	if err != nil {
		return nil, err
	}
	if st.Stats == nil || st.Manifest == nil || st.ActiveMemtable == nil {
		return nil, errors.New("nepotpun storage status")
	}
	return st, nil
}

// reset resets the counters and returns the status right after, whose
// stats are the baseline (all zero in the new epoch).
func (r *sstCase) reset() (int64, error) {
	out, _, err := r.client.ResetStats(r.ctx)
	if err != nil {
		return 0, err
	}
	return out.ResetEpoch, nil
}

// statsSince returns the counters of the current epoch and checks that no
// other reset happened since epoch.
func (r *sstCase) statsSince(epoch int64) (*harness.Stats, error) {
	st, err := r.status()
	if err != nil {
		return nil, err
	}
	if st.Stats.ResetEpoch != epoch {
		return nil, fmt.Errorf("resetEpoch %d, očekivano %d", st.Stats.ResetEpoch, epoch)
	}
	return st.Stats, nil
}

func (r *sstCase) put(key string, value []byte) error {
	res := r.client.Put(r.ctx, key, value)
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	r.env.RecordOperation(int64(res.Index))
	r.model.apply(mutation{Kind: "PUT", Key: key, Value: value})
	return nil
}

func (r *sstCase) del(key string) error {
	res := r.client.Delete(r.ctx, key)
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	r.env.RecordOperation(int64(res.Index))
	r.model.apply(mutation{Kind: "DELETE", Key: key})
	return nil
}

// getPresent checks a GET of a key the model holds.
func (r *sstCase) getPresent(key string) error {
	res := r.client.Get(r.ctx, key)
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	want, ok := r.model[key]
	if !ok || !res.Found || !bytes.Equal(res.Value, want) {
		return fmt.Errorf("GET %s: vrednost se razlikuje od modela", key)
	}
	return nil
}

func (r *sstCase) getAbsent(key string) error {
	return r.client.Get(r.ctx, key).Expect(http.StatusNotFound, "NOT_FOUND")
}

// idle waits until no maintenance runs and no immutable MemTable exists.
func (r *sstCase) idle() (*harness.StorageStatus, error) {
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
	defer cancel()
	if _, err := harness.WaitStatus(ctx, r.client, r.node, "maintenance-idle", func(st *harness.StorageStatus) (bool, string) {
		return st.Lifecycle == "READY" && st.Maintenance != nil && st.Maintenance.Operation == "NONE" && !st.Maintenance.AutoCompactionQueued && st.ImmutableMemtable == nil, "čeka se READY i mirovanje"
	}); err != nil {
		return nil, err
	}
	return r.status()
}

// flushOne publishes the active MemTable as exactly one table and waits
// for the retired WAL to be gone, so the table is the only source.
func (r *sstCase) flushOne() (int64, error) {
	r.phase("flush")
	_, raw, _ := r.client.Flush(r.ctx, 10000)
	out, err := decodeFlush(raw)
	if err != nil {
		return 0, err
	}
	if out.Result != "PUBLISHED" || len(out.PublishedTableIDs) != 1 {
		return 0, fmt.Errorf("flush nije objavio tačno jednu tabelu: %+v", out)
	}
	if _, err := r.idle(); err != nil {
		return 0, err
	}
	r.env.RecordID("tableId", strconv.FormatInt(out.PublishedTableIDs[0], 10))
	r.env.RecordID("manifestGeneration", strconv.FormatInt(out.ManifestGeneration, 10))
	return out.PublishedTableIDs[0], nil
}

// restartServedFromDisk kills and restarts the node and checks that
// nothing is left in memory: the published tables are the only source.
func (r *sstCase) restartServedFromDisk() (*harness.StorageStatus, error) {
	r.phase("restart")
	if err := r.stop(); err != nil {
		return nil, err
	}
	if err := r.start(nil); err != nil {
		return nil, err
	}
	st, err := r.idle()
	if err != nil {
		return nil, err
	}
	if st.ActiveMemtable.EntryCount != 0 || st.ImmutableMemtable != nil || st.Stats.WalRecordsReplayed != 0 {
		return nil, errors.New("posle restarta ključevi su ostali u memoriji ili je WAL replay-ovan")
	}
	return st, nil
}

// inspectTable runs inspect sstable over the stopped node and parses it.
func (r *sstCase) inspectTable(tableID int64) (*sstInspection, error) {
	res, err := r.env.Case.Inspect(r.ctx, r.sub, "sstable", strconv.FormatInt(tableID, 10))
	if err != nil {
		return nil, err
	}
	var in sstInspection
	if err := json.Unmarshal([]byte(res.Stdout), &in); err != nil {
		return nil, fmt.Errorf("inspect sstable JSON: %w (stderr %s)", err, res.Stderr)
	}
	if res.ExitCode != 0 {
		return &in, fmt.Errorf("inspect sstable %d: exit %d: %s", tableID, res.ExitCode, res.Stderr)
	}
	if in.Status != "VALID" || in.FormatVersion != 1 || in.TableID != tableID || in.Footer == nil || in.Bloom == nil || len(in.Index) != len(in.Blocks) {
		return &in, fmt.Errorf("inspect sstable %d nije VALID sa potpunim metapodacima", tableID)
	}
	return &in, nil
}

// inspectStopped stops the node, inspects the table and starts it again
// served from disk.
func (r *sstCase) inspectStopped(tableID int64) (*sstInspection, error) {
	if err := r.stop(); err != nil {
		return nil, err
	}
	in, err := r.inspectTable(tableID)
	if err != nil {
		return nil, err
	}
	if _, err := r.restartServedFromDisk(); err != nil {
		return nil, err
	}
	return in, nil
}

// fillTable writes n keys with distinct values, makes the last
// tombstones of them tombstones, flushes, restarts and inspects.
func (r *sstCase) fillTable(n, tombstones int64) (int64, *sstInspection, error) {
	r.phase("fill")
	for i := int64(0); i < n; i++ {
		if err := r.put(r.key(i), r.value(i)); err != nil {
			return 0, nil, err
		}
	}
	for i := n - tombstones; i < n; i++ {
		if err := r.del(r.key(i)); err != nil {
			return 0, nil, err
		}
	}
	if err := r.env.RecordModel(map[string]any{"digest": r.model.digest(), "keys": len(r.model)}); err != nil {
		return 0, nil, err
	}
	st, err := r.status()
	if err != nil {
		return 0, nil, err
	}
	if len(st.SSTables) != 0 || st.ImmutableMemtable != nil {
		return 0, nil, errors.New("priprema je neočekivano objavila SSTable ili rotirala MemTable: smanji table-keys ili povećaj memtable-max-bytes")
	}
	tableID, err := r.flushOne()
	if err != nil {
		return 0, nil, err
	}
	if err := r.stop(); err != nil {
		return 0, nil, err
	}
	in, err := r.inspectTable(tableID)
	if err != nil {
		return 0, nil, err
	}
	if int64(len(in.Records)) != n {
		return 0, nil, fmt.Errorf("tabela ima %d zapisa, očekivano %d", len(in.Records), n)
	}
	if _, err := r.restartServedFromDisk(); err != nil {
		return 0, nil, err
	}
	return tableID, in, r.save("table", in)
}

// probe is the counter outcome of one GET after a reset.
type probe struct {
	Key        string `json:"key"`
	Status     int    `json:"status"`
	Blocks     int64  `json:"sstableDataBlocksRead"`
	Bytes      int64  `json:"sstableDataBytesRead"`
	ScanBlocks int64  `json:"rangeScanBlocksRead"`
	Negative   int64  `json:"bloomNegativeSkips"`
	Positive   int64  `json:"bloomPositiveProbes"`
}

// getProbe resets the counters, runs one GET and returns its counters.
func (r *sstCase) getProbe(key string, present bool) (probe, error) {
	epoch, err := r.reset()
	if err != nil {
		return probe{}, err
	}
	if present {
		err = r.getPresent(key)
	} else {
		err = r.getAbsent(key)
	}
	if err != nil {
		return probe{}, err
	}
	s, err := r.statsSince(epoch)
	if err != nil {
		return probe{}, err
	}
	p := probe{Key: key, Status: 200, Blocks: s.SSTableDataBlocksRead, Bytes: s.SSTableDataBytesRead, ScanBlocks: s.RangeScanBlocksRead, Negative: s.BloomNegativeSkips, Positive: s.BloomPositiveProbes}
	if !present {
		p.Status = 404
	}
	return p, nil
}

// 1 Empty volume, table-keys keys with distinct binary values (the last
// tombstone-keys of them deleted), one manual flush, restart with an empty
// MemTable; 2 GET of the first, middle and last key, of middle+suffix
// (absent inside the range) and of a key above maxKey, each after a
// counter reset; 3 no failpoint; 4 every mutation 200; 5 model = the PUTs
// minus the tombstones; 6 one table with table-keys records, index and
// blocks from inspect; 7 I7 and the lookup chain of §11.2: range, Bloom,
// index, at most two blocks (our baseline: exactly one), exact key
// comparison. Not proven: the false-positive rate (SST-002), positioning
// in a large table (SST-003, SST-004).
func runSST001(ctx context.Context, env *Env) error {
	r, err := newSSTCase(ctx, env, "lookup")
	if err != nil {
		return err
	}
	n, tomb := env.Params.Int("table-keys"), env.Params.Int("tombstone-keys")
	if tomb >= n-1 {
		return errors.New("tombstone-keys mora biti manje od table-keys-1")
	}
	_, in, err := r.fillTable(n, tomb)
	if err != nil {
		return err
	}
	r.phase("probes")
	first, middle, last := r.key(0), r.key((n-tomb)/2), r.key(n-tomb-1)
	absentIn := middle + env.Params.String("absent-suffix")
	if absentIn <= in.Footer.MinKey || absentIn >= in.Footer.MaxKey {
		return errors.New("absent-suffix ne daje ključ strogo unutar opsega tabele")
	}
	above := r.key(n) + "~"
	var maxBlock int64
	for _, b := range in.Blocks {
		maxBlock = max(maxBlock, b.Length)
	}
	var probes []probe
	check := func(key string, present bool, want func(probe) error) error {
		p, err := r.getProbe(key, present)
		if err != nil {
			return err
		}
		probes = append(probes, p)
		if err := want(p); err != nil {
			return fmt.Errorf("%s: %w (%+v)", key, err, p)
		}
		return nil
	}
	presentWant := func(p probe) error {
		switch {
		case p.Positive != 1 || p.Negative != 0:
			return errors.New("prisutan ključ mora jednom konsultovati Bloom sa pozitivnim ishodom")
		case p.Blocks < 1 || p.Blocks > 2:
			return errors.New("prisutan ključ čita jedan blok (najviše dva)")
		case p.ScanBlocks != 0:
			return errors.New("GET se ne broji kao skeniranje")
		case p.Bytes > 2*maxBlock:
			return errors.New("pročitani bajtovi nisu ograničeni blokom")
		}
		return nil
	}
	for _, key := range []string{first, middle, last} {
		if err := check(key, true, presentWant); err != nil {
			return err
		}
	}
	if tomb > 0 {
		// A tombstone is a stored version: Bloom positive, one block, 404.
		if err := check(r.key(n-1), false, func(p probe) error {
			if p.Positive != 1 || p.Blocks < 1 || p.Blocks > 2 {
				return errors.New("tombstone ključ mora proći Bloom i pročitati svoj blok")
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if err := check(absentIn, false, func(p probe) error {
		switch {
		case p.Negative == 1 && p.Positive == 0 && p.Blocks == 0:
			return nil // Bloom negative: no block read
		case p.Positive == 1 && p.Negative == 0 && p.Blocks >= 1 && p.Blocks <= 2:
			return nil // allowed false positive: at most two blocks
		}
		return errors.New("odsutan ključ unutar opsega: ni Bloom negativan bez čitanja, ni lažno pozitivan sa ≤2 bloka")
	}); err != nil {
		return err
	}
	if err := check(above, false, func(p probe) error {
		if p.Blocks != 0 || p.Positive != 0 || p.Negative != 0 {
			return errors.New("ključ van opsega ne sme čitati blok ni konsultovati Bloom (polazna vrednost D5)")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := r.save("probes", probes); err != nil {
		return err
	}
	env.OraclePassed("SST-001: tačni bajtovi i ograničen lanac pretrage")
	return nil
}

// bloomMember recomputes membership from the documented format
// (SHA256-BE64-ODD, LSB0), independently of the production reader.
func bloomMember(bits []byte, m uint64, k uint64, key string) bool {
	d := sha256.Sum256([]byte(key))
	h1, h2 := binary.BigEndian.Uint64(d[:8]), binary.BigEndian.Uint64(d[8:16])|1
	for i := uint64(0); i < k; i++ {
		p := (h1 + i*h2) % m
		if bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
	}
	return true
}

// 1 Empty volume; stored-keys keys (PUT with binary values, every tenth an
// empty value, tombstone-percent of them deleted), one flush, restart;
// 2 component probe of the filter through inspect (bloomMaybe of every
// stored record and an independent recomputation from the bits), then a
// counter reset and absent-keys GETs of deterministic absent keys strictly
// inside [minKey, maxKey]; 3 no failpoint; 4 mutations 200, absent GETs
// 404; 5 model unchanged; 6 one table, filter metadata k=7, m from n;
// 7 I8 (tombstones in the filter) and the 5% bound: no false negative,
// negatives + positives = M, positives/M <= 0.05, blocks <= 2·positives.
// Not proven: that the bound holds for every key distribution.
func runSST002(ctx context.Context, env *Env) error {
	r, err := newSSTCase(ctx, env, "bloom")
	if err != nil {
		return err
	}
	n, m := env.Params.Int("stored-keys"), env.Params.Int("absent-keys")
	tombPercent := env.Params.Int("tombstone-percent")
	r.phase("fill")
	kinds := map[string]string{}
	for i := int64(0); i < n; i++ {
		key := r.key(i)
		switch {
		case i%100 < tombPercent:
			if i%2 == 0 {
				if err := r.put(key, r.value(i)); err != nil {
					return err
				}
			}
			if err := r.del(key); err != nil {
				return err
			}
			kinds[key] = "DELETE"
		case i%10 == 7:
			if err := r.put(key, []byte{}); err != nil {
				return err
			}
			kinds[key] = "PUT"
		default:
			if err := r.put(key, r.value(i)); err != nil {
				return err
			}
			kinds[key] = "PUT"
		}
	}
	tableID, err := r.flushOne()
	if err != nil {
		return err
	}
	if err := r.stop(); err != nil {
		return err
	}
	r.phase("component-probe")
	in, err := r.inspectTable(tableID)
	if err != nil {
		return err
	}
	if int64(len(in.Records)) != n {
		return fmt.Errorf("tabela ima %d zapisa, očekivano %d sačuvanih ključeva", len(in.Records), n)
	}
	bits, err := base64.StdEncoding.Strict().DecodeString(in.Bloom.Bits)
	if err != nil || in.Bloom.K != 7 || in.Bloom.M%8 != 0 || in.Bloom.M/8 != uint64(len(bits)) || in.Bloom.M < 10*uint64(n) || in.Bloom.Hash != "SHA256-BE64-ODD" || in.Bloom.BitOrder != "LSB0" {
		return errors.New("Bloom metapodaci nisu potpuni ili m < 10·n")
	}
	stored := map[string]bool{}
	for _, rec := range in.Records {
		stored[rec.Key] = true
		if kinds[rec.Key] != rec.Kind {
			return fmt.Errorf("zapis %s je %s, očekivano %s", rec.Key, rec.Kind, kinds[rec.Key])
		}
		if !rec.BloomMaybe {
			return fmt.Errorf("produkcioni filter kaže „odsutan“ za sačuvan ključ %s (%s)", rec.Key, rec.Kind)
		}
		if !bloomMember(bits, in.Bloom.M, in.Bloom.K, rec.Key) {
			return fmt.Errorf("nezavisno izračunavanje ne nalazi %s u bitovima filtera", rec.Key)
		}
	}
	env.OraclePassed("SST-002: nema lažno negativnih, tombstone u filteru")
	if _, err := r.restartServedFromDisk(); err != nil {
		return err
	}

	r.phase("absent-gets")
	// Absent keys: an existing index with a lowercase suffix sorts strictly
	// between two stored keys, so it is inside the range by construction.
	rng := r.gen.Rand()
	absent := make([]string, 0, m)
	seen := map[string]bool{}
	for int64(len(absent)) < m {
		i := rng.Int64N(n - 1)
		var suffix []byte
		for l := 1 + rng.IntN(3); l > 0; l-- {
			suffix = append(suffix, byte('a'+rng.IntN(26)))
		}
		key := r.key(i) + string(suffix)
		if seen[key] || stored[key] || key <= in.Footer.MinKey || key >= in.Footer.MaxKey {
			continue
		}
		seen[key] = true
		absent = append(absent, key)
	}
	epoch, err := r.reset()
	if err != nil {
		return err
	}
	for _, key := range absent {
		if err := r.getAbsent(key); err != nil {
			return err
		}
	}
	s, err := r.statsSince(epoch)
	if err != nil {
		return err
	}
	summary := map[string]any{"absentKeys": m, "bloomNegativeSkips": s.BloomNegativeSkips, "bloomPositiveProbes": s.BloomPositiveProbes, "sstableDataBlocksRead": s.SSTableDataBlocksRead,
		"falsePositiveRate": float64(s.BloomPositiveProbes) / float64(m)}
	if err := r.save("bloom", summary); err != nil {
		return err
	}
	switch {
	case s.BloomNegativeSkips+s.BloomPositiveProbes != m:
		return fmt.Errorf("negativni + pozitivni = %d, očekivano M = %d", s.BloomNegativeSkips+s.BloomPositiveProbes, m)
	case float64(s.BloomPositiveProbes) > 0.05*float64(m):
		return fmt.Errorf("lažno pozitivnih %d od %d prelazi 5%%", s.BloomPositiveProbes, m)
	case s.SSTableDataBlocksRead > 2*s.BloomPositiveProbes:
		return fmt.Errorf("pročitano %d blokova za %d pozitivnih proba: negativne probe čitaju blokove", s.SSTableDataBlocksRead, s.BloomPositiveProbes)
	case s.RangeScanBlocksRead != 0:
		return errors.New("GET se brojao kao skeniranje")
	}
	env.OraclePassed("SST-002: odnos lažno pozitivnih ≤ 5% i nula čitanja za negativne")
	return nil
}

// 1 Empty volume, table-keys keys with value-bytes values, one flush,
// restart with an empty MemTable (inspect: >= 100 blocks); 2 for each
// probe index and for the first key of a middle block: counter reset, GET,
// counter deltas; one probe repeated after another restart; 3 no
// failpoint; 4 mutations 200; 5 model = the PUTs; 6 one table whose block
// count and index come from inspect; 7 the sparse index bounds the read:
// exactly the predicted block (our baseline; the spec allows two), bytes
// equal to that block's framed length, never the table. Not proven: time.
func runSST003(ctx context.Context, env *Env) error {
	r, err := newSSTCase(ctx, env, "index")
	if err != nil {
		return err
	}
	n := env.Params.Int("table-keys")
	var indexes []int64
	for _, f := range strings.Split(env.Params.String("probe-indexes"), ",") {
		i, err := strconv.ParseInt(strings.TrimSpace(f), 10, 64)
		if err != nil || i < 0 || i >= n {
			return fmt.Errorf("probe-indexes: %q nije indeks u 0..%d", f, n-1)
		}
		indexes = append(indexes, i)
	}
	_, in, err := r.fillTable(n, 0)
	if err != nil {
		return err
	}
	if len(in.Blocks) < 100 {
		return fmt.Errorf("tabela ima %d blokova, potrebno je najmanje 100: povećaj value-bytes", len(in.Blocks))
	}
	r.phase("probes")
	type indexedProbe struct {
		probe
		Block         int   `json:"block"`
		BlockOffset   int64 `json:"blockOffset"`
		BlockLength   int64 `json:"blockLength"`
		IndexFirstKey string
	}
	var probes []indexedProbe
	probeKey := func(key string) error {
		b := in.blockOf(key)
		if b < 0 {
			return fmt.Errorf("%s je ispod prve stavke indeksa", key)
		}
		p, err := r.getProbe(key, true)
		if err != nil {
			return err
		}
		ip := indexedProbe{probe: p, Block: b, BlockOffset: in.Blocks[b].Offset, BlockLength: in.Blocks[b].Length, IndexFirstKey: in.Index[b].FirstKey}
		probes = append(probes, ip)
		r.env.RecordID("probe:"+key, fmt.Sprintf("block %d offset %d length %d", b, ip.BlockOffset, ip.BlockLength))
		switch {
		case p.Positive != 1:
			return fmt.Errorf("%s: Bloom nije konsultovan jednom (%+v)", key, p)
		case p.Blocks != 1:
			return fmt.Errorf("%s: pročitano %d blokova, očekivan tačno jedan kandidat (polazna vrednost; spec dozvoljava dva)", key, p.Blocks)
		case p.Bytes != ip.BlockLength:
			return fmt.Errorf("%s: pročitano %d bajtova, blok %d ima %d", key, p.Bytes, b, ip.BlockLength)
		case p.Bytes*10 >= in.FileSize:
			return fmt.Errorf("%s: pročitani bajtovi nisu zanemarljivi prema tabeli", key)
		}
		return nil
	}
	for _, i := range indexes {
		if err := probeKey(r.key(i)); err != nil {
			return err
		}
	}
	// A key exactly equal to the first key of a middle block.
	if err := probeKey(in.Index[len(in.Index)/2].FirstKey); err != nil {
		return err
	}
	if _, err := r.restartServedFromDisk(); err != nil {
		return err
	}
	if err := probeKey(r.key(indexes[len(indexes)-1])); err != nil {
		return err
	}
	if err := r.save("probes", probes); err != nil {
		return err
	}
	env.OraclePassed("SST-003: svaka pretraga čita tačno predviđeni blok")
	return nil
}

// 1 Empty volume, table-keys fixed-width keys (tombstone-keys of them
// right after the scan start deleted), one flush, restart (inspect: >= 200
// blocks); 2 counter reset, one SCAN starting tail-percent before the end,
// ending just after the scan-limit-th expected live key; 3 no failpoint;
// 4 mutations 200; 5 model = the PUTs minus the tombstones; 6 one table;
// 7 §12.1 positioning: exactly scan-limit ordered items, the block range
// from the start's block to the last item's block plus one boundary block,
// rangeScanBlocksRead within sstableDataBlocksRead and far below the
// table. Not proven: efficiency of merge across sources (SST-005).
func runSST004(ctx context.Context, env *Env) error {
	r, err := newSSTCase(ctx, env, "range")
	if err != nil {
		return err
	}
	n, limit, tomb := env.Params.Int("table-keys"), env.Params.Int("scan-limit"), env.Params.Int("tombstone-keys")
	start := n - n*env.Params.Int("tail-percent")/100
	if start+1+tomb+limit+1 >= n {
		return errors.New("tail-percent, tombstone-keys i scan-limit ne staju u kraj tabele")
	}
	r.phase("fill")
	for i := int64(0); i < n; i++ {
		if err := r.put(r.key(i), r.value(i)); err != nil {
			return err
		}
	}
	for i := start + 1; i <= start+tomb; i++ {
		if err := r.del(r.key(i)); err != nil {
			return err
		}
	}
	if err := env.RecordModel(map[string]any{"digest": r.model.digest(), "keys": len(r.model)}); err != nil {
		return err
	}
	tableID, err := r.flushOne()
	if err != nil {
		return err
	}
	in, err := r.inspectStopped(tableID)
	if err != nil {
		return err
	}
	if len(in.Blocks) < 200 {
		return fmt.Errorf("tabela ima %d blokova, potrebno je najmanje 200", len(in.Blocks))
	}
	// Expected: the next limit live keys from start (tombstones skipped).
	var expected []string
	for i := start; i < n && int64(len(expected)) < limit; i++ {
		if _, live := r.model[r.key(i)]; live {
			expected = append(expected, r.key(i))
		}
	}
	lastIndex, _ := strconv.ParseInt(expected[len(expected)-1][len(r.prefix):], 10, 64)
	end := r.key(lastIndex + 1)
	firstBlock, lastBlock := in.blockOf(r.key(start)), in.blockOf(expected[len(expected)-1])
	maxBlocks := int64(lastBlock-firstBlock+1) + 1
	plan := map[string]any{"start": r.key(start), "end": end, "limit": limit, "expected": expected, "firstBlock": firstBlock, "lastBlock": lastBlock, "maxRangeScanBlocks": maxBlocks, "tableBlocks": len(in.Blocks)}
	if err := r.save("plan", plan); err != nil {
		return err
	}

	r.phase("scan")
	epoch, err := r.reset()
	if err != nil {
		return err
	}
	res := r.client.Scan(r.ctx, r.key(start), end, int(limit))
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	if err := checkScanItems(res, expected, r.model); err != nil {
		return err
	}
	s, err := r.statsSince(epoch)
	if err != nil {
		return err
	}
	if err := r.save("counters", s); err != nil {
		return err
	}
	switch {
	case s.RangeScanBlocksRead < 1 || s.RangeScanBlocksRead > maxBlocks:
		return fmt.Errorf("rangeScanBlocksRead=%d, dozvoljeno 1..%d (blokovi %d..%d + 1)", s.RangeScanBlocksRead, maxBlocks, firstBlock, lastBlock)
	case s.SSTableDataBlocksRead != s.RangeScanBlocksRead:
		return fmt.Errorf("sstableDataBlocksRead=%d ≠ rangeScanBlocksRead=%d bez ijednog GET-a", s.SSTableDataBlocksRead, s.RangeScanBlocksRead)
	case s.RangeScanBlocksRead*10 > int64(len(in.Blocks)):
		return errors.New("skeniranje je prošlo veliki deo tabele: nije pozicionirano kroz indeks")
	case s.BloomNegativeSkips+s.BloomPositiveProbes != 0:
		return errors.New("SCAN je konsultovao Bloom")
	}
	env.OraclePassed("SST-004: tačnih 20 stavki iz ograničenog raspona blokova")
	return nil
}

// checkScanItems compares a SCAN response with the expected ordered keys
// and the model's values, and checks count and observedPartitions.
func checkScanItems(res *harness.Result, expected []string, model kvState) error {
	if len(res.Items) != len(expected) {
		return fmt.Errorf("SCAN vratio %d stavki, očekivano %d", len(res.Items), len(expected))
	}
	for i, it := range res.Items {
		if it.Key != expected[i] {
			return fmt.Errorf("SCAN stavka %d je %s, očekivano %s", i, it.Key, expected[i])
		}
		if i > 0 && res.Items[i-1].Key >= it.Key {
			return fmt.Errorf("SCAN nije strogo uređen kod %s", it.Key)
		}
		if want, ok := model[it.Key]; !ok || !bytes.Equal(it.Value, want) {
			return fmt.Errorf("SCAN vrednost %s se razlikuje od modela", it.Key)
		}
	}
	e := res.Envelope
	if e.Count == nil || *e.Count != len(expected) {
		return errors.New("SCAN count se ne slaže sa brojem stavki")
	}
	if e.ObservedPartitions == nil || len(*e.ObservedPartitions) != 1 || (*e.ObservedPartitions)[0].PartitionID != 0 || (*e.ObservedPartitions)[0].Epoch != 0 {
		return errors.New("observedPartitions nije [{0,0}]")
	}
	return nil
}

// 1 Empty volume: table 1 from alpha=A1, beta=B1, epsilon=E1; table 2 from
// alpha=A2, gamma=G2, delta=D2; then DELETE beta, PUT delta=D3; 2 manual
// flush paused on sstable.after-write.before-sync (the two records are the
// immutable generation), then PUT alpha=A4, DELETE gamma, PUT zeta=Z4 in
// the new active one; GET of every key and SCAN [alpha,zzzz) while paused,
// after release and publication, and after a manual compaction; 3 PAUSE
// only, released; 4 every mutation 200; 5 live state alpha=A4, delta=D3,
// epsilon=E1, zeta=Z4; beta and gamma absent; 6 during the pause: active
// and immutable MemTable and two tables; after: three tables, then one;
// 7 I3 and I8 across every source: the winner is the highest sequence,
// never the table order; the tombstone winner ends the search. Not
// proven: a crash during publication (FLS scenarios).
func runSST005(ctx context.Context, env *Env) error {
	r, err := newSSTCase(ctx, env, "merge")
	if err != nil {
		return err
	}
	limit := int(env.Params.Int("scan-limit"))
	v := func(label string) []byte {
		b := r.gen.Value(int(env.Params.Int("value-bytes")))
		copy(b, label)
		b[len(b)-1] = 0xff
		return b
	}
	values := map[string][]byte{}
	for _, l := range []string{"A1", "B1", "E1", "A2", "G2", "D2", "D3", "A4", "Z4"} {
		values[l] = v(l)
	}
	r.phase("tables")
	for _, m := range []mutation{{"PUT", "alpha", values["A1"]}, {"PUT", "beta", values["B1"]}, {"PUT", "epsilon", values["E1"]}} {
		if err := r.put(m.Key, m.Value); err != nil {
			return err
		}
	}
	t1, err := r.flushOne()
	if err != nil {
		return err
	}
	for _, m := range []mutation{{"PUT", "alpha", values["A2"]}, {"PUT", "gamma", values["G2"]}, {"PUT", "delta", values["D2"]}} {
		if err := r.put(m.Key, m.Value); err != nil {
			return err
		}
	}
	t2, err := r.flushOne()
	if err != nil {
		return err
	}
	if err := r.del("beta"); err != nil {
		return err
	}
	if err := r.put("delta", values["D3"]); err != nil {
		return err
	}
	r.phase("paused-flush")
	if _, err := r.client.ArmFailpoint(r.ctx, "pause-flush", harness.FailpointRule{Name: "sstable.after-write.before-sync", Action: harness.ActionPause, MaxTriggers: harness.Int64(1), PauseTimeoutMs: harness.Int64(60000)}); err != nil {
		return err
	}
	pending := r.client.Send(r.ctx, harness.Request{Port: harness.AdminPort, Method: http.MethodPost, Path: "/admin/v1/storage/flush", Op: "FLUSH", TimeoutMs: 10000})
	{
		ctx, cancel := context.WithTimeout(r.ctx, 15*time.Second)
		defer cancel()
		ts, err := harness.WaitToken(ctx, r.client, r.node, "pause-flush")
		if err != nil {
			return err
		}
		if ts.State != harness.TokenTriggered {
			return fmt.Errorf("pause-flush je %s, očekivano TRIGGERED", ts.State)
		}
	}
	st, err := r.status()
	if err != nil {
		return err
	}
	if st.ImmutableMemtable == nil || st.ImmutableMemtable.EntryCount != 2 || len(st.SSTables) < 2 {
		return errors.New("tokom pauze nema nepromenljive MemTable sa dva zapisa i dve tabele")
	}
	for _, m := range []mutation{{"PUT", "alpha", values["A4"]}, {"DELETE", "gamma", nil}, {"PUT", "zeta", values["Z4"]}} {
		if m.Kind == "PUT" {
			err = r.put(m.Key, m.Value)
		} else {
			err = r.del(m.Key)
		}
		if err != nil {
			return err
		}
	}
	st, err = r.status()
	if err != nil {
		return err
	}
	if st.ActiveMemtable.EntryCount != 3 || st.ImmutableMemtable == nil {
		return errors.New("nova aktivna generacija nema tri zapisa uz nepromenljivu")
	}
	if err := r.save("status-paused", st); err != nil {
		return err
	}
	// Sources by sequence (IDs and sequence gaps are read, never assumed,
	// CLAUDE.md §10-K11): table 1 < table 2 < immutable < active.
	var seq1, seq2 [2]int64
	for _, t := range st.SSTables {
		switch t.TableID {
		case t1:
			if t.MinKey != "alpha" || t.MaxKey != "epsilon" || t.EntryCount != 3 {
				return errors.New("tabela 1 nema alpha..epsilon sa tri zapisa")
			}
			seq1 = [2]int64{t.MinSequence, t.MaxSequence}
		case t2:
			if t.MinKey != "alpha" || t.MaxKey != "gamma" || t.EntryCount != 3 {
				return errors.New("tabela 2 nema alpha..gamma sa tri zapisa")
			}
			seq2 = [2]int64{t.MinSequence, t.MaxSequence}
		}
	}
	im, ac := st.ImmutableMemtable, st.ActiveMemtable
	if seq1[1] == 0 || seq2[0] <= seq1[1] || im.MinSequence == nil || *im.MinSequence <= seq2[1] || im.MaxSequence == nil || ac.MinSequence == nil || *ac.MinSequence <= *im.MaxSequence {
		return errors.New("redni brojevi izvora nisu rastući: tabela 1 < tabela 2 < nepromenljiva < aktivna")
	}
	expected := []string{"alpha", "delta", "epsilon", "zeta"}
	live := kvState{"alpha": values["A4"], "delta": values["D3"], "epsilon": values["E1"], "zeta": values["Z4"]}
	verify := func(point string) error {
		r.phase(point)
		for key, want := range live {
			res := r.client.Get(r.ctx, key)
			if err := res.Expect(http.StatusOK, ""); err != nil {
				return err
			}
			if !bytes.Equal(res.Value, want) {
				return fmt.Errorf("%s: GET %s nije pobednik po rednom broju", point, key)
			}
		}
		for _, key := range []string{"beta", "gamma"} {
			if err := r.getAbsent(key); err != nil {
				return fmt.Errorf("%s: %w", point, err)
			}
		}
		res := r.client.Scan(r.ctx, "alpha", "zzzz", limit)
		if err := res.Expect(http.StatusOK, ""); err != nil {
			return err
		}
		if err := checkScanItems(res, expected[:min(limit, len(expected))], live); err != nil {
			return fmt.Errorf("%s: %w", point, err)
		}
		env.OraclePassed("SST-005: " + point)
		return nil
	}
	if err := verify("during-pause"); err != nil {
		return err
	}
	if _, err := r.client.ReleaseFailpoint(r.ctx, "pause-flush"); err != nil {
		return err
	}
	flushRes := pending.Wait()
	out, err := decodeFlush(flushRes)
	if err != nil {
		return err
	}
	if out.Result != "PUBLISHED" || len(out.PublishedTableIDs) != 1 {
		return fmt.Errorf("pauzirani flush nije objavio jednu tabelu: %+v", out)
	}
	st, err = r.idle()
	if err != nil {
		return err
	}
	if len(st.SSTables) != 3 {
		return fmt.Errorf("posle flush-a ima %d tabela, očekivano 3", len(st.SSTables))
	}
	if err := verify("after-flush"); err != nil {
		return err
	}
	r.phase("compaction")
	_, raw, _ := r.client.Compact(r.ctx, 10000)
	comp, err := decodeCompact(raw)
	if err != nil {
		return err
	}
	if comp.Result != "PUBLISHED" || len(comp.InputTableIDs) != 3 || comp.OutputTableID == nil {
		return fmt.Errorf("compaction nije spojio tri tabele: %+v", comp)
	}
	st, err = r.idle()
	if err != nil {
		return err
	}
	// The active MemTable (alpha=A4, gamma tombstone, zeta) is not part of
	// the compaction: the output holds alpha=A2, beta tombstone, delta=D3,
	// epsilon=E1 and gamma=G2.
	if len(st.SSTables) != 1 || st.SSTables[0].TableID != *comp.OutputTableID || st.SSTables[0].EntryCount != 5 {
		return errors.New("posle compaction-a nije ostala jedna tabela sa 5 zapisa")
	}
	if err := verify("after-compaction"); err != nil {
		return err
	}
	// The output keeps the beta tombstone over B1 (I8) and the newest
	// version of every key.
	if err := r.stop(); err != nil {
		return err
	}
	in, err := r.inspectTable(*comp.OutputTableID)
	if err != nil {
		return err
	}
	got := map[string]string{}
	for _, rec := range in.Records {
		got[rec.Key] = rec.Kind
		if rec.Value != nil {
			b, err := base64.StdEncoding.DecodeString(*rec.Value)
			if err != nil {
				return err
			}
			got[rec.Key] += "=" + string(b[:2])
		}
	}
	want := map[string]string{"alpha": "PUT=A2", "beta": "DELETE", "delta": "PUT=D3", "epsilon": "PUT=E1", "gamma": "PUT=G2"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		return fmt.Errorf("compaction izlaz %v, očekivano %v", got, want)
	}
	return r.save("output", in)
}

// 1 Base: table-keys keys, one flush, SIGKILL; each subcase is a clone;
// 2 start of the clone; 3 one edit per clone: (a) a data block byte, (b)
// an index byte, (c) a Bloom bits byte, (d) a footer byte, (e) truncation,
// (f) the referenced file removed, (g) MANIFEST.json made invalid JSON,
// (h) a manifest field changed (entryCount); 4 no mutation; public GET
// 503 NODE_NOT_READY; 5 model unchanged, nothing served; 6 lifecycle
// FAILED with the category of the cause, the referenced file and the
// manifest untouched, inspect exit != 0; 7 I4, I7, I9: startup validates
// every referenced byte. Not proven: repair (out of scope).
func runSST006(ctx context.Context, env *Env) error {
	base, err := newSSTCase(ctx, env, "base")
	if err != nil {
		return err
	}
	n := env.Params.Int("table-keys")
	tableID, in, err := base.fillTable(n, 0)
	if err != nil {
		return err
	}
	if len(in.Blocks) < 2 {
		return errors.New("tabela mora imati više blokova: povećaj table-keys ili value-bytes")
	}
	if err := base.stop(); err != nil {
		return err
	}
	rel := sstRel(tableID)
	mask := byte(env.Params.Int("flip-mask"))
	blockOff := env.Params.Int("block-offset")
	if blockOff >= in.Blocks[1].Length-4 {
		return errors.New("block-offset prelazi drugi blok")
	}
	type sub struct {
		name, category string
		edit           func(s *harness.Subcase) (string, error)
	}
	subs := []sub{
		{"a-data-block", "DATA_BLOCK", func(s *harness.Subcase) (string, error) {
			e, err := s.FlipByte(rel, in.Blocks[1].Offset+blockOff, mask)
			return fmt.Sprint(e), err
		}},
		{"b-index", "INDEX", func(s *harness.Subcase) (string, error) {
			e, err := s.FlipByte(rel, in.Footer.IndexOffset+6, mask)
			return fmt.Sprint(e), err
		}},
		{"c-bloom", "BLOOM", func(s *harness.Subcase) (string, error) {
			e, err := s.FlipByte(rel, in.Footer.BloomOffset+20, mask)
			return fmt.Sprint(e), err
		}},
		{"d-footer", "FOOTER", func(s *harness.Subcase) (string, error) {
			e, err := s.FlipByte(rel, in.FileSize-360+4, mask)
			return fmt.Sprint(e), err
		}},
		{"e-truncate", "TRUNCATED_REGION", func(s *harness.Subcase) (string, error) {
			cut := env.Params.Int("truncate-bytes")
			if cut >= in.FileSize {
				return "", errors.New("truncate-bytes prelazi veličinu fajla")
			}
			e, err := s.TruncateFile(rel, in.FileSize-cut)
			return fmt.Sprint(e), err
		}},
		{"f-missing", "REFERENCED_FILE_MISSING", func(s *harness.Subcase) (string, error) {
			e, err := s.RemoveFile(rel)
			return fmt.Sprint(e), err
		}},
		{"g-manifest-json", "MANIFEST_INVALID", func(s *harness.Subcase) (string, error) {
			e, err := s.PatchByte(pathManifest, 0, '#')
			return fmt.Sprint(e), err
		}},
		{"h-manifest-field", "MANIFEST_TABLE_MISMATCH", func(s *harness.Subcase) (string, error) {
			return patchManifestEntryCount(s.DataDir, tableID)
		}},
	}
	for _, sc := range subs {
		if err := runSST006Subcase(ctx, env, base.sub, sc.name, sc.category, sc.edit, tableID, rel); err != nil {
			return fmt.Errorf("%s: %w", sc.name, err)
		}
	}
	return nil
}

// patchManifestEntryCount rewrites MANIFEST.json with entryCount+1 for
// tableID, keeping it valid JSON.
func patchManifestEntryCount(dataDir string, tableID int64) (string, error) {
	path := filepath.Join(dataDir, filepath.FromSlash(pathManifest))
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return "", err
	}
	var tables []map[string]json.RawMessage
	if err := json.Unmarshal(m["sstables"], &tables); err != nil {
		return "", err
	}
	var note string
	for _, t := range tables {
		var id, count int64
		if json.Unmarshal(t["tableId"], &id) == nil && id == tableID && json.Unmarshal(t["entryCount"], &count) == nil {
			t["entryCount"] = json.RawMessage(strconv.FormatInt(count+1, 10))
			note = fmt.Sprintf("sstables[tableId=%d].entryCount %d -> %d", id, count, count+1)
		}
	}
	if note == "" {
		return "", errors.New("tabela nije u manifestu")
	}
	if m["sstables"], err = json.Marshal(tables); err != nil {
		return "", err
	}
	out, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return note, os.WriteFile(path, out, 0o644)
}

func runSST006Subcase(ctx context.Context, env *Env, base *harness.Subcase, name, category string, edit func(*harness.Subcase) (string, error), tableID int64, rel string) error {
	env.Phase(name + "/clone")
	s, err := env.Case.Subcase(name)
	if err != nil {
		return err
	}
	if err := s.CloneDataFrom(base); err != nil {
		return err
	}
	note, err := edit(s)
	if err != nil {
		return err
	}
	s.Note("edit: " + note)
	env.RecordID(name+":edit", note)
	before, err := readDirState(s.DataDir, false)
	if err != nil {
		return err
	}
	env.Phase(name + "/start")
	node, err := env.Case.NewNode(s, "standalone", "")
	if err != nil {
		return err
	}
	client := env.Case.NewClient(s, node)
	opts := harness.StartOptions{TestMode: true, MemtableMaxBytes: env.Params.Int("memtable-max-bytes")}
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := harness.Restart(sctx, node, opts); err != nil {
		return err
	}
	st, err := harness.WaitFailed(sctx, client, node)
	if err != nil {
		return err
	}
	defer func() {
		if node.Running() {
			_ = node.Kill()
			_, _ = harness.WaitExit(ctx, node)
		}
	}()
	if st.Lifecycle != "FAILED" || st.LastFatalError == nil || st.LastFatalError.Code != category {
		return fmt.Errorf("lifecycle %s, lastFatalError %+v, očekivana kategorija %s", st.Lifecycle, st.LastFatalError, category)
	}
	if strings.Contains(st.LastFatalError.Message, s.DataDir) {
		return errors.New("lastFatalError.message sadrži apsolutnu putanju")
	}
	env.Phase(name + "/not-serving")
	if err := client.Ready(ctx).Expect(http.StatusServiceUnavailable, ""); err != nil {
		return err
	}
	if err := client.Get(ctx, "k00000").Expect(http.StatusServiceUnavailable, "NODE_NOT_READY"); err != nil {
		return err
	}
	if err := client.Scan(ctx, "a", "z", 10).Expect(http.StatusServiceUnavailable, "NODE_NOT_READY"); err != nil {
		return err
	}
	env.Phase(name + "/physical")
	after, err := readDirState(s.DataDir, true)
	if err != nil {
		return err
	}
	for _, p := range []string{rel, pathManifest} {
		b, had := before.Files[p]
		a, has := after.Files[p]
		if had != has || had && (a.Size != b.Size || a.SHA != b.SHA) {
			return fmt.Errorf("%s je promenjen ili obrisan tokom neuspelog oporavka", p)
		}
	}
	if len(after.sstFiles()) != len(before.sstFiles()) {
		return errors.New("skup .sst fajlova se promenio")
	}
	if st.Stats != nil && st.Stats.OrphanFilesRemoved != 0 {
		return errors.New("referencirani fajl ili drugi .sst tretiran kao orphan")
	}
	// Inspectors report the same cause with a non-zero exit, over the
	// stopped clone.
	if err := node.Kill(); err != nil {
		return err
	}
	if _, err := harness.WaitExit(ctx, node); err != nil {
		return err
	}
	env.Phase(name + "/inspect")
	kind, target := "manifest", ""
	if slices.Contains([]string{"DATA_BLOCK", "INDEX", "BLOOM", "FOOTER", "TRUNCATED_REGION"}, category) {
		kind, target = "sstable", strconv.FormatInt(tableID, 10)
	}
	res, err := env.Case.Inspect(ctx, s, kind, target)
	if err != nil {
		return err
	}
	if res.ExitCode == 0 {
		return fmt.Errorf("inspect %s vratio 0 nad oštećenim stanjem", kind)
	}
	if kind == "sstable" {
		var in sstInspection
		if err := json.Unmarshal([]byte(res.Stdout), &in); err != nil || in.Status != "CORRUPT" || in.Corruption == nil || in.Corruption.Category != category {
			return fmt.Errorf("inspect sstable ne prijavljuje %s: %s %v", category, res.Stdout, err)
		}
	} else if !strings.Contains(res.Stderr, category) {
		return fmt.Errorf("inspect manifest ne prijavljuje %s: %s", category, res.Stderr)
	}
	// Also inspect manifest for the SSTable subcases: the reference check
	// fails with the same category.
	if kind == "sstable" {
		res, err := env.Case.Inspect(ctx, s, "manifest", "")
		if err != nil {
			return err
		}
		if res.ExitCode == 0 || !strings.Contains(res.Stderr, category) {
			return fmt.Errorf("inspect manifest ne prijavljuje %s za referenciranu tabelu: %d %s", category, res.ExitCode, res.Stderr)
		}
	}
	final, err := readDirState(s.DataDir, false)
	if err != nil {
		return err
	}
	for p, b := range before.Files {
		if a, ok := final.Files[p]; !ok || a.SHA != b.SHA {
			if p == "LOCK" || strings.HasPrefix(p, dirWAL+"/") || strings.HasPrefix(p, dirTmp+"/") {
				continue // LOCK content is not state; a new active WAL segment may have been created before the failure
			}
			return fmt.Errorf("inspect ili oporavak promenio %s", p)
		}
	}
	env.OraclePassed(name + ": FAILED sa " + category + ", fajlovi netaknuti, inspect ≠ 0")
	return nil
}
