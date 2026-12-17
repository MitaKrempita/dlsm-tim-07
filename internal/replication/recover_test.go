// Vlasnik: Paja (oblast C).
//
// recover_test.go proverava unakrsnu proveru (recover.go) nad pravim
// mehanizmom replike i pravim replikacionim dnevnikom u privremenom
// direktorijumu: dovršavanje oznake na granici force mehanizma → APPLIED,
// primenu COMMIT-ovanih operacija, usamljen PREPARE, neslaganja i
// ponovljen poziv.

package replication

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"dlsm/internal/engine"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/replog"
	"dlsm/internal/stats"
)

const testPartition = 13

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// replica je jedna replika particije 13 na disku: mehanizam i dnevnik.
type replica struct {
	t      *testing.T
	root   string
	eng    *engine.Engine
	writer *replog.Writer
	stats  *stats.Counters
}

func newReplica(t *testing.T) *replica {
	t.Helper()
	r := &replica{t: t, root: t.TempDir(), stats: stats.New()}
	w, err := replog.Create(testCtx(t), r.logDir(), replog.Header{PartitionID: testPartition, CreationEpoch: 1, NodeID: "storage-4"})
	if err != nil {
		t.Fatal(err)
	}
	r.writer = w
	r.openEngine()
	return r
}

func (r *replica) logDir() string { return r.root }

func (r *replica) openEngine() {
	r.t.Helper()
	e, err := engine.New(engine.Config{
		DataDir:          filepath.Join(r.root, "engine"),
		NodeID:           "storage-4",
		MemtableMaxBytes: engine.DefaultMemtableMaxBytes,
		Stats:            r.stats,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		Replica:          true,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	if err := e.Recover(testCtx(r.t)); err != nil {
		r.t.Fatalf("engine Recover = %v", err)
	}
	r.eng = e
}

// mutation je PUT k=v sa partitionSequence s i pravim digest-om.
type mutation struct {
	id     protocol.OperationID
	digest protocol.Digest
	key    string
	value  string
}

func put(t *testing.T, s uint64, key, value string) mutation {
	t.Helper()
	id := protocol.OperationID{PartitionID: testPartition, Epoch: 1, PartitionSequence: s}
	d, err := protocol.MutationDigest(id, record.KindPut, []byte(key), []byte(value))
	if err != nil {
		t.Fatal(err)
	}
	return mutation{id, d, key, value}
}

func (r *replica) log(rec replog.Record) {
	r.t.Helper()
	if err := r.writer.Append(testCtx(r.t), rec); err != nil {
		r.t.Fatal(err)
	}
}

func (r *replica) prepare(m mutation) {
	r.log(replog.Record{Type: replog.TypePrepare, OperationID: m.id, Digest: m.digest, Kind: record.KindPut,
		Key: []byte(m.key), Value: []byte(m.value), RequestID: "req-" + m.id.String()})
}

func (r *replica) commit(m mutation) {
	r.log(replog.Record{Type: replog.TypeCommit, OperationID: m.id, Digest: m.digest})
}

// engineApply primenjuje m u mehanizam i vraća lokalni redni broj.
func (r *replica) engineApply(m mutation) int64 {
	r.t.Helper()
	res, err := r.eng.ApplyCommitted(testCtx(r.t), record.Replication{PartitionID: m.id.PartitionID, Epoch: m.id.Epoch,
		PartitionSequence: m.id.PartitionSequence, Digest: m.digest}, record.KindPut, []byte(m.key), []byte(m.value))
	if err != nil || res.Outcome != engine.ApplyApplied {
		r.t.Fatalf("engine apply %s = %+v, %v", m.id, res, err)
	}
	return res.MutationSequence
}

func (r *replica) applied(m mutation, seq int64) {
	r.log(replog.Record{Type: replog.TypeApplied, OperationID: m.id, Digest: m.digest, LocalEngineSequence: seq})
}

// full je cela operacija kao na pomoćnoj replici: P, C, mehanizam, A.
func (r *replica) full(m mutation) {
	r.prepare(m)
	r.commit(m)
	r.applied(m, r.engineApply(m))
}

// restart simulira pad i novo pokretanje: zatvara oba, pa korak 5
// (skeniranje + nastavak dnevnika) i korak 6 (oporavak mehanizma).
func (r *replica) restart() replog.ScanResult {
	r.t.Helper()
	if err := r.writer.Close(); err != nil {
		r.t.Fatal(err)
	}
	if err := r.eng.Close(); err != nil {
		r.t.Fatal(err)
	}
	path := filepath.Join(r.logDir(), replog.FileName)
	scan, err := replog.Scan(path, nil)
	if err != nil || scan.Status != replog.StatusValid {
		r.t.Fatalf("scan = %+v, %v", scan, err)
	}
	w, err := replog.OpenWriter(path, scan)
	if err != nil {
		r.t.Fatal(err)
	}
	r.writer = w
	r.openEngine()
	r.t.Cleanup(func() { r.writer.Close(); r.eng.Close() })
	return scan
}

func (r *replica) get(key string) (string, bool) {
	r.t.Helper()
	v, found, err := r.eng.Get(testCtx(r.t), []byte(key))
	if err != nil {
		r.t.Fatal(err)
	}
	return string(v), found
}

func TestReconcileNothingToDo(t *testing.T) {
	r := newReplica(t)
	r.full(put(t, 1, "alpha", "A"))
	r.full(put(t, 2, "beta", "B"))
	scan := r.restart()
	before := r.stats.Snapshot()
	out, err := Reconcile(testCtx(t), scan, r.writer, r.eng)
	if err != nil || !out.Ready || out.MarkersCompleted != 0 || out.OperationsApplied != 0 {
		t.Fatalf("Reconcile = %+v, %v", out, err)
	}
	if out.State.AppliedIndex != 2 || out.State.CommitIndex != 2 {
		t.Errorf("indexes applied %d commit %d, want 2 and 2", out.State.AppliedIndex, out.State.CommitIndex)
	}
	if after := r.stats.Snapshot(); after.WALAppendAttempts != before.WALAppendAttempts {
		t.Error("engine written")
	}
}

// TestReconcileMarkerAfterEngineForce: pad između force-a mehanizma i
// oznake APPLIED (CP2 §12.2, failpoint
// replication.replica.after-local-apply.before-applied-marker). Posle
// restarta se dopisuje samo oznaka, sa prvim lokalnim rednim brojem, bez
// druge primene (CP2-REP-010).
func TestReconcileMarkerAfterEngineForce(t *testing.T) {
	r := newReplica(t)
	r.full(put(t, 1, "alpha", "A"))
	m := put(t, 2, "alpha", "A2")
	r.prepare(m)
	r.commit(m)
	firstSeq := r.engineApply(m) // force mehanizma; oznaka nikad nije napisana
	scan := r.restart()
	if scan.State.AppliedIndex != 1 || scan.State.CommitIndex != 2 {
		t.Fatalf("before: applied %d commit %d", scan.State.AppliedIndex, scan.State.CommitIndex)
	}
	before := r.stats.Snapshot()
	out, err := Reconcile(testCtx(t), scan, r.writer, r.eng)
	if err != nil || !out.Ready || out.MarkersCompleted != 1 || out.OperationsApplied != 0 {
		t.Fatalf("Reconcile = %+v, %v", out, err)
	}
	if after := r.stats.Snapshot(); after.WALAppendAttempts != before.WALAppendAttempts {
		t.Error("the operation was applied to the engine a second time")
	}
	if op, _ := out.State.Lookup(m.id); op.State != replog.OpApplied || op.LocalEngineSequence != firstSeq {
		t.Errorf("op %+v, want APPLIED at %d", op, firstSeq)
	}

	// Trajno: posle još jednog restarta dnevnik ima APPLIED, nema šta da se radi.
	scan = r.restart()
	if scan.State.AppliedIndex != 2 {
		t.Fatalf("after restart applied %d, want 2", scan.State.AppliedIndex)
	}
	out, err = Reconcile(testCtx(t), scan, r.writer, r.eng)
	if err != nil || out.MarkersCompleted != 0 || out.OperationsApplied != 0 {
		t.Fatalf("second Reconcile = %+v, %v", out, err)
	}
}

// TestReconcileAppliesCommitted: COMMIT je trajan, mehanizam zaostaje
// (replication.replica.after-commit-force.before-local-apply). Operacija se
// primenjuje sa trajnim sadržajem iz dnevnika, pa APPLIED.
func TestReconcileAppliesCommitted(t *testing.T) {
	r := newReplica(t)
	r.full(put(t, 1, "alpha", "A"))
	m := put(t, 2, "beta", "B")
	r.prepare(m)
	r.commit(m)
	scan := r.restart()
	out, err := Reconcile(testCtx(t), scan, r.writer, r.eng)
	if err != nil || !out.Ready || out.MarkersCompleted != 0 || out.OperationsApplied != 1 {
		t.Fatalf("Reconcile = %+v, %v", out, err)
	}
	if v, found := r.get("beta"); !found || v != "B" {
		t.Errorf("beta = %q %v, want B", v, found)
	}
	_, seq, _, _ := r.eng.LastApplied()
	if op, _ := out.State.Lookup(m.id); op.State != replog.OpApplied || op.LocalEngineSequence != seq {
		t.Errorf("op %+v, want APPLIED at %d", op, seq)
	}
}

// TestReconcileUnresolvedPrepare: usamljen PREPARE se ne razrešava, ne
// primenjuje i ne briše; particija nije spremna (CP2 §13.1).
func TestReconcileUnresolvedPrepare(t *testing.T) {
	r := newReplica(t)
	r.full(put(t, 1, "alpha", "A"))
	m := put(t, 2, "beta", "B")
	r.prepare(m)
	scan := r.restart()
	out, err := Reconcile(testCtx(t), scan, r.writer, r.eng)
	if err != nil {
		t.Fatal(err)
	}
	if out.Ready || len(out.Unresolved) != 1 || out.Unresolved[0] != m.id {
		t.Fatalf("Reconcile = %+v, want not ready with %s unresolved", out, m.id)
	}
	if _, found := r.get("beta"); found {
		t.Error("PREPARE became visible (D4)")
	}
	if out.State.PreparedIndex != 2 || out.State.CommitIndex != 1 {
		t.Errorf("indexes prepared %d commit %d", out.State.PreparedIndex, out.State.CommitIndex)
	}
}

// TestReconcileMismatch: dnevnik i mehanizam se ne slažu → izričit
// neuspeh, ništa se ne upisuje ni u jedan sloj.
func TestReconcileMismatch(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, r *replica)
	}{
		{"engine holds an operation only prepared", func(t *testing.T, r *replica) {
			m := put(t, 1, "alpha", "A")
			r.prepare(m)
			r.engineApply(m)
		}},
		{"engine holds an operation the log never saw", func(t *testing.T, r *replica) {
			r.engineApply(put(t, 1, "alpha", "A"))
		}},
		{"digest differs", func(t *testing.T, r *replica) {
			m := put(t, 1, "alpha", "A")
			r.prepare(m)
			r.commit(m)
			other := m
			other.digest[0] ^= 0xFF
			r.engineApply(other)
		}},
		{"log applied, engine empty", func(t *testing.T, r *replica) {
			m := put(t, 1, "alpha", "A")
			r.prepare(m)
			r.commit(m)
			r.applied(m, 1)
		}},
		{"engine behind the log", func(t *testing.T, r *replica) {
			r.full(put(t, 1, "alpha", "A"))
			m := put(t, 2, "beta", "B")
			r.prepare(m)
			r.commit(m)
			r.applied(m, 99)
		}},
		{"local sequence differs", func(t *testing.T, r *replica) {
			m := put(t, 1, "alpha", "A")
			r.prepare(m)
			r.commit(m)
			r.applied(m, r.engineApply(m)+1)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newReplica(t)
			tc.setup(t, r)
			scan := r.restart()
			size := r.writer.SizeBytes()
			before := r.stats.Snapshot()
			if _, err := Reconcile(testCtx(t), scan, r.writer, r.eng); !errors.Is(err, ErrDataMismatch) {
				t.Fatalf("Reconcile = %v, want ErrDataMismatch", err)
			}
			if r.writer.SizeBytes() != size || r.stats.Snapshot().WALAppendAttempts != before.WALAppendAttempts {
				t.Error("something was written")
			}
		})
	}
}

// TestReconcileAfterFlush: posle flush-a i restarta mehanizam i dalje zna
// svoju poslednju operaciju, jer je SSTable mehanizma replike nosi (oblast
// E); bez posla particija je spremna, a COMMIT bez APPLIED se dovršava iz
// dnevnika kao i inače.
func TestReconcileAfterFlush(t *testing.T) {
	r := newReplica(t)
	r.full(put(t, 1, "alpha", "A"))
	if _, err := r.eng.Maintenance().Flush(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	scan := r.restart()
	if out, err := Reconcile(testCtx(t), scan, r.writer, r.eng); err != nil || !out.Ready || out.OperationsApplied != 0 {
		t.Fatalf("nothing pending: %+v, %v", out, err)
	}

	m := put(t, 2, "beta", "B")
	r.prepare(m)
	r.commit(m)
	scan = r.restart()
	out, err := Reconcile(testCtx(t), scan, r.writer, r.eng)
	if err != nil || !out.Ready || out.MarkersCompleted != 0 || out.OperationsApplied != 1 {
		t.Fatalf("Reconcile = %+v, %v", out, err)
	}
	if v, found := r.get("beta"); !found || v != "B" {
		t.Errorf("beta = %q %v, want B", v, found)
	}
	id, seq, ok, err := r.eng.LastApplied()
	if !ok || err != nil || id.PartitionSequence != 2 || id.Digest != m.digest {
		t.Fatalf("LastApplied = %+v %d %v %v", id, seq, ok, err)
	}
	if op, _ := out.State.Lookup(m.id); op.State != replog.OpApplied || op.LocalEngineSequence != seq {
		t.Errorf("op %+v, want APPLIED at %d", op, seq)
	}
}

func TestReconcileRefusesNonValidLog(t *testing.T) {
	r := newReplica(t)
	scan := r.restart()
	scan.Status = replog.StatusTornTail
	if _, err := Reconcile(testCtx(t), scan, r.writer, r.eng); !errors.Is(err, errLogNotValid) {
		t.Fatalf("Reconcile = %v", err)
	}
}
