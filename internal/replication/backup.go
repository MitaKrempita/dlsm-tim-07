// Vlasnik: Paja (oblast C).
//
// backup.go je logika pomoćne replike za PREPARE, COMMIT i napredak
// (CP2 §17, §18, §26.1). HTTP rute, omotač i provere članstva i
// primarne replike prema mapi (CP2 §17.1 korak 1) su oblast B; mutex
// replikacije particije i objava stanja particije su oblast D. Ovde je
// samo ono što replika trajno zna i radi:
//
//	PREPARE: provera → force jednog PREPARE → objava u memoriji → PREPARED
//	         (mehanizam se ne poziva, D4)
//	COMMIT:  trajna priprema → force COMMIT → applyCommitted → force
//	         APPLIED → COMMITTED (CP2 §18.1)
//
// Duplikat nikad ne dobija nov okvir dnevnika ni nov lokalni redni broj
// (D7); isti ID sa drugim digest-om je izričit neuspeh (D8).

package replication

import (
	"context"
	"errors"
	"fmt"

	"dlsm/internal/engine"
	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/replog"
)

// Failpoint-i pomoćne replike (CP2 §29.1). Tri replication.journal.* su u
// replog.Writer-u, gde je poznata i vrsta pojedinačnog zapisa.
const (
	fpAfterPrepareForce = "replication.replica.after-prepare-force.before-response"
	fpAfterCommitForce  = "replication.replica.after-commit-force.before-local-apply"
	fpAfterLocalApply   = "replication.replica.after-local-apply.before-applied-marker"
	fpAfterAppliedMark  = "replication.replica.after-applied-marker.before-response"
)

// hit je failpoint.Hit; testovi ga menjaju da bi videli redosled granica.
var hit = failpoint.Hit

// Kodovi odbijanja iz CP2 §26.2, napisani tačno kao u specifikaciji. Kad
// oblast B doda konstante u internal/protocol, ovde se koriste one.
const (
	CodeInvalidPartition       = "INVALID_PARTITION"
	CodeInvalidOperationID     = "INVALID_OPERATION_ID"
	CodeInvalidDigest          = "INVALID_DIGEST"
	CodeInvalidProtocolMessage = "INVALID_PROTOCOL_MESSAGE"
	CodeStaleEpoch             = "STALE_EPOCH"
	CodeFutureEpoch            = "FUTURE_EPOCH"
	CodeSequenceGap            = "SEQUENCE_GAP"
	CodeUnknownOldOperation    = "UNKNOWN_OLD_OPERATION"
	CodeMissingPrepare         = "MISSING_PREPARE"
	CodeOperationConflict      = "OPERATION_CONFLICT"
)

// Reject je odbijanje bez ikakve promene skladišta (CP2 §17.2). Code je
// kod iz CP2 §26.2. ProtocolFailure znači da particija posle ovog
// odbijanja ulazi u stanje protokolskog neuspeha (konflikt identiteta,
// CP2 §17.2); objavu tog stanja radi oblast D.
type Reject struct {
	Code            string
	Reason          string
	ProtocolFailure bool
}

func (e *Reject) Error() string { return "replication: " + e.Code + ": " + e.Reason }

func reject(code, format string, args ...any) *Reject {
	return &Reject{Code: code, Reason: fmt.Sprintf(format, args...)}
}

// Statusi uspešnog odgovora (CP2 §17.2, §18.1).
const (
	StatusPrepared         = "PREPARED"
	StatusCommitted        = "COMMITTED"
	StatusAlreadyPrepared  = "ALREADY_PREPARED"
	StatusAlreadyCommitted = "ALREADY_COMMITTED"
	StatusAlreadyApplied   = "ALREADY_APPLIED"
)

// Ack je odgovor pomoćne replike (CP2 §17.1 korak 6): status, ID i
// digest operacije, ID čvora, kraj dnevnika i indeksi posle obrade.
type Ack struct {
	Status string
	Progress
	OperationID protocol.OperationID
	Digest      protocol.Digest
}

// Progress je trajni napredak replike (CP2 §26.1 .../replication/progress).
// Primarna broji repliku u kvorumu primene samo po AppliedIndex (D6).
type Progress struct {
	NodeID        string
	LogEnd        int64 // pomeraj kraja dnevnika posle poslednjeg trajnog zapisa
	PreparedIndex uint64
	CommitIndex   uint64
	AppliedIndex  uint64
}

// Backup je stanje jedne pomoćne replike particije. Svaku metodu pozivalac
// zove pod mutex-om replikacije te particije (CP2 §20.2, oblast D); Backup
// nema sopstvenu bravu. Polja postavlja pokretanje čvora posle Reconcile.
type Backup struct {
	NodeID string
	// State je oporavljeno stanje dnevnika (Reconciliation.State); menja se
	// samo posle trajnog zapisa.
	State replog.State
	Log   *replog.Writer
	// Engine je mehanizam replike iste particije (engine.Config.Replica).
	Engine *engine.Engine
	// PartitionOf računa particiju ključa po PI §16.2 (internal/partition,
	// oblast A).
	PartitionOf func(key []byte) uint32
}

// PrepareRequest je sadržaj PREPARE poruke posle dekodiranja omotača.
type PrepareRequest struct {
	ID        protocol.OperationID
	Digest    protocol.Digest
	Kind      record.Kind
	Key       []byte
	Value     []byte // prazno za DELETE
	RequestID string
}

// CommitRequest je sadržaj COMMIT poruke; sadržaj mutacije je u trajnoj
// pripremi (CP2 §18).
type CommitRequest struct {
	ID     protocol.OperationID
	Digest protocol.Digest
}

// Progress vraća trenutni trajni napredak.
func (b *Backup) Progress() Progress {
	return Progress{
		NodeID:        b.NodeID,
		LogEnd:        b.Log.SizeBytes(),
		PreparedIndex: b.State.PreparedIndex,
		CommitIndex:   b.State.CommitIndex,
		AppliedIndex:  b.State.AppliedIndex,
	}
}

// Prepare je CP2 §17.1 koraci 2–6. currentEpoch je epoha particije iz
// potvrđene mape kojom pozivalac proverava pošiljaoca (korak 1). Greška
// *Reject ne menja ništa; druga greška je greška dnevnika: pisac je tada
// pokvaren i put upisa particije neuspešan (CP2 §29.2).
func (b *Backup) Prepare(ctx context.Context, req PrepareRequest, currentEpoch uint64) (Ack, error) {
	if err := b.checkID(req.ID, currentEpoch); err != nil {
		return Ack{}, err
	}
	// Korak 2: particija ključa i digest se računaju ponovo, nezavisno od
	// pošiljaoca.
	value := req.Value
	if req.Kind == record.KindDelete {
		if len(value) != 0 {
			return Ack{}, reject(CodeInvalidProtocolMessage, "DELETE with a value")
		}
		value = nil
	}
	if !record.ValidKey(req.Key) || len(value) > record.MaxValueLen || (req.Kind != record.KindPut && req.Kind != record.KindDelete) {
		return Ack{}, reject(CodeInvalidProtocolMessage, "invalid kind, key or value")
	}
	if p := b.PartitionOf(req.Key); p != req.ID.PartitionID {
		return Ack{}, reject(CodeInvalidPartition, "key belongs to partition %d, not %d", p, req.ID.PartitionID)
	}
	d, err := protocol.MutationDigest(req.ID, req.Kind, req.Key, value)
	if err != nil {
		return Ack{}, reject(CodeInvalidProtocolMessage, "%v", err)
	}

	// Korak 3: za poznat ID i sadržaj i poslati digest moraju se
	// poklopiti sa trajnim digest-om (CP2-REP-006, uključujući slučaj b).
	seq := req.ID.PartitionSequence
	switch {
	case seq <= b.State.PreparedIndex:
		op, ok := b.State.Lookup(req.ID)
		if !ok {
			return Ack{}, reject(CodeUnknownOldOperation, "%s not in the log", req.ID)
		}
		if op.Digest != req.Digest || op.Digest != d {
			return Ack{}, conflict(req.ID)
		}
		return b.ack(alreadyStatus(op.State), req.ID, req.Digest), nil
	case d != req.Digest:
		return Ack{}, reject(CodeInvalidDigest, "digest does not match the mutation")
	case seq > b.State.PreparedIndex+1:
		return Ack{}, reject(CodeSequenceGap, "%s, expected sequence %d", req.ID, b.State.PreparedIndex+1)
	}

	// Koraci 4–6. Ključ i vrednost se kopiraju: stanje ih drži do APPLIED,
	// a bafer zahteva pripada pozivaocu (CLAUDE.md §10-A18).
	ctx = failpoint.WithOperationID(ctx, req.ID)
	ctx = failpoint.WithRequestID(ctx, req.RequestID)
	rec := replog.Record{Type: replog.TypePrepare, OperationID: req.ID, Digest: req.Digest, Kind: req.Kind,
		Key: append([]byte(nil), req.Key...), Value: append([]byte(nil), value...), RequestID: req.RequestID}
	if err := b.append(ctx, rec); err != nil {
		return Ack{}, err
	}
	if err := hit(ctx, fpAfterPrepareForce); err != nil {
		return Ack{}, err
	}
	return b.ack(StatusPrepared, req.ID, req.Digest), nil
}

// Commit je CP2 §18.1 koraci 2–7. Uspešan odgovor dolazi tek posle trajnog
// APPLIED (korak 6), pa je AppliedIndex u odgovoru dokaz za kvorum
// primene. Greške kao za Prepare; greška mehanizma posle force-a COMMIT-a
// se ne poništava: COMMIT ostaje, a dovršava ga ponovljen COMMIT ili
// Reconcile posle restarta.
func (b *Backup) Commit(ctx context.Context, req CommitRequest, currentEpoch uint64) (Ack, error) {
	return b.CommitObserved(ctx, req, currentEpoch, nil)
}

// CommitObserved javlja prvu trajnu lokalnu primenu (CP2 §27.2), pre
// hook-a i APPLIED oznake. Pozivalac pod mutex-om samo uvećava brojač.
func (b *Backup) CommitObserved(ctx context.Context, req CommitRequest, currentEpoch uint64, onApplied func()) (Ack, error) {
	if err := b.checkID(req.ID, currentEpoch); err != nil {
		return Ack{}, err
	}
	seq := req.ID.PartitionSequence
	if seq > b.State.PreparedIndex {
		return Ack{}, reject(CodeMissingPrepare, "%s has no durable PREPARE", req.ID)
	}
	op, ok := b.State.Lookup(req.ID)
	if !ok {
		return Ack{}, reject(CodeUnknownOldOperation, "%s not in the log", req.ID)
	}
	if op.Digest != req.Digest {
		return Ack{}, conflict(req.ID)
	}
	if op.State == replog.OpApplied {
		return b.ack(StatusAlreadyApplied, req.ID, req.Digest), nil
	}

	// Korak 3: COMMIT odluke idu redom; trajan COMMIT se ne ponavlja.
	ctx = failpoint.WithOperationID(ctx, req.ID)
	if _, ok := failpoint.RequestID(ctx); !ok {
		ctx = failpoint.WithRequestID(ctx, op.RequestID)
	}
	if op.State == replog.OpPrepared {
		if seq != b.State.CommitIndex+1 {
			return Ack{}, reject(CodeSequenceGap, "%s, expected commit %d", req.ID, b.State.CommitIndex+1)
		}
		if err := b.append(ctx, replog.Record{Type: replog.TypeCommit, OperationID: req.ID, Digest: req.Digest}); err != nil {
			return Ack{}, err
		}
		if err := hit(ctx, fpAfterCommitForce); err != nil {
			return Ack{}, err
		}
	}
	// Korak 4 je Observe u append. Od sada se operacija nikad ne poništava.
	if seq != b.State.AppliedIndex+1 {
		// Reconcile ostavlja AppliedIndex == CommitIndex, a svaki COMMIT
		// primenjuje odmah; drugačije stanje je greška u kodu, ne poruka.
		return Ack{}, fmt.Errorf("replication: %s committed, but applied index is %d", req.ID, b.State.AppliedIndex)
	}

	// Korak 5: primena sa trajnim pripremljenim sadržajem.
	op, _ = b.State.Lookup(req.ID)
	res, err := b.Engine.ApplyCommitted(ctx, replicationOf(op), op.Kind, op.Key, op.Value)
	if res.Outcome == engine.ApplyApplied && onApplied != nil {
		onApplied()
	}
	if err != nil {
		return Ack{}, fmt.Errorf("replication: apply %s: %w", req.ID, err)
	}
	// ApplyAlreadyApplied je granica force mehanizma → oznaka posle ranije
	// greške: isti identitet, isti prvi lokalni redni broj (CP2 §12.2).
	if err := hit(ctx, fpAfterLocalApply); err != nil {
		return Ack{}, err
	}

	// Korak 6.
	marker := replog.Record{Type: replog.TypeApplied, OperationID: req.ID, Digest: req.Digest, LocalEngineSequence: res.MutationSequence}
	if err := b.append(ctx, marker); err != nil {
		return Ack{}, err
	}
	if err := hit(ctx, fpAfterAppliedMark); err != nil {
		return Ack{}, err
	}
	// Korak 7.
	return b.ack(StatusCommitted, req.ID, req.Digest), nil
}

// checkID je zajednički deo provera: opseg ID-ja, particija ove replike i
// epoha prema potvrđenoj mapi i dnevniku (CP2 §17.1 korak 1, §17.2).
func (b *Backup) checkID(id protocol.OperationID, currentEpoch uint64) error {
	if err := id.Validate(); err != nil {
		if errors.Is(err, protocol.ErrInvalidPartition) {
			return reject(CodeInvalidPartition, "%v", err)
		}
		return reject(CodeInvalidOperationID, "%v", err)
	}
	if id.PartitionID != b.State.PartitionID {
		return reject(CodeInvalidPartition, "operation for partition %d sent to %d", id.PartitionID, b.State.PartitionID)
	}
	switch {
	case id.Epoch < currentEpoch:
		return reject(CodeStaleEpoch, "epoch %d, current %d", id.Epoch, currentEpoch)
	case id.Epoch > currentEpoch:
		return reject(CodeFutureEpoch, "epoch %d, current %d", id.Epoch, currentEpoch)
	case id.Epoch != b.State.Epoch:
		// U CP2 epoha dnevnika je epoha mape; razlika je promena epohe (CP3).
		return reject(CodeStaleEpoch, "epoch %d, replication log epoch %d", id.Epoch, b.State.Epoch)
	}
	return nil
}

// append dopisuje jedan zapis sa force-om i tek tada menja stanje u
// memoriji (CP2 §16.1).
func (b *Backup) append(ctx context.Context, r replog.Record) error {
	if err := b.Log.Append(ctx, r); err != nil {
		return fmt.Errorf("replication: %s %s: %w", r.Type, r.OperationID, err)
	}
	return b.State.Observe(r)
}

func (b *Backup) ack(status string, id protocol.OperationID, d protocol.Digest) Ack {
	return Ack{Status: status, Progress: b.Progress(), OperationID: id, Digest: d}
}

func conflict(id protocol.OperationID) *Reject {
	return &Reject{Code: CodeOperationConflict, Reason: id.String() + " already has another digest", ProtocolFailure: true}
}

func alreadyStatus(s replog.OpState) string {
	switch s {
	case replog.OpCommitted:
		return StatusAlreadyCommitted
	case replog.OpApplied:
		return StatusAlreadyApplied
	}
	return StatusAlreadyPrepared
}
