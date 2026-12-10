// Vlasnik: Paja (oblast C).
//
// recover.go je unakrsna provera replikacionog dnevnika i CP1 mehanizma
// jedne replike particije pri pokretanju čvora (CP2 §13 koraci 7 i 8).
// Poziva je pokretanje čvora (oblast A) posle oporavka dnevnika (korak 5,
// replog.Scan + TruncateTail + OpenWriter) i oporavka mehanizma (korak 6,
// engine.Recover), a pre objave radnog pogleda.
//
// Pravila (DESIGN.md, „Pamćenje identiteta operacije u mehanizmu“):
//
//   - mehanizam ne sme imati operaciju koju dnevnik nije COMMIT-ovao, niti
//     sme da mu nedostaje operacija koju dnevnik vodi kao APPLIED →
//     PARTITION_DATA_MISMATCH;
//   - COMMIT bez APPLIED čiji su ID i digest poslednja operacija mehanizma
//     već je primenjen pre pada: dopisuje se samo APPLIED sa lokalnim
//     rednim brojem te primene (CP2 §13.1: dovršava se samo kad identitet
//     u mehanizmu čini radnju idempotentnom);
//   - ostale COMMIT-ovane operacije se primenjuju kroz ApplyCommitted, pa
//     APPLIED (isti redosled kao CP2 §18.1 koraci 5 i 6);
//   - usamljen PREPARE se ne razrešava: particija ostaje RECOVERY_REQUIRED
//     (UNRESOLVED_PREPARE, CP2 §13.1); CP3 definiše razrešavanje.

package replication

import (
	"context"
	"errors"
	"fmt"

	"dlsm/internal/engine"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/replog"
)

// ErrDataMismatch: dnevnik i mehanizam opisuju različite operacije →
// 500 PARTITION_DATA_MISMATCH (CP2 §26.2). Ništa se ne popravlja.
var ErrDataMismatch = errors.New("replication: replication log and engine disagree")

// ErrIdentityUnknown: postoji COMMIT bez APPLIED, a mehanizam ne zna svoju
// poslednju operaciju (engine.ErrIdentityUnknown), pa dovršavanje ne bi
// bilo idempotentno → particija RECOVERY_REQUIRED, bez upisa.
var ErrIdentityUnknown = errors.New("replication: engine identity unknown, committed operation not completed")

// errLogNotValid: Reconcile prima samo dnevnik koji je skeniran kao VALID,
// posle odsecanja nepotpunog kraja; oštećen dnevnik zaustavlja particiju
// pre ovog koraka.
var errLogNotValid = errors.New("replication: reconcile needs a VALID scanned log")

// Reconciliation je ishod unakrsne provere jedne particije.
type Reconciliation struct {
	// State je stanje dnevnika posle dovršavanja: AppliedIndex == CommitIndex.
	State replog.State
	// MarkersCompleted broji APPLIED oznake dopisane za operacije koje je
	// mehanizam već imao (granica force mehanizma → oznaka). U CP2 najviše 1.
	MarkersCompleted int
	// OperationsApplied broji COMMIT-ovane operacije primenjene sada.
	OperationsApplied int
	// Unresolved su pripremljene operacije bez COMMIT-a. Ako ih ima,
	// particija ostaje RECOVERY_REQUIRED (Ready == false).
	Unresolved []protocol.OperationID
	Ready      bool
}

// Reconcile radi korake 7 i 8 za jednu repliku. scan je rezultat
// replog.Scan za dnevnik ove particije (VALID, posle odsecanja), w je
// pisac otvoren nad istim fajlom (replog.OpenWriter), eng je oporavljen
// mehanizam replike iste particije. Proveru zaglavlja dnevnika (particija,
// nodeId, digest konfiguracije) radi onaj ko ga otvara.
//
// Greška ErrDataMismatch ili ErrIdentityUnknown znači da ništa nije
// upisano; greška pisca ili mehanizma znači da je particija FAILED (pisac
// je posle greške pokvaren, CP2 §29.2). Ponovljen poziv posle pada je
// bezbedan: svaki korak je idempotentan (I6).
func Reconcile(ctx context.Context, scan replog.ScanResult, w *replog.Writer, eng *engine.Engine) (Reconciliation, error) {
	if scan.Status != replog.StatusValid {
		return Reconciliation{}, errLogNotValid
	}
	s := scan.State
	out := Reconciliation{State: s}

	last, lastSeq, has, err := eng.LastApplied()
	known := !errors.Is(err, engine.ErrIdentityUnknown)
	if err != nil && known {
		return out, err
	}
	if known {
		if err := checkEngineAgainstLog(&s, last, lastSeq, has); err != nil {
			return out, err
		}
	}
	if s.AppliedIndex < s.CommitIndex && !known {
		return out, ErrIdentityUnknown
	}

	for s.AppliedIndex < s.CommitIndex {
		op := s.Ops[s.AppliedIndex] // operacija AppliedIndex+1
		var mutationSequence int64
		if has && op.ID == operationID(last) {
			// Već primenjena pre pada; checkEngineAgainstLog je potvrdio digest.
			mutationSequence = lastSeq
			out.MarkersCompleted++
		} else {
			res, err := eng.ApplyCommitted(ctx, replicationOf(op), op.Kind, op.Key, op.Value)
			if err != nil {
				return out, fmt.Errorf("replication: apply %s: %w", op.ID, err)
			}
			if res.Outcome != engine.ApplyApplied {
				// Mehanizam je već imao operaciju koju provera nije videla.
				return out, fmt.Errorf("%w: %s %s", ErrDataMismatch, op.ID, res.Outcome)
			}
			mutationSequence = res.MutationSequence
			out.OperationsApplied++
		}
		marker := replog.Record{Type: replog.TypeApplied, OperationID: op.ID, Digest: op.Digest, LocalEngineSequence: mutationSequence}
		if err := w.Append(ctx, marker); err != nil {
			return out, fmt.Errorf("replication: APPLIED %s: %w", op.ID, err)
		}
		if err := s.Observe(marker); err != nil {
			return out, err
		}
		out.State = s
	}

	out.State = s
	out.Unresolved = s.Unresolved()
	out.Ready = len(out.Unresolved) == 0
	return out, nil
}

// checkEngineAgainstLog proverava poslednju operaciju mehanizma L prema
// dnevniku pre bilo kakvog upisa. Dozvoljeno je tačno jedno od:
// mehanizam nema operaciju i dnevnik nema APPLIED; L je poslednja APPLIED
// operacija (isti digest i lokalni redni broj); L je prva COMMIT-ovana bez
// APPLIED (isti digest).
func checkEngineAgainstLog(s *replog.State, last record.Replication, lastSeq int64, has bool) error {
	if !has {
		if s.AppliedIndex > 0 {
			return fmt.Errorf("%w: log has %d applied operations, engine none", ErrDataMismatch, s.AppliedIndex)
		}
		return nil
	}
	id := operationID(last)
	op, inLog := s.Lookup(id)
	switch {
	case !inLog || op.State == replog.OpPrepared:
		return fmt.Errorf("%w: engine holds %s, which the log did not commit", ErrDataMismatch, id)
	case op.Digest != protocol.Digest(last.Digest):
		return fmt.Errorf("%w: %s digest differs between engine and log", ErrDataMismatch, id)
	case id.PartitionSequence < s.AppliedIndex:
		return fmt.Errorf("%w: engine stops at %s, log applied through %d", ErrDataMismatch, id, s.AppliedIndex)
	case id.PartitionSequence == s.AppliedIndex && op.LocalEngineSequence != lastSeq:
		return fmt.Errorf("%w: %s local sequence %d in engine, %d in log", ErrDataMismatch, id, lastSeq, op.LocalEngineSequence)
	case id.PartitionSequence > s.AppliedIndex+1:
		return fmt.Errorf("%w: engine holds %s, log applied only through %d", ErrDataMismatch, id, s.AppliedIndex)
	}
	return nil
}

func operationID(r record.Replication) protocol.OperationID {
	return protocol.OperationID{PartitionID: r.PartitionID, Epoch: r.Epoch, PartitionSequence: r.PartitionSequence}
}

func replicationOf(op replog.Operation) record.Replication {
	return record.Replication{
		PartitionID:       op.ID.PartitionID,
		Epoch:             op.ID.Epoch,
		PartitionSequence: op.ID.PartitionSequence,
		Digest:            op.Digest,
	}
}
