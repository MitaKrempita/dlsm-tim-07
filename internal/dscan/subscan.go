package dscan

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// PartitionCount je broj logičkih particija (PI §16.2).
const PartitionCount = 16

// MaxLimit je najveći javni limit skeniranja (PI §18.1); podskeniranje
// nosi ceo javni limit, pa važi ista granica.
const MaxLimit = 1000

// ErrInvalidRequest znači da zahtev za podskeniranje nema ispravne granice,
// limit ili identitet particije; pozivalac ga preslikava u INVALID_REQUEST
// (CP2 §26.2). Ništa nije čekano ni čitano.
var ErrInvalidRequest = errors.New("dscan: invalid subscan request")

// DataMismatchError znači da se ključ pročitan iz mehanizma ove particije
// hešira u drugu particiju (CP2 §24.1 korak 5). Rezultat se odbacuje ceo;
// pozivalac vraća PARTITION_DATA_MISMATCH, nikad delimične stavke.
type DataMismatchError struct {
	Key       []byte
	Partition uint32 // particija kojoj mehanizam pripada
	HashedTo  uint32 // particija u koju se ključ hešira
}

func (e *DataMismatchError) Error() string {
	return fmt.Sprintf("dscan: key %q of partition %d hashes to partition %d", e.Key, e.Partition, e.HashedTo)
}

// Captured je par indeksa preuzet na barijeri čitanja (CP2 §24.1 korak 2);
// uvek CommitIndex == AppliedIndex.
type Captured struct {
	CommitIndex  uint64
	AppliedIndex uint64
}

// Barrier je barijera čitanja jedne particije (CP2 §23.2 korak 2, §24.1
// koraci 2–3; `internal/replication`, oblast D).
type Barrier interface {
	// Capture čeka u okviru ctx da važi appliedIndex == commitIndex i vraća
	// upravo taj par. Dok release nije pozvan nijedna kasnija primena
	// mutacije ne menja mehanizam, pa pogled mehanizma uzet pre release
	// odgovara vraćenom paru. Istek roka pre izjednačenja vraća grešku
	// ctx-a (pozivalac: PARTITION_NOT_APPLIED ili DEADLINE_EXCEEDED).
	Capture(ctx context.Context) (c Captured, release func(), err error)
}

// Source je CP1 mehanizam particije; *engine.Engine ga zadovoljava. Scan
// drži jedan pogled kroz ceo poziv (§12, §13.1), pa je životni vek
// snapshot-a tačno trajanje poziva.
type Source interface {
	Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error
}

// BarrierError omotava grešku barijere čitanja (rok istekao pre nego što je
// appliedIndex dostigao commitIndex); Handle je preslikava u
// PARTITION_NOT_APPLIED (CP2 §23.2 korak 2), za razliku od roka koji istekne
// u mehanizmu (DEADLINE_EXCEEDED). Unwrap daje grešku ctx-a.
type BarrierError struct{ Err error }

// errUnequalPair znači da je barijera vratila par koji nije jednak; to je
// greška oblasti D, ne stanje koje čitanje sme da tumači.
var errUnequalPair = errors.New("dscan: barrier returned an unequal index pair")

func (e *BarrierError) Error() string { return "dscan: read barrier: " + e.Err.Error() }
func (e *BarrierError) Unwrap() error { return e.Err }

// Replica je primarna replika jedne particije sa svime što čitanja trebaju
// (CP2 §23, §24). Polja postavlja pokretanje čvora; Source i Getter su isti
// *engine.Engine particije.
type Replica struct {
	PartitionID uint32
	Source      Source
	Getter      Getter
	Barrier     Barrier
	// PartitionOf računa particiju ključa po PI §16.2 (`partition.Of`,
	// oblast A).
	PartitionOf func(key []byte) uint32
	// Received broji `partitionSubscansReceived` čvora (CP2 §27.2: po
	// logičkom zahtevu particije koji primarna primi, lokalnom ili
	// prosleđenom; `*stats.ClusterCounters`, oblast B). Nil ne broji.
	Received ReceivedCounter
}

// ReceivedCounter je deo brojača čvora koji primarna uvećava.
type ReceivedCounter interface{ PartitionSubscanReceived() }

// Request je zahtev za podskeniranje posle provere omotača, uloge, dodele,
// epohe i revizije (CP2 §24.1 korak 1, u pozivaocu). Epoch i
// MetadataRevision se vraćaju u rezultatu i ulaze u digest.
type Request struct {
	Epoch            uint64
	MetadataRevision uint64
	Start, End       []byte
	Limit            int
}

// Item je jedna živa stavka; Key i Value su kopije.
type Item struct {
	Key   []byte
	Value []byte
}

// Result je jedno potpuno lokalno podskeniranje (CP2 §24.1 korak 6).
// Complete je uvek true: nepotpun rezultat se ne vraća, nego greška.
type Result struct {
	PartitionID          uint32
	Epoch                uint64
	MetadataRevision     uint64
	CapturedCommitIndex  uint64
	CapturedAppliedIndex uint64
	Start, End           []byte
	Limit                int
	Items                []Item
	Complete             bool
	Digest               protocol.Digest
}

// Subscan izvršava CP2 §24.1 korake 2–6 nad ovom primarnom replikom:
// proveri granice i limit, preuzme par indeksa na barijeri, pod barijerom
// skenira [start,end) do limit živih stavki iz jednog CP1 pogleda, proveri
// da se svaki ključ hešira u ovu particiju i izračuna digest (CP2 §24.2).
//
// Barijera se drži do kraja skeniranja, jer je u CP1 osnovi životni vek
// pogleda tačno trajanje Scan poziva (§13.1): mutacija koja bi se primenila
// između preuzimanja para i uzimanja pogleda napravila bi rezultat čiji
// indeksi ne odgovaraju sadržaju.
//
// Greške: ErrInvalidRequest (ništa čekano ni čitano), *BarrierError oko
// greške barijere (rok), greška mehanizma neizmenjena (*engine.NotReadyError,
// *engine.StorageIOError, ctx) i *DataMismatchError. Uz grešku nema stavki.
func (r Replica) Subscan(ctx context.Context, req Request) (*Result, error) {
	if r.PartitionID >= PartitionCount || req.Epoch == 0 || req.MetadataRevision == 0 ||
		!record.ValidKey(req.Start) || !record.ValidKey(req.End) ||
		bytes.Compare(req.Start, req.End) >= 0 || req.Limit < 1 || req.Limit > MaxLimit {
		return nil, ErrInvalidRequest
	}
	captured, release, err := r.Barrier.Capture(ctx)
	if err != nil {
		return nil, &BarrierError{Err: err}
	}
	defer release()
	if captured.CommitIndex != captured.AppliedIndex {
		return nil, fmt.Errorf("%w: commitIndex %d != appliedIndex %d", errUnequalPair, captured.CommitIndex, captured.AppliedIndex)
	}

	items := make([]Item, 0)
	var mismatch *DataMismatchError
	err = r.Source.Scan(ctx, req.Start, req.End, req.Limit, func(key, value []byte) {
		if p := r.PartitionOf(key); p != r.PartitionID && mismatch == nil {
			mismatch = &DataMismatchError{Key: append([]byte(nil), key...), Partition: r.PartitionID, HashedTo: p}
		}
		items = append(items, Item{
			Key:   append(make([]byte, 0, len(key)), key...),
			Value: append(make([]byte, 0, len(value)), value...),
		})
	})
	if err != nil {
		return nil, err
	}
	if mismatch != nil {
		return nil, mismatch
	}
	res := &Result{
		PartitionID:          r.PartitionID,
		Epoch:                req.Epoch,
		MetadataRevision:     req.MetadataRevision,
		CapturedCommitIndex:  captured.CommitIndex,
		CapturedAppliedIndex: captured.AppliedIndex,
		Start:                append([]byte(nil), req.Start...),
		End:                  append([]byte(nil), req.End...),
		Limit:                req.Limit,
		Items:                items,
		Complete:             true,
	}
	res.Digest, err = SubscanDigest(res)
	if err != nil {
		return nil, err
	}
	return res, nil
}
