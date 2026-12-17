package dscan

import (
	"context"
	"errors"
	"fmt"

	"dlsm/internal/engine"
	"dlsm/internal/record"
)

// ErrWrongPartition znači da se ključ zahteva ne hešira u ovu particiju
// (CP2 §23.2 korak 1); pozivalac vraća INVALID_PARTITION. Ništa nije čekano
// ni čitano.
var ErrWrongPartition = errors.New("dscan: key does not belong to this partition")

// Getter je CP1 mehanizam particije za tačkasto čitanje; *engine.Engine ga
// zadovoljava (polje Replica.Getter).
type Getter interface {
	GetObserved(ctx context.Context, key []byte) (engine.Observation, error)
}

// GetRequest je tačkasto čitanje posle provere omotača, uloge, dodele,
// epohe i revizije (CP2 §23.2 korak 1, u pozivaocu).
type GetRequest struct {
	Epoch            uint64
	MetadataRevision uint64
	Key              []byte
}

// GetResult je odgovor primarne replike (CP2 §23.2 korak 4): vrednost ili
// odsustvo uz dokaze nadležnosti i napretka. ObservedMutationSequence je
// najviši lokalni redni broj primenjen u pogledu iz kog je čitano.
type GetResult struct {
	PartitionID              uint32
	Epoch                    uint64
	MetadataRevision         uint64
	CapturedCommitIndex      uint64
	CapturedAppliedIndex     uint64
	Key                      []byte
	Found                    bool
	Value                    []byte // nil kad Found == false; prazna vrednost je Found == true i len 0
	ObservedMutationSequence int64
}

// Get izvršava CP2 §23.2 korake 2–4: proveri ključ i njegovu particiju,
// preuzme par indeksa na barijeri, pod barijerom pročita iz jednog CP1
// pogleda i vrati vrednost ili odsustvo sa parom i rednim brojem opažanja.
// Barijera se drži do kraja čitanja iz istog razloga kao u Subscan.
//
// Greške: ErrInvalidRequest, ErrWrongPartition (ništa čekano ni čitano),
// *BarrierError oko greške barijere (rok), greška mehanizma neizmenjena.
func (r Replica) Get(ctx context.Context, req GetRequest) (*GetResult, error) {
	if r.PartitionID >= PartitionCount || req.Epoch == 0 || req.MetadataRevision == 0 || !record.ValidKey(req.Key) {
		return nil, ErrInvalidRequest
	}
	if p := r.PartitionOf(req.Key); p != r.PartitionID {
		return nil, fmt.Errorf("%w: key hashes to partition %d, replica is %d", ErrWrongPartition, p, r.PartitionID)
	}
	captured, release, err := r.Barrier.Capture(ctx)
	if err != nil {
		return nil, &BarrierError{Err: err}
	}
	defer release()
	if captured.CommitIndex != captured.AppliedIndex {
		return nil, fmt.Errorf("%w: commitIndex %d != appliedIndex %d", errUnequalPair, captured.CommitIndex, captured.AppliedIndex)
	}
	obs, err := r.Getter.GetObserved(ctx, req.Key)
	if err != nil {
		return nil, err
	}
	res := &GetResult{
		PartitionID:              r.PartitionID,
		Epoch:                    req.Epoch,
		MetadataRevision:         req.MetadataRevision,
		CapturedCommitIndex:      captured.CommitIndex,
		CapturedAppliedIndex:     captured.AppliedIndex,
		Key:                      append([]byte(nil), req.Key...),
		Found:                    obs.Found,
		ObservedMutationSequence: obs.ObservedThrough,
	}
	if obs.Found {
		res.Value = append(make([]byte, 0, len(obs.Value)), obs.Value...)
	}
	return res, nil
}
