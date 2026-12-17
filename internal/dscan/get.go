package dscan

import (
	"context"
	"encoding/base64"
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
// zadovoljava.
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
// greška barijere (rok), greška mehanizma neizmenjena.
func (r Replica) Get(ctx context.Context, g Getter, req GetRequest) (*GetResult, error) {
	if r.PartitionID >= PartitionCount || req.Epoch == 0 || req.MetadataRevision == 0 || !record.ValidKey(req.Key) {
		return nil, ErrInvalidRequest
	}
	if p := r.PartitionOf(req.Key); p != r.PartitionID {
		return nil, fmt.Errorf("%w: key hashes to partition %d, replica is %d", ErrWrongPartition, p, r.PartitionID)
	}
	captured, release, err := r.Barrier.Capture(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if captured.CommitIndex != captured.AppliedIndex {
		return nil, fmt.Errorf("dscan: barrier returned commitIndex %d != appliedIndex %d", captured.CommitIndex, captured.AppliedIndex)
	}
	obs, err := g.GetObserved(ctx, req.Key)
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

// GetPayload je JSON sadržaj odgovora na GET /internal/v1/partitions/{p}/kv/{key}
// iza omotača PI §19. Kad found je false, value je prazan string i ne znači
// ništa; prazna vrednost je found true sa value "".
type GetPayload struct {
	PartitionID              uint32 `json:"partitionId"`
	Epoch                    uint64 `json:"epoch"`
	MetadataRevision         uint64 `json:"metadataRevision"`
	CapturedCommitIndex      uint64 `json:"capturedCommitIndex"`
	CapturedAppliedIndex     uint64 `json:"capturedAppliedIndex"`
	Key                      string `json:"key"`
	Found                    bool   `json:"found"`
	Value                    string `json:"value"`
	ObservedMutationSequence int64  `json:"observedMutationSequence"`
}

// Encode kodira rezultat za žicu.
func (res *GetResult) Encode() GetPayload {
	p := GetPayload{
		PartitionID:              res.PartitionID,
		Epoch:                    res.Epoch,
		MetadataRevision:         res.MetadataRevision,
		CapturedCommitIndex:      res.CapturedCommitIndex,
		CapturedAppliedIndex:     res.CapturedAppliedIndex,
		Key:                      string(res.Key),
		Found:                    res.Found,
		ObservedMutationSequence: res.ObservedMutationSequence,
	}
	if res.Found {
		p.Value = base64.StdEncoding.EncodeToString(res.Value)
	}
	return p
}

// DecodeGet proverava sadržaj sa žice: ispravan ključ, par indeksa jednak,
// epoha i revizija pozitivne, strog Base64 kad found, prazan value kad nije.
// Očekivanu particiju, epohu, reviziju i ključ proverava ulazni čvor.
func DecodeGet(p GetPayload) (*GetResult, error) {
	key := []byte(p.Key)
	switch {
	case !record.ValidKey(key):
		return nil, fmt.Errorf("%w: invalid key", ErrInvalidPayload)
	case p.PartitionID >= PartitionCount, p.Epoch == 0, p.MetadataRevision == 0:
		return nil, fmt.Errorf("%w: partition, epoch or revision", ErrInvalidPayload)
	case p.CapturedCommitIndex != p.CapturedAppliedIndex:
		return nil, fmt.Errorf("%w: commitIndex %d != appliedIndex %d", ErrInvalidPayload, p.CapturedCommitIndex, p.CapturedAppliedIndex)
	case p.ObservedMutationSequence < 0:
		return nil, fmt.Errorf("%w: negative observation sequence", ErrInvalidPayload)
	case !p.Found && p.Value != "":
		return nil, fmt.Errorf("%w: value without found", ErrInvalidPayload)
	}
	res := &GetResult{
		PartitionID: p.PartitionID, Epoch: p.Epoch, MetadataRevision: p.MetadataRevision,
		CapturedCommitIndex: p.CapturedCommitIndex, CapturedAppliedIndex: p.CapturedAppliedIndex,
		Key: key, Found: p.Found, ObservedMutationSequence: p.ObservedMutationSequence,
	}
	if p.Found {
		for i := 0; i < len(p.Value); i++ {
			if p.Value[i] == '\r' || p.Value[i] == '\n' {
				return nil, fmt.Errorf("%w: value has a line break", ErrInvalidPayload)
			}
		}
		v, err := base64.StdEncoding.Strict().DecodeString(p.Value)
		if err != nil {
			return nil, fmt.Errorf("%w: value is not Base64", ErrInvalidPayload)
		}
		if len(v) > record.MaxValueLen {
			return nil, fmt.Errorf("%w: value of %d bytes", ErrInvalidPayload, len(v))
		}
		res.Value = v
	}
	return res, nil
}
