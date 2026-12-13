package dscan

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// SubscanDigestVersion je verzija kanonskog ulaza za digest podskeniranja
// (CP2 §24.2, formatVersion).
const SubscanDigestVersion byte = 0x01

// ErrInvalidResult znači da rezultat nema kanonski oblik: nepotpun, epoha
// ili revizija 0, limit van 1..1000, neispravan ključ, prevelika vrednost,
// ili CommitIndex != AppliedIndex.
var ErrInvalidResult = errors.New("dscan: subscan result has no canonical form")

// CanonicalSubscan vraća tačne bajtove CP2 §24.2 nad kojima se računa digest
// rezultata podskeniranja; svi celi brojevi su big-endian:
//
//	formatVersion:u8 = 0x01
//	partitionId:u32
//	epoch:u64 (> 0)
//	metadataRevision:u64 (> 0)
//	capturedCommitIndex:u64
//	capturedAppliedIndex:u64
//	startLength:u32, startBytes
//	endLength:u32, endBytes
//	requestedLimit:u32 (> 0)
//	complete:u8 = 0x01
//	itemCount:u32
//	za svaku stavku redom: keyLength:u32, keyBytes, valueLength:u32, valueBytes
//
// JSON i Base64 tekst, ID-jevi poruke i zahteva, ID-jevi čvorova i vreme
// nisu ulaz. Rezultat sa Complete == false nema kanonski oblik: nepotpun
// podrezultat se ne prenosi kao rezultat, nego kao greška (CP2 §24.1).
func CanonicalSubscan(res *Result) ([]byte, error) {
	switch {
	case res == nil:
		return nil, fmt.Errorf("%w: nil", ErrInvalidResult)
	case !res.Complete:
		return nil, fmt.Errorf("%w: complete is false", ErrInvalidResult)
	case res.PartitionID >= PartitionCount:
		return nil, fmt.Errorf("%w: partitionId %d", ErrInvalidResult, res.PartitionID)
	case res.Epoch == 0:
		return nil, fmt.Errorf("%w: epoch is zero", ErrInvalidResult)
	case res.MetadataRevision == 0:
		return nil, fmt.Errorf("%w: metadataRevision is zero", ErrInvalidResult)
	case res.CapturedCommitIndex != res.CapturedAppliedIndex:
		return nil, fmt.Errorf("%w: commitIndex %d != appliedIndex %d", ErrInvalidResult, res.CapturedCommitIndex, res.CapturedAppliedIndex)
	case !record.ValidKey(res.Start), !record.ValidKey(res.End):
		return nil, fmt.Errorf("%w: invalid bound", ErrInvalidResult)
	case res.Limit < 1 || res.Limit > MaxLimit:
		return nil, fmt.Errorf("%w: limit %d", ErrInvalidResult, res.Limit)
	case len(res.Items) > res.Limit:
		return nil, fmt.Errorf("%w: %d items over limit %d", ErrInvalidResult, len(res.Items), res.Limit)
	}
	n := 1 + 4 + 8 + 8 + 8 + 8 + 4 + len(res.Start) + 4 + len(res.End) + 4 + 1 + 4
	for _, it := range res.Items {
		n += 4 + len(it.Key) + 4 + len(it.Value)
	}
	b := make([]byte, 0, n)
	b = append(b, SubscanDigestVersion)
	b = binary.BigEndian.AppendUint32(b, res.PartitionID)
	b = binary.BigEndian.AppendUint64(b, res.Epoch)
	b = binary.BigEndian.AppendUint64(b, res.MetadataRevision)
	b = binary.BigEndian.AppendUint64(b, res.CapturedCommitIndex)
	b = binary.BigEndian.AppendUint64(b, res.CapturedAppliedIndex)
	b = binary.BigEndian.AppendUint32(b, uint32(len(res.Start)))
	b = append(b, res.Start...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(res.End)))
	b = append(b, res.End...)
	b = binary.BigEndian.AppendUint32(b, uint32(res.Limit))
	b = append(b, 0x01)
	b = binary.BigEndian.AppendUint32(b, uint32(len(res.Items)))
	for i, it := range res.Items {
		if !record.ValidKey(it.Key) {
			return nil, fmt.Errorf("%w: item %d has an invalid key", ErrInvalidResult, i)
		}
		if len(it.Value) > record.MaxValueLen || len(it.Value) > math.MaxUint32 {
			return nil, fmt.Errorf("%w: item %d value of %d bytes", ErrInvalidResult, i, len(it.Value))
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(it.Key)))
		b = append(b, it.Key...)
		b = binary.BigEndian.AppendUint32(b, uint32(len(it.Value)))
		b = append(b, it.Value...)
	}
	return b, nil
}

// SubscanDigest je SHA-256 nad CanonicalSubscan(res) (CP2 §24.2).
func SubscanDigest(res *Result) (protocol.Digest, error) {
	b, err := CanonicalSubscan(res)
	if err != nil {
		return protocol.Digest{}, err
	}
	return protocol.Digest(sha256.Sum256(b)), nil
}
