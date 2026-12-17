package dscan

import (
	"bytes"
	"errors"
	"fmt"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// ErrInvalidPayload znači da primljeni sadržaj nije jedno potpuno i
// samousaglašeno podskeniranje (CP2 §25.1 korak 6, deo bez očekivanja
// koordinatora): nepotpun, broj ne odgovara stavkama, loš ključ, ključ van
// granica, neuređen ili dupliran, prevelika vrednost, ili digest koji se ne
// poklapa sa ponovo izračunatim. Koordinator ga preslikava u kategoriju
// neuspeha particije; stavke se ne koriste.
var ErrInvalidPayload = errors.New("dscan: invalid subscan payload")

// Wire vraća polja podskeniranja za `protocol.Response` (oblast B):
// identitet particije, epoha i revizija idu u omotač, ovde je sadržaj CP2
// §24. `items` je uvek niz, nikad null (CLAUDE.md §10-I4); `protocol.Value`
// se na žici kodira kao strog Base64 sa dopunom.
func (res *Result) Wire() *protocol.ScanResult {
	items := make([]protocol.ScanItem, 0, len(res.Items))
	for _, it := range res.Items {
		items = append(items, protocol.ScanItem{Key: string(it.Key), Value: protocol.Value(append([]byte{}, it.Value...))})
	}
	return &protocol.ScanResult{
		CapturedCommitIndex:  res.CapturedCommitIndex,
		CapturedAppliedIndex: res.CapturedAppliedIndex,
		Start:                string(res.Start),
		End:                  string(res.End),
		Limit:                res.Limit,
		Count:                len(res.Items),
		Complete:             res.Complete,
		Items:                items,
		ResultDigest:         res.Digest.String(),
	}
}

// Decode proverava sadržaj uspešnog odgovora na PARTITION_SCAN i vraća
// rezultat sa kopijama bajtova. Omotač (`res.PartitionID`, `Epoch`,
// `MetadataRevision`) daje identitet rezultata; `protocol.Value` je već
// dekodiran strogo, bez preloma reda (`protocol.Value.UnmarshalJSON`).
// Proverava sve što se vidi iz samog sadržaja: complete, count, ispravnost i
// granice ključeva, strog rastući redosled (time i jedinstvenost), dužinu
// vrednosti, limit i digest ponovo izračunat nad dekodiranim bajtovima.
// Očekivanu particiju, primarnu, epohu, reviziju, granice, limit i heš
// svakog ključa proverava koordinator, koji zna šta je tražio.
func Decode(res protocol.Response) (*Result, error) {
	p := res.ScanResult
	if p == nil {
		return nil, fmt.Errorf("%w: no scan result", ErrInvalidPayload)
	}
	if !p.Complete {
		return nil, fmt.Errorf("%w: complete is false", ErrInvalidPayload)
	}
	if p.Items == nil || p.Count != len(p.Items) {
		return nil, fmt.Errorf("%w: count %d but %d items", ErrInvalidPayload, p.Count, len(p.Items))
	}
	out := &Result{
		PartitionID:          res.PartitionID,
		Epoch:                res.Epoch,
		MetadataRevision:     res.MetadataRevision,
		CapturedCommitIndex:  p.CapturedCommitIndex,
		CapturedAppliedIndex: p.CapturedAppliedIndex,
		Start:                []byte(p.Start),
		End:                  []byte(p.End),
		Limit:                p.Limit,
		Items:                make([]Item, 0, len(p.Items)),
		Complete:             true,
	}
	var prev []byte
	for i, it := range p.Items {
		key := []byte(it.Key)
		if !record.ValidKey(key) {
			return nil, fmt.Errorf("%w: item %d has an invalid key", ErrInvalidPayload, i)
		}
		if bytes.Compare(key, out.Start) < 0 || bytes.Compare(key, out.End) >= 0 {
			return nil, fmt.Errorf("%w: item %d outside [start,end)", ErrInvalidPayload, i)
		}
		if prev != nil && bytes.Compare(prev, key) >= 0 {
			return nil, fmt.Errorf("%w: item %d not strictly after the previous key", ErrInvalidPayload, i)
		}
		prev = key
		if it.Value == nil {
			return nil, fmt.Errorf("%w: item %d has no value", ErrInvalidPayload, i)
		}
		if len(it.Value) > record.MaxValueLen {
			return nil, fmt.Errorf("%w: item %d value of %d bytes", ErrInvalidPayload, i, len(it.Value))
		}
		out.Items = append(out.Items, Item{Key: key, Value: append([]byte{}, it.Value...)})
	}
	want, err := SubscanDigest(out)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	got, err := protocol.ParseDigest(p.ResultDigest)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	if got != want {
		return nil, fmt.Errorf("%w: resultDigest does not match the items", ErrInvalidPayload)
	}
	out.Digest = want
	return out, nil
}
