package dscan

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// Payload je JSON sadržaj odgovora na POST /internal/v1/partitions/{p}/scan
// iza zajedničkog omotača (PI §19; omotač i transport su oblast B). Imena
// polja su CP2 §14.1 i §24.2; `items` je uvek niz, nikad null (CLAUDE.md
// §10-I4), a `value` je standardni Base64 sa dopunom kao na javnom portu.
type Payload struct {
	PartitionID          uint32        `json:"partitionId"`
	Epoch                uint64        `json:"epoch"`
	MetadataRevision     uint64        `json:"metadataRevision"`
	CapturedCommitIndex  uint64        `json:"capturedCommitIndex"`
	CapturedAppliedIndex uint64        `json:"capturedAppliedIndex"`
	Start                string        `json:"start"`
	End                  string        `json:"end"`
	Limit                int           `json:"limit"`
	Count                int           `json:"count"`
	Complete             bool          `json:"complete"`
	Items                []PayloadItem `json:"items"`
	ResultDigest         string        `json:"resultDigest"`
}

// PayloadItem je jedna stavka na žici.
type PayloadItem struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// ErrInvalidPayload znači da primljeni sadržaj nije jedno potpuno i
// samousaglašeno podskeniranje (CP2 §25.1 korak 6, deo bez očekivanja
// koordinatora): nepotpun, broj ne odgovara stavkama, loš Base64 ili ključ,
// ključ van granica, neuređen ili dupliran, ili digest koji se ne poklapa sa
// ponovo izračunatim. Koordinator ga preslikava u kategoriju neuspeha
// particije; stavke se ne koriste.
var ErrInvalidPayload = errors.New("dscan: invalid subscan payload")

// Encode kodira potpun rezultat za žicu.
func (res *Result) Encode() Payload {
	items := make([]PayloadItem, 0, len(res.Items))
	for _, it := range res.Items {
		items = append(items, PayloadItem{Key: string(it.Key), Value: base64.StdEncoding.EncodeToString(it.Value)})
	}
	return Payload{
		PartitionID:          res.PartitionID,
		Epoch:                res.Epoch,
		MetadataRevision:     res.MetadataRevision,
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

// Decode proverava sadržaj sa žice i vraća rezultat sa dekodiranim
// bajtovima. Proverava sve što se vidi iz samog sadržaja: complete, broj,
// Base64 (strogo, bez preloma reda), ispravnost i granice ključeva, strog
// rastući redosled (time i jedinstvenost), limit i digest ponovo izračunat
// nad dekodiranim bajtovima. Očekivanu particiju, primarnu, epohu, reviziju
// i heš svakog ključa proverava koordinator, koji zna šta je tražio.
func Decode(p Payload) (*Result, error) {
	if !p.Complete {
		return nil, fmt.Errorf("%w: complete is false", ErrInvalidPayload)
	}
	if p.Count != len(p.Items) {
		return nil, fmt.Errorf("%w: count %d but %d items", ErrInvalidPayload, p.Count, len(p.Items))
	}
	res := &Result{
		PartitionID:          p.PartitionID,
		Epoch:                p.Epoch,
		MetadataRevision:     p.MetadataRevision,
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
		if bytes.Compare(key, res.Start) < 0 || bytes.Compare(key, res.End) >= 0 {
			return nil, fmt.Errorf("%w: item %d outside [start,end)", ErrInvalidPayload, i)
		}
		if prev != nil && bytes.Compare(prev, key) >= 0 {
			return nil, fmt.Errorf("%w: item %d not strictly after the previous key", ErrInvalidPayload, i)
		}
		prev = key
		if bytes.ContainsAny([]byte(it.Value), "\r\n") {
			return nil, fmt.Errorf("%w: item %d value has a line break", ErrInvalidPayload, i)
		}
		value, err := base64.StdEncoding.Strict().DecodeString(it.Value)
		if err != nil {
			return nil, fmt.Errorf("%w: item %d value is not Base64", ErrInvalidPayload, i)
		}
		if len(value) > record.MaxValueLen {
			return nil, fmt.Errorf("%w: item %d value of %d bytes", ErrInvalidPayload, i, len(value))
		}
		res.Items = append(res.Items, Item{Key: key, Value: value})
	}
	want, err := SubscanDigest(res)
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
	res.Digest = want
	return res, nil
}
