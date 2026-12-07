// Vlasnik: Paja.
//
// record.go pretvara jedan PREPARE, COMMIT ili APPLIED zapis u okvir i
// nazad. Kao CP1 WAL: ceo okvir se gradi u jednom baferu, dekodiranje
// prvo proverava 8-bajtnu zaštićenu dužinu (checkLengthPrefix), pa tek onda
// ostatak sa CRC-om na kraju (decodeRecord). Taj redosled skeneru
// (zadatak 4) omogućava da razlikuje nepotpun kraj od oštećenja.

package replog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// Raspored okvira (CP2 §16.1, FORMAT.md). Svi celi brojevi big-endian.
//
//	offset   veličina polje
//	0        4        totalFrameLength (u32)
//	4        4        totalFrameLength XOR 0xFFFFFFFF
//	8        2        recordVersion (u16) = 1
//	10       1        tip: 1 PREPARE, 2 COMMIT, 3 APPLIED
//	11       1        rezervisano = 0
//	12       4        partitionId (u32)
//	16       8        epoch (u64)
//	24       8        partitionSequence (u64)
//	32       32       operationDigest
//	64       ...      telo po tipu
//	kraj-4   4        CRC32C nad bajtovima 8..kraj-5
//
// Telo PREPARE: kind u8 | k u16 | v u32 | r u8 | ključ | vrednost | requestId.
// Telo COMMIT: prazno. Telo APPLIED: localEngineSequence u64.
const (
	RecordVersion = 1

	lengthPrefixSize = 8
	bodyOffset       = 8  // odavde počinje deo pod CRC-om
	payloadOffset    = 64 // odavde počinje telo po tipu
	frameFixedSize   = payloadOffset + 4

	prepareFixedSize = frameFixedSize + 8 // + kind, k, v, r
	prepareKeyOffset = payloadOffset + 8

	CommitFrameLen  = frameFixedSize     // 68
	AppliedFrameLen = frameFixedSize + 8 // 76
	MinFrameLen     = CommitFrameLen
	MaxFrameLen     = prepareFixedSize + record.MaxKeyLen + record.MaxValueLen + MaxIDLen // 262412
)

// Type je vrsta zapisa u dnevniku.
type Type uint8

const (
	TypePrepare Type = 1
	TypeCommit  Type = 2
	TypeApplied Type = 3
)

func (t Type) String() string {
	switch t {
	case TypePrepare:
		return "PREPARE"
	case TypeCommit:
		return "COMMIT"
	case TypeApplied:
		return "APPLIED"
	}
	return fmt.Sprintf("Type(%d)", uint8(t))
}

// Record je jedan dekodiran zapis. Kind, Key, Value i RequestID postoje
// samo u PREPARE; LocalEngineSequence samo u APPLIED. Prazan PUT ima
// Kind == record.KindPut i len(Value) == 0; tombstone se nikad ne
// zaključuje iz Value == nil.
type Record struct {
	Type                Type
	OperationID         protocol.OperationID
	Digest              protocol.Digest
	Kind                record.Kind
	Key                 []byte
	Value               []byte
	RequestID           string
	LocalEngineSequence int64
}

var errInvalidRecord = errors.New("replog: invalid record for encoding")

// EncodeRecord gradi ceo okvir u jednom baferu, da ga pisac preda fajlu
// jednim upisom. Za PREPARE digest mora da odgovara sadržaju; polja koja
// tip nema moraju biti prazna. Neispravan ulaz je greška pozivaoca.
func EncodeRecord(r Record) ([]byte, error) {
	if err := r.OperationID.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidRecord, err)
	}
	notPrepare := r.Kind == 0 && r.Key == nil && r.Value == nil && r.RequestID == ""
	var total int
	switch r.Type {
	case TypePrepare:
		want, err := protocol.MutationDigest(r.OperationID, r.Kind, r.Key, r.Value)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errInvalidRecord, err)
		}
		if want != r.Digest || r.LocalEngineSequence != 0 || !validID([]byte(r.RequestID)) {
			return nil, errInvalidRecord
		}
		total = prepareFixedSize + len(r.Key) + len(r.Value) + len(r.RequestID)
	case TypeCommit:
		if !notPrepare || r.LocalEngineSequence != 0 {
			return nil, errInvalidRecord
		}
		total = CommitFrameLen
	case TypeApplied:
		if !notPrepare || r.LocalEngineSequence < 1 {
			return nil, errInvalidRecord
		}
		total = AppliedFrameLen
	default:
		return nil, errInvalidRecord
	}

	b := make([]byte, total)
	binary.BigEndian.PutUint32(b[0:4], uint32(total))
	binary.BigEndian.PutUint32(b[4:8], ^uint32(total))
	binary.BigEndian.PutUint16(b[8:10], RecordVersion)
	b[10] = byte(r.Type)
	binary.BigEndian.PutUint32(b[12:16], r.OperationID.PartitionID)
	binary.BigEndian.PutUint64(b[16:24], r.OperationID.Epoch)
	binary.BigEndian.PutUint64(b[24:32], r.OperationID.PartitionSequence)
	copy(b[32:64], r.Digest[:])
	switch r.Type {
	case TypePrepare:
		b[64] = byte(r.Kind)
		binary.BigEndian.PutUint16(b[65:67], uint16(len(r.Key)))
		binary.BigEndian.PutUint32(b[67:71], uint32(len(r.Value)))
		b[71] = byte(len(r.RequestID))
		at := copy(b[prepareKeyOffset:], r.Key) + prepareKeyOffset
		at += copy(b[at:], r.Value)
		copy(b[at:], r.RequestID)
	case TypeApplied:
		binary.BigEndian.PutUint64(b[64:72], uint64(r.LocalEngineSequence))
	}
	crcAt := total - 4
	binary.BigEndian.PutUint32(b[crcAt:], checksum(b[bodyOffset:crcAt]))
	return b, nil
}

// checkLengthPrefix proverava 8-bajtnu zaštićenu dužinu i vraća
// totalFrameLength. Tek posle nje sme se porediti sa EOF-om ili alocirati
// bafer te veličine (CLAUDE.md §10-A10).
func checkLengthPrefix(p []byte) (uint32, defect) {
	total := binary.BigEndian.Uint32(p[0:4])
	if binary.BigEndian.Uint32(p[4:8]) != ^total {
		return 0, defect{CategoryLengthGuard, "frame length complement mismatch"}
	}
	if total < MinFrameLen || total > MaxFrameLen {
		return 0, defect{CategoryLengthGuard, "frame length out of bounds"}
	}
	return total, defect{}
}

// decodeRecord proverava ceo okvir čija je dužina već prošla
// checkLengthPrefix i len(b) == totalFrameLength. Redosled: tip, verzija,
// rezervisano, unutrašnje dužine po tipu, opsezi polja (REPLOG_FRAME), pa
// CRC (REPLOG_CHECKSUM), pa za PREPARE slaganje digest-a sa sadržajem.
// Vraćeni Key i Value dele memoriju sa b.
func decodeRecord(b []byte) (Record, defect) {
	total := len(b)
	t := Type(b[10])
	switch {
	case t != TypePrepare && t != TypeCommit && t != TypeApplied:
		return Record{}, defect{CategoryFrame, "unknown record type"}
	case binary.BigEndian.Uint16(b[8:10]) != RecordVersion:
		return Record{}, defect{CategoryFrame, "unsupported record version"}
	case b[11] != 0:
		return Record{}, defect{CategoryFrame, "record reserved byte not zero"}
	}

	var k, v, r int
	switch t {
	case TypePrepare:
		if total < prepareFixedSize {
			return Record{}, defect{CategoryFrame, "inner lengths do not match totalFrameLength"}
		}
		k = int(binary.BigEndian.Uint16(b[65:67]))
		v = int(binary.BigEndian.Uint32(b[67:71]))
		r = int(b[71])
		if k < 1 || k > record.MaxKeyLen || v > record.MaxValueLen || r < 1 || r > MaxIDLen {
			return Record{}, defect{CategoryFrame, "prepare length field out of range"}
		}
		if prepareFixedSize+k+v+r != total {
			return Record{}, defect{CategoryFrame, "inner lengths do not match totalFrameLength"}
		}
	case TypeCommit:
		if total != CommitFrameLen {
			return Record{}, defect{CategoryFrame, "inner lengths do not match totalFrameLength"}
		}
	case TypeApplied:
		if total != AppliedFrameLen {
			return Record{}, defect{CategoryFrame, "inner lengths do not match totalFrameLength"}
		}
	}

	rec := Record{Type: t, OperationID: protocol.OperationID{
		PartitionID:       binary.BigEndian.Uint32(b[12:16]),
		Epoch:             binary.BigEndian.Uint64(b[16:24]),
		PartitionSequence: binary.BigEndian.Uint64(b[24:32]),
	}}
	copy(rec.Digest[:], b[32:64])
	if rec.OperationID.Validate() != nil {
		return Record{}, defect{CategoryFrame, "operation id out of range"}
	}
	switch t {
	case TypePrepare:
		rec.Kind = record.Kind(b[64])
		rec.Key = b[prepareKeyOffset : prepareKeyOffset+k]
		rec.Value = b[prepareKeyOffset+k : prepareKeyOffset+k+v]
		reqID := b[prepareKeyOffset+k+v : total-4]
		switch {
		case rec.Kind != record.KindPut && rec.Kind != record.KindDelete:
			return Record{}, defect{CategoryFrame, "unknown mutation kind"}
		case rec.Kind == record.KindDelete && v != 0:
			return Record{}, defect{CategoryFrame, "DELETE prepare has a value"}
		case !record.ValidKey(rec.Key):
			return Record{}, defect{CategoryFrame, "invalid key bytes"}
		case !validID(reqID):
			return Record{}, defect{CategoryFrame, "invalid request id"}
		}
		rec.RequestID = string(reqID)
	case TypeApplied:
		seq := binary.BigEndian.Uint64(b[64:72])
		if seq == 0 || seq > math.MaxInt64 {
			return Record{}, defect{CategoryFrame, "local engine sequence out of range"}
		}
		rec.LocalEngineSequence = int64(seq)
	}

	crcAt := total - 4
	if binary.BigEndian.Uint32(b[crcAt:]) != checksum(b[bodyOffset:crcAt]) {
		return Record{}, defect{CategoryChecksum, "record checksum mismatch"}
	}
	if t == TypePrepare {
		// CRC štiti od oštećenja bajtova; ovo hvata zapis čiji sadržaj i
		// digest nisu ni napisani usklađeno.
		want, err := protocol.MutationDigest(rec.OperationID, rec.Kind, rec.Key, rec.Value)
		if err != nil || want != rec.Digest {
			return Record{}, defect{CategoryFrame, "operation digest does not match prepared content"}
		}
	}
	return rec, defect{}
}
