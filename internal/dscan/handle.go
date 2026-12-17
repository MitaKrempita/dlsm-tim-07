package dscan

import (
	"context"
	"errors"

	"dlsm/internal/engine"
	"dlsm/internal/protocol"
)

// Handle je ulaz primarne replike za ROUTED_GET i PARTITION_SCAN iz
// `node.Handle` (oblast B šalje ovamo i lokalni poziv rutera sa routeHop 0 i
// prosleđeni sa routeHop 1, isti kod za oba puta, CP2 §15). Omotač, uloga,
// članstvo, epoha, revizija i cilj su već provereni (CP2 §23.2 korak 1, §24.1
// korak 1); ovde se proverava samo da je zahtev za ovu particiju, pa se
// izvršava Get ili Subscan pod barijerom i rezultat pakuje u
// `protocol.Response` sa identitetom iz zahteva. Peer dopunjava ostatak
// omotača (nodeId, messageId, status) i ponovo proverava rezultat
// (`router.ValidPrimaryResult`, `Response.Validate`).
//
// Greške → kod (CP2 §26.2): neispravne granice, limit ili ključ →
// INVALID_REQUEST; ključ druge particije ili tuđa particija →
// INVALID_PARTITION; nepoznat tip poruke → INVALID_PROTOCOL_MESSAGE;
// barijera nije dostigla commitIndex u roku → PARTITION_NOT_APPLIED; rok
// istekao u mehanizmu → DEADLINE_EXCEEDED; mehanizam nije READY →
// PARTITION_NOT_READY; ključ sa tuđim hešom na disku →
// PARTITION_DATA_MISMATCH; nejednak par sa barijere → INTERNAL_ERROR; svaka
// druga greška mehanizma (CRC, kratko čitanje, I/O) → STORAGE_IO. Greška
// nikad ne nosi vrednost ni stavke.
func (r Replica) Handle(ctx context.Context, req protocol.Request) protocol.Response {
	res := protocol.Response{RequestID: req.RequestID, PartitionID: req.PartitionID, Epoch: req.Epoch, MetadataRevision: req.MetadataRevision}
	if req.MessageType == protocol.PartitionScan && r.Received != nil {
		// Primljen logički zahtev, pre ishoda: i odbijen zahtev je primljen.
		r.Received.PartitionSubscanReceived()
	}
	if req.PartitionID != r.PartitionID {
		res.Code = protocol.CodeInvalidPartition
		return res
	}
	switch req.MessageType {
	case protocol.RoutedGet:
		got, err := r.Get(ctx, GetRequest{Epoch: req.Epoch, MetadataRevision: req.MetadataRevision, Key: []byte(req.Key)})
		if err != nil {
			res.Code = codeFor(err)
			return res
		}
		res.Code = protocol.CodeNotFound
		if got.Found {
			res.Code = protocol.CodeOK
			res.Value = protocol.Value(got.Value) // Get već vraća kopiju, non-nil i za praznu vrednost
		}
		res.Key = string(got.Key)
		res.CommitIndex, res.AppliedIndex = got.CapturedCommitIndex, got.CapturedAppliedIndex
		res.ObservedMutationSequence = got.ObservedMutationSequence
		return res
	case protocol.PartitionScan:
		sub, err := r.Subscan(ctx, Request{Epoch: req.Epoch, MetadataRevision: req.MetadataRevision,
			Start: []byte(req.Start), End: []byte(req.End), Limit: req.Limit})
		if err != nil {
			res.Code = codeFor(err)
			return res
		}
		res.Code = protocol.CodeOK
		res.ScanResult = sub.Wire()
		return res
	}
	res.Code = protocol.CodeInvalidProtocolMessage
	return res
}

// codeFor preslikava grešku Get/Subscan u kod CP2 §26.2 (tabela u Handle).
func codeFor(err error) string {
	var barrier *BarrierError
	var mismatch *DataMismatchError
	var notReady *engine.NotReadyError
	switch {
	case errors.Is(err, ErrInvalidRequest):
		return protocol.CodeInvalidRequest
	case errors.Is(err, ErrWrongPartition):
		return protocol.CodeInvalidPartition
	case errors.As(err, &barrier):
		return protocol.CodePartitionNotApplied
	case errors.As(err, &mismatch):
		return protocol.CodePartitionDataMismatch
	case errors.As(err, &notReady):
		return protocol.CodePartitionNotReady
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return protocol.CodeDeadlineExceeded
	case errors.Is(err, errUnequalPair):
		return protocol.CodeInternalError
	}
	return protocol.CodeStorageIO
}
