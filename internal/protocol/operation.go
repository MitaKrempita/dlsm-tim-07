package protocol

import (
	"errors"
	"fmt"
	"strconv"
)

// PartitionCount je fiksan broj logičkih particija (PI §16.1, CP2 §40.1).
const PartitionCount = 16

// OperationID je identitet jedne replicirane mutacije: tačno torka
// (partitionId, epoch, partitionSequence) (CP2 §14.1, D3). Dodeljuje ga samo
// trenutna primarna replika. Nije isto što i requestId (klijentski trag),
// messageId (jedan pokušaj isporuke) ni lokalni mutationSequence mehanizma.
type OperationID struct {
	PartitionID       uint32 `json:"partitionId"`
	Epoch             uint64 `json:"epoch"`
	PartitionSequence uint64 `json:"partitionSequence"`
}

// Greške validacije identiteta. Pozivalac ih preslikava u kodove iz
// CP2 §26.2 (INVALID_PARTITION, INVALID_OPERATION_ID).
var (
	ErrInvalidPartition   = errors.New("protocol: partitionId outside 0..15")
	ErrInvalidOperationID = errors.New("protocol: epoch and partitionSequence must be positive")
)

// Validate proverava opseg polja: particija 0..15, epoha i redni broj
// particije pozitivni (CP2 §14.1, §14.2 „epoch:u64-big-endian-positive“).
// Ne proverava nadležnost ni redosled; to radi protokol.
func (id OperationID) Validate() error {
	if id.PartitionID >= PartitionCount {
		return fmt.Errorf("%w: %d", ErrInvalidPartition, id.PartitionID)
	}
	if id.Epoch == 0 || id.PartitionSequence == 0 {
		return fmt.Errorf("%w: epoch=%d partitionSequence=%d", ErrInvalidOperationID, id.Epoch, id.PartitionSequence)
	}
	return nil
}

// String vraća kanonski tekstualni oblik p<partitionId>-e<epoch>-s<partitionSequence>,
// npr. p13-e1-s42 (CP2 §14.1). Služi samo za logove, tragove i izveštaje;
// kod nikad ne izvodi polja parsiranjem ovog teksta.
func (id OperationID) String() string {
	b := make([]byte, 0, 32)
	b = append(b, 'p')
	b = strconv.AppendUint(b, uint64(id.PartitionID), 10)
	b = append(b, "-e"...)
	b = strconv.AppendUint(b, id.Epoch, 10)
	b = append(b, "-s"...)
	b = strconv.AppendUint(b, id.PartitionSequence, 10)
	return string(b)
}
