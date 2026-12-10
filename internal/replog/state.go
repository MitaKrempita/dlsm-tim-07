// Vlasnik: Paja.
//
// state.go gradi oporavljeno stanje iz zapisa dnevnika (CP2 §16.2): tabelu
// operacija i uzastopne prepared/committed/applied indekse. Zapis koji krši
// protokol (praznina, nemoguć prelaz, konfliktan ili dupli zapis) je
// oštećenje, nikad razlog da se zapisi sortiraju ili preskoče.

package replog

import (
	"fmt"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// CategoryProtocol: zapis je ispravno uokviren, ali krši pravila protokola
// (CP2 §16.1). Predlog imena, čeka saglasnost kao ostale REPLOG_ kategorije.
const CategoryProtocol = "REPLOG_PROTOCOL"

// OpState je stanje jedne operacije; stanja su kumulativna (CP2 §16).
type OpState uint8

const (
	OpPrepared  OpState = 1
	OpCommitted OpState = 2
	OpApplied   OpState = 3
)

func (s OpState) String() string {
	switch s {
	case OpPrepared:
		return "PREPARED"
	case OpCommitted:
		return "COMMITTED"
	case OpApplied:
		return "APPLIED"
	}
	return fmt.Sprintf("OpState(%d)", uint8(s))
}

// Operation je jedna operacija iz dnevnika. Key i Value postoje samo dok
// operacija nije APPLIED: tada su u CP1 mehanizmu, a za prepoznavanje
// duplikata dovoljni su ID i digest (memorija ne raste sa vrednostima).
type Operation struct {
	ID                  protocol.OperationID
	Digest              protocol.Digest
	State               OpState
	Kind                record.Kind
	Key                 []byte
	Value               []byte
	RequestID           string
	LocalEngineSequence int64 // prvi lokalni redni broj; samo za APPLIED
}

// State je oporavljeno stanje dnevnika jedne particije. Ops[i] je
// operacija sa partitionSequence i+1. U CP2 sve operacije imaju epohu
// nastanka dnevnika; promena epohe je CP3 (CP2 §6).
type State struct {
	PartitionID   uint32
	Epoch         uint64
	Ops           []Operation
	PreparedIndex uint64
	CommitIndex   uint64
	AppliedIndex  uint64
}

// Lookup vraća operaciju za id, ako je u dnevniku.
func (s *State) Lookup(id protocol.OperationID) (Operation, bool) {
	if id.PartitionID != s.PartitionID || id.Epoch != s.Epoch ||
		id.PartitionSequence == 0 || id.PartitionSequence > uint64(len(s.Ops)) {
		return Operation{}, false
	}
	return s.Ops[id.PartitionSequence-1], true
}

// Unresolved vraća pripremljene operacije bez COMMIT odluke. U CP2 one
// drže particiju nespremnom (UNRESOLVED_PREPARE, CP2 §13.1); razrešava ih
// tek CP3.
func (s *State) Unresolved() []protocol.OperationID {
	var ids []protocol.OperationID
	for seq := s.CommitIndex + 1; seq <= s.PreparedIndex; seq++ {
		ids = append(ids, s.Ops[seq-1].ID)
	}
	return ids
}

// Observe dodaje stanju zapis koji je pozivalac upravo trajno dopisao
// (Writer.Append je uspeo), po istim pravilima kao skener. Greška znači da
// zapis krši protokol; stanje se tada ne menja. Pozivalac ne sme da menja
// r.Key ni r.Value posle poziva.
func (s *State) Observe(r Record) error {
	if d := s.apply(r); d != (defect{}) {
		return &CorruptionError{PartitionID: s.PartitionID, Reason: d.reason, category: d.category}
	}
	return nil
}

// apply dodaje jedan dekodiran zapis. Ne-nulti defect znači da zapis krši
// protokol; stanje se tada ne menja. Key i Value se ne kopiraju: skener
// pravi nov bafer za svaki okvir, pa ga drži samo ova operacija.
func (s *State) apply(r Record) defect {
	id := r.OperationID
	if id.PartitionID != s.PartitionID {
		return defect{CategoryProtocol, "record partition differs from log header"}
	}
	if id.Epoch != s.Epoch {
		return defect{CategoryProtocol, "record epoch differs from log creation epoch"}
	}
	seq := id.PartitionSequence
	switch r.Type {
	case TypePrepare:
		if seq != s.PreparedIndex+1 {
			return defect{CategoryProtocol, fmt.Sprintf("PREPARE %s, expected sequence %d", id, s.PreparedIndex+1)}
		}
		s.Ops = append(s.Ops, Operation{
			ID: id, Digest: r.Digest, State: OpPrepared, Kind: r.Kind,
			Key: r.Key, Value: r.Value, RequestID: r.RequestID,
		})
		s.PreparedIndex = seq
	case TypeCommit:
		if seq != s.CommitIndex+1 || seq > s.PreparedIndex {
			return defect{CategoryProtocol, fmt.Sprintf("COMMIT %s, expected sequence %d with a PREPARE", id, s.CommitIndex+1)}
		}
		op := &s.Ops[seq-1]
		if op.Digest != r.Digest {
			return defect{CategoryProtocol, fmt.Sprintf("COMMIT %s digest differs from PREPARE", id)}
		}
		op.State = OpCommitted
		s.CommitIndex = seq
	case TypeApplied:
		if seq != s.AppliedIndex+1 || seq > s.CommitIndex {
			return defect{CategoryProtocol, fmt.Sprintf("APPLIED %s, expected sequence %d with a COMMIT", id, s.AppliedIndex+1)}
		}
		op := &s.Ops[seq-1]
		if op.Digest != r.Digest {
			return defect{CategoryProtocol, fmt.Sprintf("APPLIED %s digest differs from PREPARE", id)}
		}
		// Operacije se primenjuju redom, pa lokalni redni brojevi rastu (CP2 §12.3).
		if seq > 1 && r.LocalEngineSequence <= s.Ops[seq-2].LocalEngineSequence {
			return defect{CategoryProtocol, fmt.Sprintf("APPLIED %s local engine sequence not increasing", id)}
		}
		op.State = OpApplied
		op.LocalEngineSequence = r.LocalEngineSequence
		op.Key, op.Value = nil, nil
		s.AppliedIndex = seq
	}
	return defect{}
}
