package engine

import (
	"errors"

	"dlsm/internal/record"
)

func validateRecord(r record.Record) error {
	if !record.ValidKey(r.Key) {
		return errors.New("maintenance: invalid key")
	}
	if r.MutationSequence < 1 {
		return errors.New("maintenance: invalid mutation sequence")
	}
	if r.Kind != record.KindPut && r.Kind != record.KindDelete {
		return errors.New("maintenance: invalid kind")
	}
	if len(r.Value) > record.MaxValueLen || r.Kind == record.KindDelete && len(r.Value) != 0 {
		return errors.New("maintenance: invalid value length")
	}
	return nil
}
