package record

import "errors"

type Kind uint8

const (
	Put    Kind = 1
	Delete Kind = 2
)

type Record struct {
	Key, Value       []byte
	MutationSequence int64
	Kind             Kind
}

func ValidKey(key []byte) bool {
	if len(key) < 1 || len(key) > 128 {
		return false
	}
	for _, b := range key {
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '.' || b == '_' || b == '~' || b == '-') {
			return false
		}
	}
	return true
}

func (r Record) Validate() error {
	if !ValidKey(r.Key) {
		return errors.New("record: invalid key")
	}
	if r.MutationSequence < 1 {
		return errors.New("record: invalid mutation sequence")
	}
	if r.Kind != Put && r.Kind != Delete {
		return errors.New("record: invalid kind")
	}
	if len(r.Value) > 262144 || r.Kind == Delete && len(r.Value) != 0 {
		return errors.New("record: invalid value length")
	}
	return nil
}
