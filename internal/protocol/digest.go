package protocol

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"

	"dlsm/internal/record"
)

// MutationDigestVersion je verzija kanonskog ulaza za digest mutacije
// (CP2 §14.2). Buduća verzija formata na disku je ne menja prećutno.
const MutationDigestVersion byte = 0x01

// DigestSize je dužina SHA-256 digest-a u bajtovima; binarni zapisi
// dnevnika čuvaju tačno ovoliko (CP2 §14.2).
const DigestSize = sha256.Size

// Digest je SHA-256 digest kanonske mutacije. Kroz JSON putuje kao 64 hex
// znaka malim slovima (String, ParseDigest).
type Digest [DigestSize]byte

// String vraća 64 hex znaka malim slovima.
func (d Digest) String() string { return hex.EncodeToString(d[:]) }

// ErrInvalidDigest znači da tekst nije tačno 64 hex znaka malim slovima;
// pozivalac ga preslikava u INVALID_DIGEST (CP2 §26.2).
var ErrInvalidDigest = errors.New("protocol: digest must be 64 lowercase hex characters")

// ParseDigest prihvata samo tačno 64 hex znaka malim slovima, jer je to
// jedini oblik iz CP2 §14.2; velika slova i druge dužine se odbijaju umesto
// da se tiho normalizuju.
func ParseDigest(s string) (Digest, error) {
	var d Digest
	if len(s) != 2*DigestSize {
		return d, fmt.Errorf("%w: length %d", ErrInvalidDigest, len(s))
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return d, fmt.Errorf("%w: byte %d", ErrInvalidDigest, i)
		}
	}
	if _, err := hex.Decode(d[:], []byte(s)); err != nil {
		return d, fmt.Errorf("%w: %v", ErrInvalidDigest, err)
	}
	return d, nil
}

// ErrInvalidMutation znači da mutacija ne može imati kanonski oblik:
// nepoznata vrsta, neispravan ključ, prevelika vrednost ili DELETE sa
// vrednošću.
var ErrInvalidMutation = errors.New("protocol: invalid mutation")

// CanonicalMutation vraća tačne bajtove iz CP2 §14.2 nad kojima se računa
// digest; svi celi brojevi su big-endian:
//
//	formatVersion:u8 = 0x01
//	partitionId:u32
//	epoch:u64 (> 0)
//	partitionSequence:u64 (> 0)
//	kind:u8 (1 = PUT, 2 = DELETE)
//	keyLength:u32, keyBytes
//	valueLength:u32, valueBytes (za DELETE tačno 0)
//
// kind razlikuje DELETE od praznog PUT-a, iako oba imaju dužinu vrednosti 0.
// requestId, messageId, čvorovi, revizija i vreme nisu deo ulaza.
func CanonicalMutation(id OperationID, kind record.Kind, key, value []byte) ([]byte, error) {
	if err := id.Validate(); err != nil {
		return nil, err
	}
	switch kind {
	case record.KindPut:
		if len(value) > record.MaxValueLen {
			return nil, fmt.Errorf("%w: value length %d", ErrInvalidMutation, len(value))
		}
	case record.KindDelete:
		if len(value) != 0 {
			return nil, fmt.Errorf("%w: DELETE with value length %d", ErrInvalidMutation, len(value))
		}
	default:
		return nil, fmt.Errorf("%w: kind %s", ErrInvalidMutation, kind)
	}
	if !record.ValidKey(key) {
		return nil, fmt.Errorf("%w: key", ErrInvalidMutation)
	}

	b := make([]byte, 0, 1+4+8+8+1+4+len(key)+4+len(value))
	b = append(b, MutationDigestVersion)
	b = binary.BigEndian.AppendUint32(b, id.PartitionID)
	b = binary.BigEndian.AppendUint64(b, id.Epoch)
	b = binary.BigEndian.AppendUint64(b, id.PartitionSequence)
	b = append(b, byte(kind))
	b = binary.BigEndian.AppendUint32(b, uint32(len(key)))
	b = append(b, key...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(value)))
	b = append(b, value...)
	return b, nil
}

// MutationDigest je SHA-256 nad CanonicalMutation. Isti digest koriste
// PREPARE, COMMIT, zapis lokalne primene i inspektori (CP2 §14.2).
func MutationDigest(id OperationID, kind record.Kind, key, value []byte) (Digest, error) {
	b, err := CanonicalMutation(id, kind, key, value)
	if err != nil {
		return Digest{}, err
	}
	return sha256.Sum256(b), nil
}
