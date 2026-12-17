package partition

import (
	"crypto/sha256"
	"encoding/binary"
)

const Count = 16

func Hash(key []byte) ([32]byte, uint32) {
	sum := sha256.Sum256(key)
	return sum, binary.BigEndian.Uint32(sum[:4])
}

func Of(key string) uint32 { return OfBytes([]byte(key)) }

func OfBytes(key []byte) uint32 {
	_, prefix := Hash(key)
	return prefix % Count
}

func ReplicaSetDigest(p uint32, epoch uint64, primary string, replicas []string) [32]byte {
	data := binary.BigEndian.AppendUint32([]byte{1}, p)
	data = binary.BigEndian.AppendUint64(data, epoch)
	data = binary.BigEndian.AppendUint32(data, uint32(len(primary)))
	data = append(data, primary...)
	data = binary.BigEndian.AppendUint32(data, uint32(len(replicas)))
	for _, replica := range replicas {
		data = binary.BigEndian.AppendUint32(data, uint32(len(replica)))
		data = append(data, replica...)
	}
	return sha256.Sum256(data)
}
