package cp2

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"

	"dlsm/test/harness"
)

func runRTE001(f *fixture) error {
	keys := []string{"alpha", "A", "a", ".", "..", "0", "~"}
	gen := f.generation()
	for i := 0; i < 64; i++ {
		keys = append(keys, fmt.Sprintf("route-%d-%s", i, keyFor(gen, uint32(i%16))))
	}
	for i, key := range keys {
		sum := sha256.Sum256([]byte(key))
		unsigned := binary.BigEndian.Uint32(sum[:4])
		p := unsigned % 16
		raw, err := f.host(f.ctx, "inspect-routing "+key)
		if err != nil {
			return err
		}
		var result struct {
			Key              string   `json:"key"`
			Digest           string   `json:"digest"`
			DigestPrefix     string   `json:"digestPrefix"`
			UnsignedPrefix   uint32   `json:"unsignedPrefix"`
			PartitionID      *uint32  `json:"partitionId"`
			MetadataRevision uint64   `json:"metadataRevision"`
			PrimaryID        string   `json:"primaryId"`
			ReplicaIDs       []string `json:"replicaIds"`
			Epoch            uint64   `json:"epoch"`
		}
		if err := json.Unmarshal(raw, &result); err != nil {
			return err
		}
		want := replicas(p)
		if result.Key != key || result.Digest != fmt.Sprintf("%x", sum) || result.DigestPrefix != fmt.Sprintf("%08x", unsigned) ||
			result.UnsignedPrefix != unsigned || result.PartitionID == nil || *result.PartitionID != p ||
			result.PrimaryID != want[0] || fmt.Sprint(result.ReplicaIDs) != fmt.Sprint(want) ||
			result.MetadataRevision != 1 || result.Epoch != 1 {
			return fmt.Errorf("routing inspector disagrees with oracle for %q", key)
		}
		if _, err := f.env.Case.SaveArtifact(fmt.Sprintf("routing/vector-%03d.json", i), raw); err != nil {
			return err
		}
		if _, err := f.point((i+1)%5, harness.GetRequest(key)); err != nil {
			return err
		}
	}
	return nil
}
