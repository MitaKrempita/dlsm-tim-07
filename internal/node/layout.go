package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"

	"dlsm/internal/fsio"
	"dlsm/internal/partition"
	"dlsm/internal/protocol"
)

type volumeIdentity struct {
	FormatVersion           int      `json:"formatVersion"`
	ClusterID               string   `json:"clusterId"`
	NodeID                  string   `json:"nodeId"`
	ConfigurationDigest     string   `json:"configurationDigest"`
	InitializationComplete  bool     `json:"initializationComplete"`
	InitializedPartitionIDs []uint32 `json:"initializedPartitionIds"`
}

type partitionIdentity struct {
	FormatVersion    int    `json:"formatVersion"`
	ClusterID        string `json:"clusterId"`
	NodeID           string `json:"nodeId"`
	PartitionID      uint32 `json:"partitionId"`
	Epoch            uint64 `json:"epoch"`
	ReplicaSetDigest string `json:"replicaSetDigest"`
}

func directoryName(p uint32) string { return fmt.Sprintf("p-%02d", p) }

type LayoutError struct {
	Code string
	Path string
}

func (e *LayoutError) Error() string { return e.Code + ": " + e.Path }

func checkLayout(root, nodeID string, view protocol.Response) (volumeIdentity, []partitionIdentity, bool, error) {
	identity := volumeIdentity{1, view.ClusterID, nodeID, view.ConfigurationDigest, true, nil}
	var parts []partitionIdentity
	expected := make(map[string]bool)
	for _, p := range view.Partitions {
		if slices.Contains(p.ReplicaIDs, nodeID) {
			identity.InitializedPartitionIDs = append(identity.InitializedPartitionIDs, p.PartitionID)
			digest := partition.ReplicaSetDigest(p.PartitionID, p.Epoch, p.PrimaryID, p.ReplicaIDs)
			parts = append(parts, partitionIdentity{1, view.ClusterID, nodeID, p.PartitionID, p.Epoch, fmt.Sprintf("%x", digest)})
			expected[directoryName(p.PartitionID)] = true
		}
	}
	mismatch := func(path string) (volumeIdentity, []partitionIdentity, bool, error) {
		return identity, nil, false, &LayoutError{protocol.CodePartitionDataMismatch, path}
	}
	rootPath := filepath.Join(root, "node.json")
	entries, err := os.ReadDir(root)
	if err != nil {
		return identity, nil, false, err
	}
	if len(entries) == 0 || len(entries) == 1 && entries[0].Name() == "LOCK" {
		return identity, parts, true, nil
	}
	var existing volumeIdentity
	if readIdentity(rootPath, &existing) != nil || !reflect.DeepEqual(existing, identity) {
		return mismatch(rootPath)
	}
	base := filepath.Join(root, "partitions")
	if !matchesType(base, true) {
		return mismatch(base)
	}
	dirs, err := os.ReadDir(base)
	if err != nil {
		return identity, nil, false, err
	}
	for _, dir := range dirs {
		if !expected[dir.Name()] {
			return identity, nil, false, &LayoutError{protocol.CodeUnassignedPartitionData, filepath.Join(base, dir.Name())}
		}
	}
	for _, p := range parts {
		dir := filepath.Join(base, directoryName(p.PartitionID))
		var old partitionIdentity
		if !matchesType(dir, true) || readIdentity(filepath.Join(dir, "partition.json"), &old) != nil || old != p {
			return mismatch(dir)
		}
		for _, sub := range []string{"engine", "engine/lsm", "engine/lsm/wal", "engine/lsm/sst", "engine/lsm/tmp", "replication"} {
			if !matchesType(filepath.Join(dir, sub), true) {
				return mismatch(filepath.Join(dir, sub))
			}
		}
		for _, file := range []string{"engine/node.json", "engine/lsm/MANIFEST.json", "replication/replication.log"} {
			if !matchesType(filepath.Join(dir, file), false) {
				return mismatch(filepath.Join(dir, file))
			}
		}
	}
	return identity, parts, false, nil
}

func matchesType(path string, dir bool) bool {
	info, err := os.Lstat(path)
	return err == nil && ((dir && info.IsDir()) || (!dir && info.Mode().IsRegular()))
}

func readIdentity(path string, output any) error {
	if !matchesType(path, false) {
		return errors.New("missing regular identity file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, output)
}

func publishIdentity(ctx context.Context, dir, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, name+".tmp")
	file, err := fsio.CreateExclusive(tmp)
	if err != nil {
		return err
	}
	_, err = fsio.WriteFull(ctx, file, data, "")
	if err == nil {
		err = fsio.Sync(ctx, file, "")
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err := fsio.RenameNoReplace(ctx, tmp, filepath.Join(dir, name), ""); err != nil {
		return err
	}
	return fsio.SyncDir(ctx, dir, "")
}
