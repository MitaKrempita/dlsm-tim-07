package node

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"dlsm/internal/metadata"
	"dlsm/internal/protocol"
)

func TestInitializedVolumeDoesNotRecreateMissingPartition(t *testing.T) {
	root := t.TempDir()
	cmd := metadata.Initial()
	view := protocol.Response{ClusterID: cmd.ClusterID, ConfigurationDigest: cmd.ConfigurationDigest, Partitions: cmd.Partitions}
	identity, parts, fresh, err := checkLayout(root, "storage-4", view)
	if err != nil || !fresh || len(parts) != 9 {
		t.Fatalf("fresh layout: %v, %v, %d", err, fresh, len(parts))
	}
	base := filepath.Join(root, "partitions")
	if err := os.Mkdir(base, 0755); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "node.json"), data, 0644); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = checkLayout(root, "storage-4", view)
	var layout *LayoutError
	if !errors.As(err, &layout) || layout.Code != protocol.CodePartitionDataMismatch {
		t.Fatalf("missing partition: %v", err)
	}
	missing := filepath.Join(base, directoryName(parts[0].PartitionID))
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing partition recreated: %v", err)
	}
}
