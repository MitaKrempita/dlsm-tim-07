package protocol

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"

	"dlsm/internal/record"
)

// LogValue ostavlja numeričku torku na žici i kanonski zapis u
// strukturiranim logovima (CP2 §14.1, §28.1).
func (id *OperationID) LogValue() slog.Value {
	if id == nil {
		return slog.AnyValue(nil)
	}
	return slog.StringValue(id.String())
}

const Version = 1

type MessageType string

const (
	MetadataLookup      MessageType = "METADATA_LOOKUP"
	RoutedMutation      MessageType = "ROUTED_MUTATION"
	RoutedGet           MessageType = "ROUTED_GET"
	PartitionScan       MessageType = "PARTITION_SCAN"
	ReplicationPrepare  MessageType = "REPLICATION_PREPARE"
	ReplicationCommit   MessageType = "REPLICATION_COMMIT"
	ReplicationProgress MessageType = "REPLICATION_PROGRESS"
)

func (m MessageType) Valid() bool {
	switch m {
	case MetadataLookup, RoutedMutation, RoutedGet, PartitionScan,
		ReplicationPrepare, ReplicationCommit, ReplicationProgress:
		return true
	}
	return false
}

// Value ima strogi Base64 format iz PI §18.1. omitzero izostavlja nil
// (DELETE), a prazan niz bajtova ostaje "" (PUT i uspešan GET).
type Value []byte

func (v *Value) UnmarshalJSON(data []byte) error {
	var encoded *string
	if err := json.Unmarshal(data, &encoded); err != nil || encoded == nil || strings.ContainsAny(*encoded, "\r\n") {
		return errors.New("protocol: expected Base64 string")
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(*encoded)
	if err != nil || len(decoded) > record.MaxValueLen {
		return errors.New("protocol: invalid Base64 value or length")
	}
	*v = decoded
	return nil
}

// Authority je pogled jedne particije dobijen iz potvrđenih metapodataka.
// Primalac ga pribavlja nezavisno od podataka iz zahteva.
type Authority struct {
	MetadataRevision uint64
	Epoch            uint64
	PrimaryNodeID    string
	ReplicaIDs       []string
}

// ValidStorageNodeID proverava statičko članstvo iz PI §15.2.
func ValidStorageNodeID(id string) bool {
	switch id {
	case "storage-1", "storage-2", "storage-3", "storage-4", "storage-5":
		return true
	}
	return false
}

func ValidMetadataNodeID(id string) bool {
	return id == "meta-1" || id == "meta-2" || id == "meta-3"
}

// Valid proverava oblik već potvrđenog pogleda. Ne izračunava dodelu
// iz formule kada servis metapodataka nije dostupan (CP2 §10.2).
func (a Authority) Valid() bool {
	if a.MetadataRevision == 0 || a.Epoch == 0 || len(a.ReplicaIDs) != 3 || !slices.Contains(a.ReplicaIDs, a.PrimaryNodeID) {
		return false
	}
	for i, replica := range a.ReplicaIDs {
		if !ValidStorageNodeID(replica) || slices.Contains(a.ReplicaIDs[:i], replica) {
			return false
		}
	}
	return true
}

type Assignment struct {
	PartitionID uint32   `json:"partitionId"`
	ReplicaIDs  []string `json:"replicaIds"`
	PrimaryID   string   `json:"primaryId"`
	Epoch       uint64   `json:"epoch"`
	State       string   `json:"state"`
}

// Bootstrap nosi jednu potpunu komandu za servis metapodataka (CP2 §9.1).
type Bootstrap struct {
	Command             string       `json:"command"`
	ClusterID           string       `json:"clusterId"`
	ConfigurationDigest string       `json:"configurationDigest"`
	PartitionCount      int          `json:"partitionCount"`
	ReplicationFactor   int          `json:"replicationFactor"`
	WriteQuorum         int          `json:"writeQuorum"`
	StorageNodeIDs      []string     `json:"storageNodeIds"`
	Partitions          []Assignment `json:"partitions"`
}

// Request čuva polja poruke u istom JSON objektu kao omotač iz PI §19.
// OperationID dodeljuje primarna replika, nikada ulazni čvor.
type Request struct {
	ProtocolVersion    int         `json:"protocolVersion"`
	MessageID          string      `json:"messageId"`
	RequestID          string      `json:"requestId"`
	SourceNodeID       string      `json:"sourceNodeId"`
	TargetNodeID       string      `json:"targetNodeId"`
	PartitionID        uint32      `json:"partitionId"`
	Epoch              uint64      `json:"epoch"`
	MessageType        MessageType `json:"messageType"`
	MetadataRevision   uint64      `json:"metadataRevision"`
	RouteHop           int         `json:"routeHop"`
	RemainingTimeoutMs int64       `json:"remainingTimeoutMs"`

	Kind            string       `json:"kind,omitempty"`
	Key             string       `json:"key,omitempty"`
	Value           Value        `json:"value,omitzero"`
	Start           string       `json:"start,omitempty"`
	End             string       `json:"end,omitempty"`
	Limit           int          `json:"limit,omitempty"`
	OperationID     *OperationID `json:"operationId,omitempty"`
	OperationDigest string       `json:"operationDigest,omitempty"`
	*Bootstrap
}

// Endpoint čuva i ključeve "." i ".." (bez čišćenja putanje).
// MetadataLookup pokriva servis metapodataka, a prisustvo bootstrap komande
// razlikuje upis od linearnog čitanja mape.
func (r Request) Endpoint() (method, path string) {
	base := fmt.Sprintf("/internal/v1/partitions/%d", r.PartitionID)
	switch r.MessageType {
	case MetadataLookup:
		if r.Bootstrap != nil {
			return "POST", "/internal/v1/metadata/bootstrap"
		}
		return "GET", "/internal/v1/metadata/map?consistency=linearizable"
	case RoutedMutation:
		return "POST", base + "/mutations"
	case RoutedGet:
		return "GET", fmt.Sprintf("%s/kv/%s?epoch=%d&metadataRevision=%d", base, url.PathEscape(r.Key), r.Epoch, r.MetadataRevision)
	case PartitionScan:
		return "POST", base + "/scan"
	case ReplicationPrepare:
		return "POST", base + "/replication/prepare"
	case ReplicationCommit:
		return "POST", base + "/replication/commit"
	case ReplicationProgress:
		return "GET", base + "/replication/progress"
	}
	return "", ""
}

// ScanResult ima polja podskeniranja iz CP2 §24. Provera digest-a i
// uređenosti stavki pripada koordinatoru koji zna očekivani opseg.
type ScanResult struct {
	CapturedCommitIndex  uint64     `json:"capturedCommitIndex"`
	CapturedAppliedIndex uint64     `json:"capturedAppliedIndex"`
	Start                string     `json:"start"`
	End                  string     `json:"end"`
	Limit                int        `json:"limit"`
	Count                int        `json:"count"`
	Complete             bool       `json:"complete"`
	Items                []ScanItem `json:"items"`
	ResultDigest         string     `json:"resultDigest"`
}

type ScanItem struct {
	Key   string `json:"key"`
	Value Value  `json:"value"`
}

// Response ponavlja identitet pokušaja čak i pri odbijanju. NodeID je
// stvarni primalac. Indeksi mogu biti nula i tada moraju biti na žici.
type Response struct {
	ProtocolVersion  int    `json:"protocolVersion"`
	MessageID        string `json:"messageId"`
	RequestID        string `json:"requestId"`
	NodeID           string `json:"nodeId"`
	PartitionID      uint32 `json:"partitionId"`
	Epoch            uint64 `json:"epoch"`
	MetadataRevision uint64 `json:"metadataRevision"`
	Code             string `json:"code"`
	Status           string `json:"status"`
	Message          string `json:"message,omitempty"`
	Retryable        bool   `json:"retryable"`

	OperationID              *OperationID `json:"operationId,omitempty"`
	OperationDigest          string       `json:"operationDigest,omitempty"`
	OperationState           string       `json:"operationState,omitempty"`
	QuorumReplicaIDs         []string     `json:"quorumReplicaIds,omitempty"`
	PreparedIndex            uint64       `json:"preparedIndex"`
	CommitIndex              uint64       `json:"commitIndex"`
	AppliedIndex             uint64       `json:"appliedIndex"`
	LogEnd                   int64        `json:"logEnd"`
	ObservedMutationSequence int64        `json:"observedMutationSequence"`
	Key                      string       `json:"key,omitempty"`
	Value                    Value        `json:"value,omitzero"`
	*ScanResult

	LeaderID            string       `json:"leaderId,omitempty"`
	ClusterID           string       `json:"clusterId,omitempty"`
	ConfigurationDigest string       `json:"configurationDigest,omitempty"`
	Consistency         string       `json:"consistency,omitempty"`
	PartitionCount      int          `json:"partitionCount,omitempty"`
	Partitions          []Assignment `json:"partitions,omitempty"`
}
