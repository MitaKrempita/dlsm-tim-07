package protocol

import (
	"encoding/json"
	"errors"

	"dlsm/internal/record"
)

var errInvalidResponse = errors.New("protocol: inconsistent response envelope")

// Prvi unos mape mora imenovati particiju 0, čak i kada je na poziciji 0.
func (a *Assignment) UnmarshalJSON(data []byte) error {
	type plain Assignment
	var result plain
	wire := struct {
		*plain
		PartitionID *uint32 `json:"partitionId"`
	}{plain: &result}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if wire.PartitionID == nil {
		return errors.New("protocol: missing partitionId in assignment")
	}
	result.PartitionID = *wire.PartitionID
	*a = Assignment(result)
	return nil
}

// UnmarshalJSON razlikuje obaveznu particiju nula od izostavljenog polja.
// Isto važi za jednaka nulta napredovanja pri čitanju prazne baze.
func (res *Response) UnmarshalJSON(data []byte) error {
	type plain Response
	var result plain
	wire := struct {
		*plain
		OperationID *struct {
			PartitionID       *uint32 `json:"partitionId"`
			Epoch             *uint64 `json:"epoch"`
			PartitionSequence *uint64 `json:"partitionSequence"`
		} `json:"operationId"`
		ObservedMutationSequence *int64  `json:"observedMutationSequence"`
		PartitionID              *uint32 `json:"partitionId"`
		Epoch                    *uint64 `json:"epoch"`
		PreparedIndex            *uint64 `json:"preparedIndex"`
		CommitIndex              *uint64 `json:"commitIndex"`
		AppliedIndex             *uint64 `json:"appliedIndex"`
		LogEnd                   *int64  `json:"logEnd"`
		CapturedCommitIndex      *uint64 `json:"capturedCommitIndex"`
		CapturedAppliedIndex     *uint64 `json:"capturedAppliedIndex"`
		Count                    *int    `json:"count"`
		Retryable                *bool   `json:"retryable"`
	}{plain: &result}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if wire.PartitionID == nil || wire.Epoch == nil {
		return errInvalidResponse
	}
	if wire.Retryable != nil {
		result.Retryable = *wire.Retryable
	} else if HTTPStatus(result.Code) >= 400 {
		return errInvalidResponse
	}
	if id := wire.OperationID; id != nil {
		if id.PartitionID == nil || id.Epoch == nil || id.PartitionSequence == nil {
			return errInvalidResponse
		}
		result.OperationID = &OperationID{PartitionID: *id.PartitionID, Epoch: *id.Epoch, PartitionSequence: *id.PartitionSequence}
	}
	result.PartitionID = *wire.PartitionID
	result.Epoch = *wire.Epoch
	if result.ScanResult != nil {
		if wire.CapturedCommitIndex == nil || wire.CapturedAppliedIndex == nil || wire.Count == nil {
			return errInvalidResponse
		}
		result.CapturedCommitIndex = *wire.CapturedCommitIndex
		result.CapturedAppliedIndex = *wire.CapturedAppliedIndex
		result.Count = *wire.Count
	}
	if wire.ObservedMutationSequence != nil {
		if *wire.ObservedMutationSequence < 0 {
			return errInvalidResponse
		}
		result.ObservedMutationSequence = *wire.ObservedMutationSequence
	} else if result.Code == CodeNotFound || result.Value != nil {
		return errInvalidResponse
	}
	if wire.CommitIndex != nil && wire.AppliedIndex != nil {
		result.CommitIndex = *wire.CommitIndex
		result.AppliedIndex = *wire.AppliedIndex
	} else if result.Code == CodeNotFound || (HTTPStatus(result.Code) == 200 && result.ClusterID == "" && result.ScanResult == nil) {
		return errInvalidResponse
	}
	// Kod OK bez vrednosti, mape ili podskeniranja nosi napredak replike.
	// Kod COMMITTED primarne se razlikuje po kvorumu (CP2 §19, §21).
	if wire.PreparedIndex != nil && wire.LogEnd != nil {
		result.PreparedIndex = *wire.PreparedIndex
		result.LogEnd = *wire.LogEnd
	} else if HTTPStatus(result.Code) == 200 && result.Value == nil && result.ClusterID == "" &&
		result.ScanResult == nil && len(result.QuorumReplicaIDs) == 0 {
		return errInvalidResponse
	}
	*res = Response(result)
	return nil
}

// Validate proverava da odgovor pripada tačno jednom pokušaju. Potvrđena
// mapa, sastav kvoruma i digest mutacije proveravaju se u ruteru, a digest
// podskeniranja u koordinatoru (CP2 §19, §25).
func (res Response) Validate(req Request, httpStatus int) error {
	if res.ProtocolVersion != Version || res.MessageID != req.MessageID || res.RequestID != req.RequestID ||
		res.NodeID != req.TargetNodeID || res.PartitionID != req.PartitionID || res.Epoch != req.Epoch ||
		httpStatus == 0 || HTTPStatus(res.Code) != httpStatus {
		return errInvalidResponse
	}
	if req.MessageType != MetadataLookup && res.MetadataRevision != req.MetadataRevision {
		return errInvalidResponse
	}
	if httpStatus != 200 {
		if res.Value != nil || res.ScanResult != nil || res.Status == "OK" || len(res.QuorumReplicaIDs) > 0 {
			return errInvalidResponse
		}
		if httpStatus == 307 && (req.MessageType != MetadataLookup || !res.Retryable ||
			!ValidMetadataNodeID(res.LeaderID) || res.LeaderID == req.TargetNodeID) {
			return errInvalidResponse
		}
		if httpStatus >= 400 && (res.Status != "ERROR" || res.Message == "") {
			return errInvalidResponse
		}
		if !res.validErrorOperation(req) {
			return errInvalidResponse
		}
		if res.Code != CodeNotFound {
			return nil
		}
	} else if res.Status == "ERROR" || (res.ScanResult != nil && req.MessageType != PartitionScan) ||
		(res.Value != nil && req.MessageType != RoutedGet) || (res.ClusterID != "" && req.MessageType != MetadataLookup) ||
		(len(res.QuorumReplicaIDs) != 0 && req.MessageType != RoutedMutation) {
		return errInvalidResponse
	}
	switch req.MessageType {
	case MetadataLookup:
		if !res.validMetadata(req) {
			return errInvalidResponse
		}
	case ReplicationProgress:
		if !res.validProgress(req) {
			return errInvalidResponse
		}
	case RoutedGet:
		if res.Code != CodeOK && res.Code != CodeNotFound || res.CommitIndex != res.AppliedIndex || res.ObservedMutationSequence < 0 ||
			(res.Code == CodeOK && res.Value == nil) || (res.Key != "" && res.Key != req.Key) {
			return errInvalidResponse
		}
	case RoutedMutation:
		if res.Code != CodeCommitted || !res.validOperation(req) || len(res.QuorumReplicaIDs) < 2 ||
			res.AppliedIndex < res.OperationID.PartitionSequence || res.AppliedIndex > res.CommitIndex {
			return errInvalidResponse
		}
	case PartitionScan:
		if res.Code != CodeOK || res.ScanResult == nil || !res.Complete || res.Items == nil ||
			res.Count != len(res.Items) || res.CapturedAppliedIndex != res.CapturedCommitIndex ||
			res.Start != req.Start || res.End != req.End || res.Limit != req.Limit || res.Count > req.Limit {
			return errInvalidResponse
		}
		if _, err := ParseDigest(res.ResultDigest); err != nil {
			return errInvalidResponse
		}
		for _, item := range res.Items {
			if item.Value == nil || !record.ValidKey([]byte(item.Key)) {
				return errInvalidResponse
			}
		}
	case ReplicationPrepare, ReplicationCommit:
		if !res.validAck(req) {
			return errInvalidResponse
		}
	default:
		return errInvalidResponse
	}
	return nil
}

// Greška replikacije mora identifikovati operaciju iz zahteva. Pri
// konfliktu primalac vraća originalni digest koji se sme razlikovati.
// Greška nadležnosti pre prijema mutacije ne sme nositi dodeljeni ID.
func (res Response) validErrorOperation(req Request) bool {
	if req.OperationID != nil {
		if res.OperationID == nil || *res.OperationID != *req.OperationID {
			return false
		}
	} else if res.OperationID != nil {
		if req.MessageType != RoutedMutation || res.OperationID.Validate() != nil ||
			res.OperationID.PartitionID != req.PartitionID || res.OperationID.Epoch != req.Epoch {
			return false
		}
		switch res.Code {
		case CodeNotPrimary, CodeStaleEpoch, CodeMetadataRevisionMismatch:
			return false
		}
	}
	if res.Code == CodeOperationConflict {
		return req.OperationID != nil && res.validOperation(req)
	}
	return res.OperationDigest == "" || (res.validOperation(req) &&
		(req.OperationDigest == "" || req.OperationDigest == res.OperationDigest))
}

func (res Response) validOperation(req Request) bool {
	id := res.OperationID
	_, err := ParseDigest(res.OperationDigest)
	return err == nil && id != nil && id.Validate() == nil && id.PartitionID == req.PartitionID && id.Epoch == req.Epoch
}

// Odgovor bez stanja konkretne operacije dozvoljen je kada nema upita za
// ID ili kada uzastopni pripremljeni prefiks još nije stigao do tog ID-ja.
func (res Response) validProgress(req Request) bool {
	if res.Code != CodeOK || res.AppliedIndex > res.CommitIndex || res.CommitIndex > res.PreparedIndex || res.LogEnd < 0 {
		return false
	}
	id := req.OperationID
	if id != nil && (id.Validate() != nil || id.PartitionID != req.PartitionID || id.Epoch != req.Epoch) {
		return false
	}
	if id == nil || id.PartitionSequence > res.PreparedIndex {
		return res.OperationID == nil && res.OperationDigest == "" && res.OperationState == ""
	}
	if res.OperationID == nil || *res.OperationID != *id {
		return false
	}
	if _, err := ParseDigest(res.OperationDigest); err != nil {
		return false
	}
	switch {
	case id.PartitionSequence <= res.AppliedIndex:
		return res.OperationState == "APPLIED"
	case id.PartitionSequence <= res.CommitIndex:
		return res.OperationState == "COMMITTED"
	default:
		return res.OperationState == "PREPARED"
	}
}

func (res Response) validAck(req Request) bool {
	if req.OperationID == nil || !res.validOperation(req) || *res.OperationID != *req.OperationID ||
		res.OperationDigest != req.OperationDigest || res.LogEnd <= 0 ||
		res.AppliedIndex > res.CommitIndex || res.CommitIndex > res.PreparedIndex {
		return false
	}
	seq := res.OperationID.PartitionSequence
	switch res.Code {
	case CodePrepared, CodeAlreadyPrepared:
		return req.MessageType == ReplicationPrepare && res.PreparedIndex >= seq && res.CommitIndex < seq
	case CodeAlreadyCommitted:
		return req.MessageType == ReplicationPrepare && res.CommitIndex >= seq && res.AppliedIndex < seq
	case CodeCommitted:
		return req.MessageType == ReplicationCommit && res.AppliedIndex >= seq
	case CodeAlreadyApplied:
		return res.AppliedIndex >= seq
	}
	return false
}

// Potpunu proveru pojedinačnih dodela radi metaclient pre zamene mape.
func (res Response) validMetadata(req Request) bool {
	if res.ClusterID == "" || !ValidMetadataNodeID(res.LeaderID) || res.MetadataRevision == 0 {
		return false
	}
	if _, err := ParseDigest(res.ConfigurationDigest); err != nil {
		return false
	}
	if req.Bootstrap != nil {
		return (res.Code == CodeOK || res.Code == CodeBootstrapped || res.Code == CodeAlreadyBootstrapped) &&
			res.ClusterID == req.ClusterID && res.ConfigurationDigest == req.ConfigurationDigest
	}
	if res.Code != CodeOK || res.Consistency != "LINEARIZABLE" ||
		res.PartitionCount != PartitionCount {
		return false
	}
	return ValidAssignments(res.MetadataRevision, res.Partitions)
}

// ValidAssignments checks the shape of a complete ordered snapshot. Only
// the metadata client can establish that it is committed.
func ValidAssignments(revision uint64, partitions []Assignment) bool {
	if len(partitions) != PartitionCount {
		return false
	}
	for i, p := range partitions {
		a := Authority{MetadataRevision: revision, Epoch: p.Epoch, PrimaryNodeID: p.PrimaryID, ReplicaIDs: p.ReplicaIDs}
		if int(p.PartitionID) != i || p.State != "ACTIVE" || !a.Valid() {
			return false
		}
	}
	return true
}
