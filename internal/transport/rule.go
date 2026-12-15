package transport

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
)

type Action string

const (
	DropRequest      Action = "DROP_REQUEST"
	DropResponse     Action = "DROP_RESPONSE"
	DelayRequest     Action = "DELAY_REQUEST"
	DelayResponse    Action = "DELAY_RESPONSE"
	DuplicateRequest Action = "DUPLICATE_REQUEST"
	Reject           Action = "REJECT"

	// CP2-RTE-005 extension to PI §22: inject an authority conflict
	// for one public request before it can execute on the primary.
	ReturnError Action = "RETURN_ERROR"
)

const (
	request  = "REQUEST"
	response = "RESPONSE"
)

// Rule follows PI §22. Source/target always describe the original RPC.
// Direction picks the phase, including when the response travels back.
// peerId is the PI spelling for the target of this outbound RPC.
type Rule struct {
	Action       Action                `json:"action"`
	ErrorCode    string                `json:"errorCode,omitempty"`
	AfterHits    int64                 `json:"afterHits"`
	MaxTriggers  int64                 `json:"maxTriggers"`
	DelayMs      int64                 `json:"delayMs"`
	Direction    string                `json:"direction"`
	PeerID       string                `json:"peerId,omitempty"`
	SourceNodeID string                `json:"sourceNodeId,omitempty"`
	TargetNodeID string                `json:"targetNodeId,omitempty"`
	MessageType  protocol.MessageType  `json:"messageType,omitempty"`
	RequestID    string                `json:"requestId,omitempty"`
	PartitionID  *uint32               `json:"partitionId,omitempty"`
	Epoch        *uint64               `json:"epoch,omitempty"`
	OperationID  *protocol.OperationID `json:"operationId,omitempty"`
}

// All filter names are exact. Accepting a typo here would turn a targeted
// failure into a failure of the next unrelated RPC.
func parseRule(body []byte) (Rule, error) {
	fields, err := failpoint.DecodeObject(body, "network rule")
	if err != nil || !utf8.Valid(body) {
		return Rule{}, errors.New("network rule must be one UTF-8 JSON object with unique fields")
	}
	r := Rule{MaxTriggers: failpoint.DefaultMaxTriggers}
	for _, f := range []struct {
		key string
		dst any
	}{
		{"action", &r.Action}, {"errorCode", &r.ErrorCode}, {"afterHits", &r.AfterHits}, {"maxTriggers", &r.MaxTriggers},
		{"delayMs", &r.DelayMs}, {"direction", &r.Direction},
		{"peerId", &r.PeerID}, {"sourceNodeId", &r.SourceNodeID}, {"targetNodeId", &r.TargetNodeID},
		{"messageType", &r.MessageType}, {"requestId", &r.RequestID},
		{"partitionId", &r.PartitionID}, {"epoch", &r.Epoch}, {"operationId", &r.OperationID},
	} {
		raw, ok := fields[f.key]
		if !ok {
			continue
		}
		if string(raw) == "null" || string(raw) == `""` || json.Unmarshal(raw, f.dst) != nil {
			return Rule{}, fmt.Errorf("invalid network rule field %s", f.key)
		}
		if f.key == "operationId" {
			id, err := failpoint.DecodeObject(raw, f.key)
			if err != nil || len(id) != 3 || id["partitionId"] == nil || string(id["partitionId"]) == "null" ||
				id["epoch"] == nil || id["partitionSequence"] == nil || r.OperationID.Validate() != nil {
				return Rule{}, errors.New("operationId must be a valid partitionId, epoch and partitionSequence")
			}
		}
		delete(fields, f.key)
	}
	if len(fields) > 0 {
		return Rule{}, errors.New("unknown network rule field")
	}
	phase := request
	switch r.Action {
	case DelayResponse, DropResponse:
		phase = response
	case DelayRequest, DropRequest, DuplicateRequest, Reject:
	case ReturnError:
		if r.RequestID == "" || (r.MessageType != protocol.RoutedMutation && r.MessageType != protocol.RoutedGet) ||
			(r.ErrorCode != protocol.CodeNotPrimary && r.ErrorCode != protocol.CodeStaleEpoch) || r.OperationID != nil {
			return Rule{}, errors.New("RETURN_ERROR requires requestId, ROUTED_MUTATION or ROUTED_GET, NOT_PRIMARY or STALE_EPOCH and no operationId")
		}
	default:
		return Rule{}, errors.New("unknown network action")
	}
	if r.Action != ReturnError && r.ErrorCode != "" {
		return Rule{}, errors.New("errorCode requires RETURN_ERROR")
	}
	if r.Direction != "" && r.Direction != phase {
		return Rule{}, errors.New("direction must agree with network action")
	}
	r.Direction = phase
	if r.AfterHits < 0 || r.MaxTriggers < 1 {
		return Rule{}, errors.New("afterHits must be nonnegative and maxTriggers positive")
	}
	delay := r.Action == DelayRequest || r.Action == DelayResponse
	if r.DelayMs < 0 || r.DelayMs > math.MaxInt32 || delay != (r.DelayMs > 0) {
		return Rule{}, errors.New("delayMs must be 1..2147483647 for delays and zero otherwise")
	}
	if r.MessageType != "" && !r.MessageType.Valid() {
		return Rule{}, errors.New("unknown messageType")
	}
	for _, id := range []string{r.RequestID, r.PeerID, r.SourceNodeID, r.TargetNodeID} {
		if id != "" && !failpoint.ValidRequestID(id) {
			return Rule{}, errors.New("invalid network rule identifier")
		}
	}
	if r.PeerID != "" && r.TargetNodeID != "" && r.PeerID != r.TargetNodeID {
		return Rule{}, errors.New("peerId and targetNodeId disagree")
	}
	if r.PartitionID != nil && *r.PartitionID >= protocol.PartitionCount {
		return Rule{}, errors.New("partitionId must be 0..15")
	}
	if id := r.OperationID; id != nil {
		if (r.PartitionID != nil && *r.PartitionID != id.PartitionID) || (r.Epoch != nil && *r.Epoch != id.Epoch) {
			return Rule{}, errors.New("operationId disagrees with partitionId or epoch")
		}
	}
	return r, nil
}

func (r Rule) matches(msg protocol.Request, phase string) bool {
	return r.Direction == phase &&
		(r.PeerID == "" || r.PeerID == msg.TargetNodeID) &&
		(r.TargetNodeID == "" || r.TargetNodeID == msg.TargetNodeID) &&
		(r.SourceNodeID == "" || r.SourceNodeID == msg.SourceNodeID) &&
		(r.MessageType == "" || r.MessageType == msg.MessageType) &&
		(r.RequestID == "" || r.RequestID == msg.RequestID) &&
		(r.PartitionID == nil || *r.PartitionID == msg.PartitionID) &&
		(r.Epoch == nil || *r.Epoch == msg.Epoch) &&
		(r.OperationID == nil || (msg.OperationID != nil && *r.OperationID == *msg.OperationID))
}
