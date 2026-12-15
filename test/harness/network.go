package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

const networkRulesPath = "/admin/v1/network-rules"

// NetworkRule is the test-side PI §22 body. A nil filter is a wildcard.
type NetworkRule struct {
	Action       string       `json:"action"`
	ErrorCode    string       `json:"errorCode,omitempty"`
	PeerID       string       `json:"peerId,omitempty"`
	SourceNodeID string       `json:"sourceNodeId,omitempty"`
	TargetNodeID string       `json:"targetNodeId,omitempty"`
	Direction    string       `json:"direction,omitempty"`
	MessageType  string       `json:"messageType,omitempty"`
	PartitionID  *uint32      `json:"partitionId,omitempty"`
	Epoch        *uint64      `json:"epoch,omitempty"`
	OperationID  *OperationID `json:"operationId,omitempty"`
	RequestID    string       `json:"requestId,omitempty"`
	AfterHits    int64        `json:"afterHits"`
	MaxTriggers  int64        `json:"maxTriggers,omitempty"`
	DelayMs      int64        `json:"delayMs"`
}

type NetworkStatus struct {
	Token                  string       `json:"token"`
	State                  string       `json:"state"`
	Hits                   int64        `json:"hits"`
	TriggerCount           int64        `json:"triggerCount"`
	LastCode               string       `json:"lastCode,omitempty"`
	LastRequestID          string       `json:"lastRequestId,omitempty"`
	LastTargetNodeID       string       `json:"lastTargetNodeId,omitempty"`
	LastMessageID          string       `json:"lastMessageId,omitempty"`
	LastRouteHop           int          `json:"lastRouteHop"`
	LastMetadataRevision   uint64       `json:"lastMetadataRevision"`
	LastRemainingTimeoutMs int64        `json:"lastRemainingTimeoutMs"`
	LastOperationID        *OperationID `json:"lastOperationId,omitempty"`
	LastOperationDigest    string       `json:"lastOperationDigest,omitempty"`
	NetworkRule
}

type NetworkEvent struct {
	NodeID string         `json:"nodeId"`
	Token  string         `json:"token"`
	Rule   *NetworkRule   `json:"rule,omitempty"`
	Status *NetworkStatus `json:"status,omitempty"`
}

func (c *Client) networkCall(ctx context.Context, token string, req Request, out any) (*Result, error) {
	if c.cluster == nil || !validToken(token) {
		return nil, fmt.Errorf("harness: network rule requires a cluster client and valid token")
	}
	req.Path = networkRulesPath + "/" + token
	return c.adminCall(ctx, req, out)
}

func (c *Client) ArmNetworkRule(ctx context.Context, token string, rule NetworkRule) (*Result, error) {
	body, err := json.Marshal(rule)
	if err != nil {
		return nil, err
	}
	var status NetworkStatus
	res, err := c.networkCall(ctx, token, Request{Method: http.MethodPut, Body: body, Op: "NETWORK_RULE_PUT"}, &status)
	if err != nil {
		return res, err
	}
	if status.Token != token || status.State != TokenArmed || status.Action != rule.Action || status.TriggerCount != 0 {
		return res, fmt.Errorf("harness: network rule %q was not armed", token)
	}
	c.trace.add(Event{Kind: EventNetworkArm, Subcase: c.subcase,
		Network: &NetworkEvent{NodeID: c.cluster.NodeID, Token: token, Rule: &status.NetworkRule}})
	return res, nil
}

func (c *Client) NetworkRuleStatus(ctx context.Context, token string) (NetworkStatus, *Result, error) {
	return c.networkRuleStatus(ctx, token, false)
}

func (c *Client) networkRuleStatus(ctx context.Context, token string, quiet bool) (NetworkStatus, *Result, error) {
	var status NetworkStatus
	res, err := c.networkCall(ctx, token, Request{Method: http.MethodGet, Op: "NETWORK_RULE_GET", quiet: quiet}, &status)
	if err == nil && status.Token != token {
		err = fmt.Errorf("harness: network status belongs to another token")
	}
	return status, res, err
}

// WaitNetworkRule records evidence at the transport boundary, including
// the specific message ID. A delay expiring is never the oracle.
func WaitNetworkRule(ctx context.Context, c *Client, token string, minTriggers int64) (NetworkStatus, error) {
	var last NetworkStatus
	err := poll(ctx, c, nil, "network-rule", token, func(ctx context.Context) (bool, string, error) {
		st, res, err := c.networkRuleStatus(ctx, token, true)
		if err != nil {
			if res == nil || res.Outcome == OutcomeResponse {
				return false, "", err
			}
			return false, errOutcome(res, err), nil
		}
		last = st
		if st.State == TokenUnknown {
			return false, st.State, fmt.Errorf("harness: network token %s is UNKNOWN", token)
		}
		reached := (st.State == TokenTriggered || st.State == TokenExhausted) &&
			st.TriggerCount >= max(1, minTriggers) && st.LastMessageID != ""
		return reached, fmt.Sprintf("%s triggers=%d", st.State, st.TriggerCount), nil
	})
	if err == nil {
		evidence := last
		if last.LastOperationID != nil {
			evidence.LastOperationID = new(*last.LastOperationID)
		}
		if last.OperationID != nil {
			evidence.OperationID = new(*last.OperationID)
		}
		if last.PartitionID != nil {
			evidence.PartitionID = new(*last.PartitionID)
		}
		if last.Epoch != nil {
			evidence.Epoch = new(*last.Epoch)
		}
		c.trace.add(Event{Kind: EventNetworkEvident, Subcase: c.subcase,
			Network: &NetworkEvent{NodeID: c.cluster.NodeID, Token: token, Status: &evidence}})
	}
	return last, err
}

func (c *Client) DeleteNetworkRule(ctx context.Context, token string) (*Result, error) {
	return c.networkCall(ctx, token, Request{Method: http.MethodDelete, Op: "NETWORK_RULE_DELETE"}, nil)
}

func (c *Client) DeleteAllNetworkRules(ctx context.Context) (*Result, error) {
	return c.adminCall(ctx, Request{Method: http.MethodDelete, Path: networkRulesPath, Op: "NETWORK_RULE_DELETE_ALL"}, nil)
}
