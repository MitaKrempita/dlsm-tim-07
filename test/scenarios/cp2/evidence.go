// Owner: Fića. CP2 §32.6. Join completed oracle checks with observations
// by node and token. A hit alone cannot create a passing row.
package cp2

import (
	"errors"
	"fmt"
	"strings"

	"dlsm/test/harness"
)

type boundary struct {
	Requirement string                 `json:"requirement"`
	Node        string                 `json:"nodeId,omitempty"`
	Token       string                 `json:"token,omitempty"`
	Partition   *uint32                `json:"partitionId,omitempty"`
	Operation   *harness.OperationID   `json:"operationId,omitempty"`
	Status      string                 `json:"statusFile,omitempty"`
	Hit         *harness.TokenStatus   `json:"activation,omitempty"`
	Release     *harness.TokenStatus   `json:"release,omitempty"`
	Network     *harness.NetworkStatus `json:"network,omitempty"`
	Retry       *harness.NetworkStatus `json:"retry,omitempty"`
	ModelDigest string                 `json:"modelDigest"`
	Oracle      string                 `json:"oracle"`
}

func (f *fixture) credit(b boundary) {
	b.ModelDigest = f.evidence.ModelDigest
	f.boundaries = append(f.boundaries, b)
	f.evidence.Coverage[b.Requirement]++
	f.record()
}

func (f *fixture) statusFile() string { return fmt.Sprintf("status-%03d.json", f.snapshots-1) }

func linkEvidence(rows []boundary, events []harness.Event, counts map[string]int) error {
	type key struct{ node, token string }
	seen := map[key]*boundary{}
	totals := map[string]int{}
	var problems error
	for i := range rows {
		b := &rows[i]
		k := key{b.Node, b.Token}
		if seen[k] != nil {
			return errors.New("repeated evidence token")
		}
		seen[k] = b
	}
	for _, event := range events {
		if fp := event.Failpoint; event.Kind == harness.EventFailpointEvident && fp != nil && fp.State != nil {
			if b := seen[key{fp.NodeID, fp.Token}]; b != nil {
				if b.Hit == nil {
					b.Hit = fp.State
				} else {
					b.Release = fp.State
				}
			}
		}
		if net := event.Network; event.Kind == harness.EventNetworkEvident && net != nil && net.Status != nil {
			if b := seen[key{net.NodeID, net.Token}]; b != nil {
				b.Network = net.Status
			}
			if token, ok := strings.CutSuffix(net.Token, ".retry"); ok {
				if b := seen[key{net.NodeID, token}]; b != nil {
					b.Retry = net.Status
				}
			}
		}
	}
	for i := range rows {
		b := &rows[i]
		if !b.valid() {
			b.Oracle = "INCOMPLETE"
			problems = errors.Join(problems, fmt.Errorf("incomplete %s evidence for %s %s", b.Requirement, b.Node, b.Token))
			continue
		}
		b.Oracle = "PASSED"
		totals[b.Requirement]++
	}
	for _, name := range campaignRequirements() {
		if counts[name] != totals[name] {
			problems = errors.Join(problems, fmt.Errorf("%s: %d validated rows for %d checks", name, totals[name], counts[name]))
			counts[name] = totals[name]
		}
	}
	return problems
}

func (b boundary) valid() bool {
	if b.Status == "" || !harness.ValidDigest(b.ModelDigest) {
		return false
	}
	if b.Requirement == "clean-restart" {
		return true
	}
	if b.Node == "" || b.Token == "" {
		return false
	}
	action, name, hook := strings.Cut(b.Requirement, ":")
	if hook {
		h := b.Hit
		if h == nil || h.Name != name || h.Action != action || h.Token != b.Token || !h.Reached() || h.TriggerCount != 1 {
			return false
		}
		if action == harness.ActionPause {
			r := b.Release
			if h.State != harness.TokenTriggered || h.PausedOperations == nil || *h.PausedOperations != 1 || h.PauseTimeouts == nil || *h.PauseTimeouts != 0 || r == nil || r.Token != b.Token || r.Name != name || r.Action != action ||
				(r.State != harness.TokenReleased && r.State != harness.TokenExhausted) || r.TriggerCount != 1 ||
				r.PausedOperations == nil || *r.PausedOperations != 0 || r.PauseTimeouts == nil || *r.PauseTimeouts != 0 {
				return false
			}
		}
		if strings.HasPrefix(name, "replication.journal.") && (h.LastJournalRecord == nil || b.Operation == nil || h.LastJournalRecord.OperationID != *b.Operation) {
			return false
		}
		if name != convergenceHook {
			return true
		}
		action = "DELAY_REQUEST"
	}
	n := b.Network
	if n == nil || n.Token != b.Token || n.Action != action || n.TriggerCount != 1 || n.SourceNodeID != b.Node ||
		n.LastRequestID == "" || n.LastTargetNodeID == "" || n.LastTargetNodeID != n.TargetNodeID || n.LastMessageID == "" || n.LastOperationID == nil || b.Operation == nil || *n.LastOperationID != *b.Operation || !harness.ValidDigest(n.LastOperationDigest) {
		return false
	}
	if action == "DROP_RESPONSE" || name == convergenceHook {
		r := b.Retry
		if r == nil || r.TriggerCount != 1 || r.SourceNodeID != b.Node || r.Token != b.Token+".retry" || r.LastMessageID == "" || r.LastMessageID == n.LastMessageID ||
			r.LastOperationID == nil || *r.LastOperationID != *b.Operation || r.LastOperationDigest != n.LastOperationDigest ||
			r.LastRequestID != n.LastRequestID || r.LastTargetNodeID != n.LastTargetNodeID {
			return false
		}
	}
	return true
}
