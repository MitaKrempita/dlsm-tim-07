package transport

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
)

// Rules is the zero-value-ready registry shared by the admin handler and
// the outbound client in TEST_MODE. A nil registry never injects faults.
type Rules struct {
	mu      sync.Mutex
	entries []*entry // lexicographic token order, as for failpoints
}

type entry struct {
	token    string
	rule     Rule
	counters Counters
	deleted  chan struct{}
}

// Status exposes an activation only at the corresponding transport phase.
// In particular, a DROP_RESPONSE hit means the response was read.
type Status struct {
	ProtocolVersion int             `json:"protocolVersion"`
	Token           string          `json:"token"`
	State           failpoint.State `json:"state"`
	*Rule
	*Counters
}

type Counters struct {
	Hits                   int64                 `json:"hits"`
	TriggerCount           int64                 `json:"triggerCount"`
	LastMessageID          string                `json:"lastMessageId,omitempty"`
	LastRequestID          string                `json:"lastRequestId,omitempty"`
	LastTargetNodeID       string                `json:"lastTargetNodeId,omitempty"`
	LastRouteHop           int                   `json:"lastRouteHop"`
	LastMetadataRevision   uint64                `json:"lastMetadataRevision"`
	LastRemainingTimeoutMs int64                 `json:"lastRemainingTimeoutMs"`
	LastOperationID        *protocol.OperationID `json:"lastOperationId,omitempty"`
	LastOperationDigest    string                `json:"lastOperationDigest,omitempty"`
	LastCode               string                `json:"lastCode,omitempty"`
}

func (e *entry) status() Status {
	state := failpoint.StateArmed
	if e.counters.TriggerCount >= e.rule.MaxTriggers {
		state = failpoint.StateExhausted
	} else if e.counters.TriggerCount > 0 {
		state = failpoint.StateTriggered
	}
	// No pointers into an active rule escape the registry.
	r := e.rule
	if r.PartitionID != nil {
		r.PartitionID = new(*r.PartitionID)
	}
	if r.Epoch != nil {
		r.Epoch = new(*r.Epoch)
	}
	if r.OperationID != nil {
		r.OperationID = new(*r.OperationID)
	}
	counters := e.counters
	if counters.LastOperationID != nil {
		counters.LastOperationID = new(*counters.LastOperationID)
	}
	return Status{ProtocolVersion: protocol.Version, Token: e.token, State: state, Rule: &r, Counters: &counters}
}

func (r *Rules) findLocked(token string) (int, bool) {
	return slices.BinarySearchFunc(r.entries, token, func(e *entry, t string) int {
		return strings.Compare(e.token, t)
	})
}

// Put validates before replacing an existing rule. Replacement and deletion
// wake any deliveries delayed under the previous incarnation of the token.
func (r *Rules) Put(token string, body []byte) (Status, error) {
	if err := failpoint.ValidateToken(token); err != nil {
		return Status{}, err
	}
	spec, err := parseRule(body)
	if err != nil {
		return Status{}, err
	}
	e := &entry{token: token, rule: spec, deleted: make(chan struct{})}
	r.mu.Lock()
	defer r.mu.Unlock()
	i, found := r.findLocked(token)
	if found {
		close(r.entries[i].deleted)
		r.entries[i] = e
	} else {
		r.entries = slices.Insert(r.entries, i, e)
	}
	return e.status(), nil
}

func (r *Rules) Get(token string) Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, found := r.findLocked(token); found {
		return r.entries[i].status()
	}
	return Status{ProtocolVersion: protocol.Version, Token: token, State: failpoint.StateUnknown}
}

func (r *Rules) Delete(token string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	i, found := r.findLocked(token)
	if found {
		close(r.entries[i].deleted)
		r.entries = slices.Delete(r.entries, i, i+1)
	}
	return found
}

func (r *Rules) DeleteAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.entries {
		close(e.deleted)
	}
	r.entries = nil
}

type activation struct {
	token   string
	action  Action
	code    string
	delay   time.Duration
	deleted <-chan struct{}
}

// Count all matching arrivals, then activate at most one eligible rule per
// phase. Waiting and HTTP always happen outside the critical section.
func (r *Rules) hit(msg protocol.Request, phase string, code string) activation {
	if r == nil {
		return activation{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var active activation
	for _, e := range r.entries {
		if !e.rule.matches(msg, phase) {
			continue
		}
		e.counters.Hits++
		if active.action != "" || e.counters.Hits <= e.rule.AfterHits || e.counters.TriggerCount >= e.rule.MaxTriggers {
			continue
		}
		e.counters.TriggerCount++
		e.counters.LastMessageID = msg.MessageID
		e.counters.LastRequestID = msg.RequestID
		e.counters.LastTargetNodeID = msg.TargetNodeID
		e.counters.LastRouteHop = msg.RouteHop
		e.counters.LastMetadataRevision = msg.MetadataRevision
		e.counters.LastRemainingTimeoutMs = msg.RemainingTimeoutMs
		e.counters.LastOperationID = nil
		if msg.OperationID != nil {
			e.counters.LastOperationID = new(*msg.OperationID)
		}
		e.counters.LastOperationDigest = msg.OperationDigest
		e.counters.LastCode = code
		if e.rule.Action == ReturnError {
			e.counters.LastCode = e.rule.ErrorCode
		}
		active = activation{
			token: e.token, action: e.rule.Action, code: e.rule.ErrorCode, deleted: e.deleted,
			delay: time.Duration(e.rule.DelayMs) * time.Millisecond,
		}
	}
	return active
}

func (a activation) wait(ctx context.Context) error {
	if a.delay != 0 {
		timer := time.NewTimer(a.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-a.deleted:
		case <-ctx.Done():
		}
	}
	return ctx.Err()
}
