// Owner: Fića.
//
// context.go carries the attributes that rule filters match against
// (File 01 §21.1). The HTTP layer attaches them to the request context;
// hooks only pass the context on. An arrival without a partition in ctx
// takes the registry's DefaultPartitionID (0 in the standalone profile).
// An attribute that is neither attached nor defaulted never matches a
// filter on it, and an omitted filter accepts anything, so partitionId 0
// is a real value and never stands for "absent".

package failpoint

import (
	"context"

	"dlsm/internal/protocol"
)

type requestIDKey struct{}

type partitionIDKey struct{}

type operationIDKey struct{}
type recordTypeKey struct{}

// RouteSnapshot records only the routing decision taken before forwarding.
// It owns no reference to the live map or to the mutation.
type RouteSnapshot struct {
	RequestID        string `json:"requestId"`
	PartitionID      uint32 `json:"partitionId"`
	MetadataRevision uint64 `json:"metadataRevision"`
	Epoch            uint64 `json:"epoch"`
	PrimaryNodeID    string `json:"primaryNodeId"`
}

type routeKey struct{}

func WithRouteSnapshot(ctx context.Context, req protocol.Request) context.Context {
	return context.WithValue(ctx, routeKey{}, RouteSnapshot{
		RequestID: req.RequestID, PartitionID: req.PartitionID, MetadataRevision: req.MetadataRevision,
		Epoch: req.Epoch, PrimaryNodeID: req.TargetNodeID,
	})
}

// JournalRecord is a snapshot at the journal hook. BytesWritten reports
// writes completed before this hook. Only successful Sync proves Forced.
type JournalRecord struct {
	Offset          int64                `json:"offset"`
	Length          int                  `json:"length"`
	RecordType      string               `json:"recordType"`
	OperationID     protocol.OperationID `json:"operationId"`
	OperationDigest string               `json:"operationDigest"`
	BytesWritten    int                  `json:"bytesWritten"`
	Forced          bool                 `json:"forced"`
}

type journalKey struct{}

// WithJournalRecord copies the observation before the next storage call.
// Neither the encoded frame nor the user's key or value is retained.
func WithJournalRecord(ctx context.Context, record JournalRecord) context.Context {
	return context.WithValue(ctx, journalKey{}, record)
}

// WithOperationID attaches the replicated operation, including its partition.
func WithOperationID(ctx context.Context, id protocol.OperationID) context.Context {
	return context.WithValue(WithPartitionID(ctx, int(id.PartitionID)), operationIDKey{}, id)
}

// WithRecordType scopes the journal filter to one append, since a single
// COMMIT request can produce both COMMIT and APPLIED records.
func WithRecordType(ctx context.Context, kind string) context.Context {
	return context.WithValue(ctx, recordTypeKey{}, kind)
}

// WithRequestID returns ctx carrying the operation's X-Request-Id, used by
// the requestId filter and by failpoint logs.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// WithPartitionID returns ctx carrying the partition the operation
// belongs to (0 in the standalone profile).
func WithPartitionID(ctx context.Context, p int) context.Context {
	return context.WithValue(ctx, partitionIDKey{}, p)
}

// RequestID returns the request ID attached to ctx, if any.
func RequestID(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(requestIDKey{}).(string)
	return id, ok
}

// PartitionID returns the partition attached to ctx, if any.
func PartitionID(ctx context.Context) (int, bool) {
	p, ok := ctx.Value(partitionIDKey{}).(int)
	return p, ok
}

// match reports whether the attributes in ctx pass every filter that f
// sets. The registry supplies the receiving process identity.
func (f Filters) match(ctx context.Context, r *Registry) bool {
	if f.NodeID != nil && *f.NodeID != r.nodeID {
		return false
	}
	if f.OperationID != nil {
		if id, ok := ctx.Value(operationIDKey{}).(protocol.OperationID); !ok || id != *f.OperationID {
			return false
		}
	}
	if f.RecordType != nil {
		if kind, ok := ctx.Value(recordTypeKey{}).(string); !ok || kind != *f.RecordType {
			return false
		}
	}
	if f.RequestID != nil {
		if id, ok := RequestID(ctx); !ok || id != *f.RequestID {
			return false
		}
	}
	if f.PartitionID != nil {
		if p, ok := r.partitionID(ctx); !ok || p != *f.PartitionID {
			return false
		}
	}
	return true
}
