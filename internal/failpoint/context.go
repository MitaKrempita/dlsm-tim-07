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

import "context"

type requestIDKey struct{}

type partitionIDKey struct{}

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
// sets; partition resolves the arrival's partition (Registry.partitionID).
func (f Filters) match(ctx context.Context, partition func(context.Context) (int, bool)) bool {
	if f.RequestID != nil {
		if id, ok := RequestID(ctx); !ok || id != *f.RequestID {
			return false
		}
	}
	if f.PartitionID != nil {
		if p, ok := partition(ctx); !ok || p != *f.PartitionID {
			return false
		}
	}
	return true
}
