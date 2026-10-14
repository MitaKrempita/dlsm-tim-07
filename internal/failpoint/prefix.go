// Owner: Fića.
//
// prefix.go is the query for wal.after-record-prefix (spec §26.1;
// DESIGN.md, proposal pending Paja's agreement). Hit cannot return a byte
// count, so the WAL writer asks once per mutation frame, before writing:
//
//	pctx, n, ok := failpoint.RecordPrefix(ctx, len(frame))
//	if !ok {
//		fsio.WriteFull(ctx, f, frame, "wal.before-append")    // one write
//	} else {
//		fsio.WriteFull(ctx, f, frame[:n], "wal.before-append") // prefix
//		fsio.WriteFull(pctx, f, frame[n:], "wal.after-record-prefix")
//	}
//
// RecordPrefix is the only place that counts arrivals at
// wal.after-record-prefix (afterHits, maxTriggers, filters). The decision
// travels in pctx; the hook of the second write performs the action
// without counting again, so IO_ERROR fails the continuation and CRASH
// leaves exactly the prefix. Counting in Hit as well would shift the hit
// number by one.

package failpoint

import "context"

type prefixKey struct{}

// prefixDecision is a reserved activation of wal.after-record-prefix.
// used is guarded by Registry.mu.
type prefixDecision struct {
	reg         *Registry
	rl          *rule
	hit         int64
	prefixBytes int
	frameLength int
	used        bool
}

// RecordPrefix counts one arrival at wal.after-record-prefix for a frame
// of frameLength bytes. When a rule triggers it returns a context that
// carries the decision, the prefix length n in 1..frameLength-1, and
// true. A configured prefixBytes >= frameLength is clamped to
// frameLength-1, so the prefix is always strict; the token status and the
// log show the value actually used. A frame shorter than 2 bytes has no
// strict prefix and never triggers.
func (r *Registry) RecordPrefix(ctx context.Context, frameLength int) (context.Context, int, bool) {
	if r == nil || !r.testMode || r.armed.Load() == 0 || frameLength < 2 {
		return ctx, 0, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rl, hit := r.matchLocked(ctx, PrefixFailpoint)
	if rl == nil {
		return ctx, 0, false
	}
	n := *rl.spec.Parameters.PrefixBytes // required by Validate
	n = min(n, frameLength-1)
	rl.reserved++
	rl.pending++
	d := &prefixDecision{reg: r, rl: rl, hit: hit, prefixBytes: n, frameLength: frameLength}
	return context.WithValue(ctx, prefixKey{}, d), n, true
}

// hitPrefix performs the decision carried by ctx, once. Without a
// decision (no RecordPrefix, or one that did not trigger) it does
// nothing. A decision whose rule was deleted in between is dropped.
func (r *Registry) hitPrefix(ctx context.Context) error {
	d, _ := ctx.Value(prefixKey{}).(*prefixDecision)
	if d == nil || d.reg != r {
		return nil
	}
	r.mu.Lock()
	if d.used || d.rl.deleted {
		d.used = true
		r.mu.Unlock()
		return nil
	}
	d.used = true
	rl := d.rl
	rl.pending--
	rl.prefixBytes, rl.frameLength = d.prefixBytes, d.frameLength
	a := rl.activateLocked(d.hit)
	r.mu.Unlock()
	return r.perform(ctx, a)
}
