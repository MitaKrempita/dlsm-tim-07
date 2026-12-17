package main

import (
	"context"
	"errors"

	"dlsm/internal/dscan"
	"dlsm/internal/httpapi"
	"dlsm/internal/metaclient"
	"dlsm/internal/node"
	"dlsm/internal/partition"
	"dlsm/internal/protocol"
	"dlsm/internal/replication"
)

// Reads and the distributed scan (area E) on the storage runtime: one
// `dscan.Replica` per locally primary partition serves ROUTED_GET and
// PARTITION_SCAN from `Handle`, and one `dscan.Coordinator` serves the public
// SCAN through `Scan` (CP2 §23–§25). Backups never answer reads (§23.1).

// metadataViews adapts the metadata cache to dscan.Views: the current view
// without a lock, and at most one bounded refresh per public request through
// the known leader (CP2 §10.2, §15.1 step 7).
type metadataViews struct{ n *storageRuntime }

func (v metadataViews) Current(context.Context) (dscan.View, error) {
	view := v.n.client.Current()
	if view == nil {
		return nil, errors.New("metadata view not available")
	}
	return view, nil
}

func (v metadataViews) Refresh(ctx context.Context) (dscan.View, error) {
	target := "meta-1"
	if view := v.n.client.Current(); view != nil {
		target = view.Response().LeaderID
	}
	view, err := v.n.client.Refresh(ctx, v.n.request(target))
	if err != nil {
		return nil, err
	}
	return view, nil
}

var _ dscan.View = (*metaclient.View)(nil)

// recoveredBarrier is the read barrier of a primary replica until the primary
// protocol (area D) publishes a live one: without a mutation path in this
// process the recovered log state cannot change, so the pair is exact. An
// unequal pair (unresolved recovery) fails the read as PARTITION_NOT_APPLIED
// instead of waiting for progress that cannot come (CP2 §23.2 step 2).
type recoveredBarrier struct{ state replication.Reconciliation }

func (b recoveredBarrier) Capture(context.Context) (dscan.Captured, func(), error) {
	c := dscan.Captured{CommitIndex: b.state.State.CommitIndex, AppliedIndex: b.state.State.AppliedIndex}
	if c.CommitIndex != c.AppliedIndex {
		return c, nil, &dscan.BarrierError{Err: context.DeadlineExceeded}
	}
	return c, func() {}, nil
}

// newReader builds the read side of a locally primary replica.
func (n *storageRuntime) newReader(replica *node.Replica) *dscan.Replica {
	return &dscan.Replica{PartitionID: replica.Assignment.PartitionID, Source: replica.Engine, Getter: replica.Engine,
		Barrier: recoveredBarrier{state: replica.Recovered}, PartitionOf: partition.OfBytes, Received: n.counters}
}

// coordinator is the scatter–gather coordinator of this ingress node; the
// local primary path and the forwarded path share `Handle` (CP2 §15).
func (n *storageRuntime) coordinator() *dscan.Coordinator {
	return &dscan.Coordinator{NodeID: n.cfg.NodeID, Views: metadataViews{n}, Primary: n.Handle, Forward: n.transport.Do,
		PartitionOf: partition.OfBytes, Counters: n.counters}
}

// handleRead serves ROUTED_GET and PARTITION_SCAN for a locally primary
// partition; the envelope, authority and hop were checked by the caller.
func (n *storageRuntime) handleRead(ctx context.Context, req protocol.Request) protocol.Response {
	if r := n.readers[req.PartitionID]; r != nil {
		return r.Handle(ctx, req)
	}
	return protocol.Response{Code: protocol.CodeNotPrimary, RequestID: req.RequestID, PartitionID: req.PartitionID, Epoch: req.Epoch, MetadataRevision: req.MetadataRevision}
}

func (n *storageRuntime) scan(ctx context.Context, start, end string, limit int) (httpapi.ScanResult, string) {
	items, epochs, failed, code := n.coordinator().ScanPublic(ctx, start, end, limit)
	res := httpapi.ScanResult{FailedPartitionIDs: failed, Epochs: epochs}
	if code != "" {
		return res, code
	}
	res.Items = make([]httpapi.ScanEntry, len(items))
	for i, it := range items {
		res.Items[i] = httpapi.ScanEntry{Key: string(it.Key), Value: it.Value}
	}
	return res, ""
}
