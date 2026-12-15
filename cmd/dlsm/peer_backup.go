package main

import (
	"context"
	"errors"
	"time"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/replication"
	"dlsm/internal/replog"
	"dlsm/internal/stats"
)

// backupPeer is one partition's adapter for httpapi.Peer.Handle. The
// partition owner supplies its replication mutex, admission check and
// failure transition. Both callbacks run under that mutex.
type backupPeer struct {
	Backup *replication.Backup
	// Lock must observe the request deadline while waiting. On success
	// it returns the partition's unlock function. No global lock is held.
	Lock           func(context.Context) (unlock func(), err error)
	Counters       *stats.ClusterCounters
	ServiceTimeout time.Duration
	Admission      func() string
	Fail           func(error)
}

// Handle runs after Peer verifies the current primary, membership, epoch,
// revision, key hash and payload (CP2 §17.1). No network I/O under the lock.
func (p *backupPeer) Handle(ctx context.Context, req protocol.Request) protocol.Response {
	unlock, err := p.Lock(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return protocol.Response{Code: protocol.CodeDeadlineExceeded}
		}
		return protocol.Response{Code: protocol.CodePartitionUnavailable}
	}
	defer unlock()
	if ctx.Err() != nil {
		return protocol.Response{Code: protocol.CodeDeadlineExceeded}
	}
	if code := p.Admission(); code != "" {
		return protocol.Response{Code: code}
	}
	b := p.Backup
	if req.TargetNodeID != b.NodeID || req.PartitionID != b.State.PartitionID {
		return protocol.Response{Code: protocol.CodeNotReplica}
	}
	if req.Epoch < b.State.Epoch {
		return protocol.Response{Code: protocol.CodeStaleEpoch}
	}
	if req.Epoch > b.State.Epoch {
		return protocol.Response{Code: protocol.CodeFutureEpoch}
	}
	if req.MessageType == protocol.ReplicationProgress {
		res := backupProgress(b.Progress(), protocol.CodeOK)
		if req.OperationID != nil {
			if op, ok := b.State.Lookup(*req.OperationID); ok {
				res.OperationID = &op.ID
				res.OperationDigest = op.Digest.String()
				res.OperationState = op.State.String()
			}
		}
		return res
	}
	if req.OperationID == nil {
		return protocol.Response{Code: protocol.CodeInvalidOperationID}
	}
	digest, err := protocol.ParseDigest(req.OperationDigest)
	if err != nil {
		return protocol.Response{Code: protocol.CodeInvalidDigest}
	}
	var ack replication.Ack
	switch req.MessageType {
	case protocol.ReplicationPrepare:
		kind := record.KindPut
		if req.Kind == "DELETE" {
			kind = record.KindDelete
		}
		ack, err = b.Prepare(ctx, replication.PrepareRequest{ID: *req.OperationID, Digest: digest, Kind: kind,
			Key: []byte(req.Key), Value: req.Value, RequestID: req.RequestID}, req.Epoch)
	case protocol.ReplicationCommit:
		if p.ServiceTimeout <= 0 {
			return protocol.Response{Code: protocol.CodeInternalError}
		}
		// A disconnect during COMMIT must not cancel the subsequent
		// engine apply after the journal Sync (CP2 §18, §21).
		service, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.ServiceTimeout)
		defer cancel()
		ack, err = b.CommitObserved(service, replication.CommitRequest{ID: *req.OperationID, Digest: digest}, req.Epoch, func() {
			p.Counters.Inc(stats.ReplicationOperationsApplied)
		})
	default:
		return protocol.Response{Code: protocol.CodeInvalidProtocolMessage}
	}
	if err != nil {
		res := protocol.Response{Code: p.failureCode(err)}
		if res.Code == protocol.CodeOperationConflict {
			original, _ := b.State.Lookup(*req.OperationID)
			res.OperationID = &original.ID
			res.OperationDigest = original.Digest.String()
		}
		return res
	}
	switch ack.Status {
	case replication.StatusAlreadyPrepared, replication.StatusAlreadyCommitted, replication.StatusAlreadyApplied:
		p.Counters.Inc(stats.ReplicationDuplicateMessages)
	}
	res := backupProgress(ack.Progress, ack.Status)
	res.OperationID = &ack.OperationID
	res.OperationDigest = ack.Digest.String()
	return res
}

func backupProgress(progress replication.Progress, code string) protocol.Response {
	return protocol.Response{Code: code, NodeID: progress.NodeID, LogEnd: progress.LogEnd,
		PreparedIndex: progress.PreparedIndex, CommitIndex: progress.CommitIndex, AppliedIndex: progress.AppliedIndex}
}

func (p *backupPeer) failureCode(err error) string {
	var reject *replication.Reject
	if errors.As(err, &reject) {
		if reject.ProtocolFailure {
			p.Fail(err)
		}
		return reject.Code
	}
	p.Fail(err)
	var corrupt *replog.CorruptionError
	switch {
	case errors.As(err, &corrupt):
		return protocol.CodeReplicationCorrupt
	case errors.Is(err, context.DeadlineExceeded):
		return protocol.CodePartitionNotApplied
	default:
		return protocol.CodeReplicationStorageIO
	}
}
