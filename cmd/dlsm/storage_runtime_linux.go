package main

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"dlsm/internal/dscan"
	"dlsm/internal/engine"
	"dlsm/internal/httpapi"
	"dlsm/internal/metaclient"
	"dlsm/internal/node"
	"dlsm/internal/partition"
	"dlsm/internal/protocol"
	"dlsm/internal/replication"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

type storageRuntime struct {
	cfg       serveConfig
	logger    *slog.Logger
	client    metaclient.Client
	transport *transport.Client
	volume    atomic.Pointer[node.Volume]
	failure   atomic.Pointer[httpapi.ProtocolError]
	counters  *stats.ClusterCounters
	backups   [partition.Count]*localBackup
	// readers serve ROUTED_GET and PARTITION_SCAN for locally primary
	// partitions (area E); set before volume is published.
	readers [partition.Count]*dscan.Replica
}

func newStorageRuntime(cfg serveConfig, client *transport.Client, counters *stats.ClusterCounters, logger *slog.Logger) (storageNode, error) {
	n := &storageRuntime{cfg: cfg, logger: logger, counters: counters, transport: client}
	n.client.Lookup = client.DoMetadata
	n.client.Published = func() { counters.Inc(stats.MetadataMapRefreshes) }
	return n, nil
}

func (n *storageRuntime) request(target string) protocol.Request {
	return protocol.Request{ProtocolVersion: protocol.Version, RequestID: "storage-metadata",
		SourceNodeID: n.cfg.NodeID, TargetNodeID: target, MessageType: protocol.MetadataLookup}
}

func (n *storageRuntime) Recover(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	peers := []string{"meta-1", "meta-2", "meta-3"}
	for i := 0; ; i++ {
		call, done := context.WithTimeout(ctx, 2*time.Second)
		view, err := n.client.Refresh(call, n.request(peers[i%len(peers)]))
		done()
		if err == nil {
			volume, err := node.OpenVolume(ctx, n.cfg.DataDir, n.cfg.NodeID, view.Response(), n.cfg.MemtableMaxBytes, n.logger)
			if err != nil {
				code := protocol.CodePartitionDataMismatch
				var layout *node.LayoutError
				if errors.As(err, &layout) {
					code = layout.Code
				}
				n.failure.Store(&httpapi.ProtocolError{Code: code})
				n.logger.Error("storage.volume.rejected", "code", code, "error", err)
				return nil
			}
			for _, replica := range volume.Replicas {
				p := replica.Assignment
				if p.PrimaryID != n.cfg.NodeID {
					n.backups[p.PartitionID] = n.newBackup(replica)
				} else {
					n.readers[p.PartitionID] = n.newReader(replica)
				}
			}
			n.volume.Store(volume)
			return nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (n *storageRuntime) Close(context.Context) error {
	if v := n.volume.Swap(nil); v != nil {
		return v.Close()
	}
	return nil
}

func (n *storageRuntime) Status() httpapi.ClusterStatus {
	st := httpapi.ClusterStatus{NodeID: n.cfg.NodeID, Lifecycle: "RECOVERING"}
	view := n.client.Current()
	if view == nil {
		return st
	}
	res := view.Response()
	st.Assignments, st.MetadataRevision, st.MetadataLeaderID = res.Partitions, res.MetadataRevision, &res.LeaderID
	st.ClusterID, st.ConfigurationDigest = res.ClusterID, res.ConfigurationDigest
	if fail := n.failure.Load(); fail != nil {
		st.Lifecycle = "FAILED"
		st.LastProtocolError = fail
	}
	if v := n.volume.Load(); v != nil {
		// CP2 §30.1: the node is READY only when every assigned partition is
		// a ready primary or backup (or in a healthy MUTATING/CONVERGING
		// transition); one unready partition keeps the whole node unready.
		ready := st.Lifecycle != "FAILED"
		for _, p := range v.Replicas {
			a, s := p.Assignment, p.Recovered.State
			local := p.Engine.Status()
			r := httpapi.ReplicaStatus{PartitionID: a.PartitionID, Epoch: a.Epoch, ReplicaIDs: a.ReplicaIDs,
				Role: "BACKUP", State: "RECOVERING", PreparedIndex: s.PreparedIndex, CommitIndex: s.CommitIndex, AppliedIndex: s.AppliedIndex,
				LocalEngine: httpapi.LocalEngineProgress{LastAcceptedSequence: local.LastAcceptedSequence, LastDurableSequence: local.LastDurableSequence}}
			if a.PrimaryID == n.cfg.NodeID {
				r.Role = "PRIMARY"
				// CP2 §13 step 9: the next sequence of a recovered primary is
				// commitIndex + 1. Peer progress is published by the primary
				// protocol (area D), not by recovery.
				r.NextPartitionSequence = new(s.CommitIndex + 1)
				if p.Recovered.Ready && p.Engine.Lifecycle() == engine.LifecycleReady {
					r.State = "PRIMARY_READY"
				}
			}
			if !p.Recovered.Ready {
				r.State = "RECOVERY_REQUIRED"
			}
			if p.Engine.Lifecycle() == engine.LifecycleFailed {
				r.State, st.Lifecycle = "FAILED", "FAILED"
			}
			if backup := n.backups[a.PartitionID]; backup != nil {
				if progress := backup.status.Load(); progress != nil {
					r.State, r.LogEnd = progress.State, progress.LogEnd
					r.PreparedIndex, r.CommitIndex, r.AppliedIndex = progress.PreparedIndex, progress.CommitIndex, progress.AppliedIndex
					r.LastProtocolError = progress.LastProtocolError
					if r.State == "FAILED" {
						st.Lifecycle = "FAILED"
					}
				}
			}
			switch r.State {
			case "PRIMARY_READY", "BACKUP_READY", "MUTATING", "CONVERGING":
			default:
				ready = false
			}
			st.Partitions = append(st.Partitions, r)
		}
		if ready && st.Lifecycle != "FAILED" {
			st.Lifecycle = httpapi.LifecycleReady
		}
	}
	return st
}

func (n *storageRuntime) PartitionOf(key string) uint32 { return partition.Of(key) }

func (n *storageRuntime) Current(_ context.Context, p uint32) (protocol.Authority, string) {
	view := n.client.Current()
	if view == nil {
		return protocol.Authority{}, protocol.CodeMetadataUnavailable
	}
	return view.Authority(p), ""
}

func (n *storageRuntime) Refresh(ctx context.Context, p uint32) (protocol.Authority, string) {
	target := "meta-1"
	if view := n.client.Current(); view != nil {
		target = view.Response().LeaderID
	}
	view, err := n.client.Refresh(ctx, n.request(target))
	if err != nil {
		if ctx.Err() != nil {
			return protocol.Authority{}, protocol.CodeDeadlineExceeded
		}
		return protocol.Authority{}, protocol.CodeMetadataUnavailable
	}
	return view.Authority(p), ""
}

type localBackup struct {
	peer   backupPeer
	status atomic.Pointer[httpapi.ReplicaStatus]
}

func (n *storageRuntime) newBackup(replica *node.Replica) *localBackup {
	b := &replication.Backup{NodeID: n.cfg.NodeID, State: replica.Recovered.State,
		Log: replica.Log, Engine: replica.Engine, PartitionOf: partition.OfBytes}
	holder := new(localBackup)
	slot := make(chan struct{}, 1)
	var failure *httpapi.ProtocolError
	ready := replica.Recovered.Ready
	publish := func() {
		state := "BACKUP_READY"
		if !ready {
			state = "RECOVERY_REQUIRED"
		}
		if failure != nil || replica.Engine.Lifecycle() == engine.LifecycleFailed {
			state = "FAILED"
		}
		progress := b.Progress()
		holder.status.Store(&httpapi.ReplicaStatus{State: state, LogEnd: progress.LogEnd,
			PreparedIndex: progress.PreparedIndex, CommitIndex: progress.CommitIndex, AppliedIndex: progress.AppliedIndex,
			LastProtocolError: failure})
	}
	holder.peer = backupPeer{Backup: b, Counters: n.counters, ServiceTimeout: 10 * time.Second,
		Lock: func(ctx context.Context) (func(), error) {
			select {
			case slot <- struct{}{}:
				return func() { publish(); <-slot }, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		Admission: func() string {
			if failure != nil || replica.Engine.Lifecycle() != engine.LifecycleReady {
				return protocol.CodePartitionNotReady
			}
			if !ready {
				return protocol.CodePartitionRecoveryRequired
			}
			return ""
		},
		Fail: func(err error) {
			code := protocol.CodeReplicationStorageIO
			var rejected *replication.Reject
			if errors.As(err, &rejected) {
				code = rejected.Code
			}
			failure = &httpapi.ProtocolError{Code: code}
		},
	}
	publish()
	return holder
}

func (n *storageRuntime) Handle(ctx context.Context, req protocol.Request) protocol.Response {
	if req.PartitionID >= partition.Count || n.volume.Load() == nil {
		return protocol.Response{Code: protocol.CodePartitionNotReady}
	}
	switch req.MessageType {
	case protocol.ReplicationPrepare, protocol.ReplicationCommit, protocol.ReplicationProgress:
		if b := n.backups[req.PartitionID]; b != nil {
			return b.peer.Handle(ctx, req)
		}
	case protocol.RoutedGet, protocol.PartitionScan:
		return n.handleRead(ctx, req)
	}
	return protocol.Response{Code: protocol.CodePartitionNotReady}
}

func (n *storageRuntime) Scan(ctx context.Context, start, end string, limit int) (httpapi.ScanResult, string) {
	if n.volume.Load() == nil {
		return httpapi.ScanResult{}, protocol.CodeNodeNotReady
	}
	return n.scan(ctx, start, end, limit)
}

func (n *storageRuntime) PartitionMaintenance(p uint32) (httpapi.Maintenance, uint64, string) {
	v := n.volume.Load()
	if v == nil {
		if view := n.client.Current(); view != nil {
			found := false
			for _, id := range view.Authority(p).ReplicaIDs {
				found = found || id == n.cfg.NodeID
			}
			if !found {
				return nil, 0, protocol.CodeNotReplica
			}
		}
		return nil, 0, protocol.CodeNodeNotReady
	}
	for _, r := range v.Replicas {
		if r.Assignment.PartitionID == p {
			if !r.Recovered.Ready || r.Engine.Lifecycle() != engine.LifecycleReady {
				return nil, r.Assignment.Epoch, protocol.CodePartitionNotReady
			}
			return maintenanceAdapter{maintenance: r.Engine.Maintenance()}, r.Assignment.Epoch, ""
		}
	}
	return nil, 0, protocol.CodeNotReplica
}
