package metaserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/metadata"
	"dlsm/internal/protocol"
	"github.com/hashicorp/raft"
)

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req protocol.Request
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 65536))
	var fields map[string]json.RawMessage
	if err == nil {
		fields, err = failpoint.DecodeObject(raw, "metadata request")
	}
	if err == nil {
		err = json.Unmarshal(raw, &req)
	}
	res := protocol.Response{ProtocolVersion: protocol.Version, NodeID: s.nodeID,
		RequestID: req.RequestID, MessageID: req.MessageID, PartitionID: req.PartitionID, Epoch: req.Epoch}
	reply := func(code string) {
		res.Code, res.Status = code, "OK"
		status := protocol.HTTPStatus(code)
		if status != 200 {
			res.Status, res.Message = "ERROR", code
		}
		res.Retryable = status == 307 || status == 503 || status == 504
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(res)
	}
	method, path := req.Endpoint()
	if err != nil || string(fields["partitionId"]) != "0" || string(fields["epoch"]) != "0" ||
		(req.SourceNodeID != "dbctl" && !protocol.ValidStorageNodeID(req.SourceNodeID) && !protocol.ValidMetadataNodeID(req.SourceNodeID)) ||
		req.Key != "" || req.Value != nil || req.OperationID != nil || req.OperationDigest != "" ||
		req.RouteHop != 0 || req.Kind != "" || req.Start != "" || req.End != "" || req.Limit != 0 ||
		req.ProtocolVersion != protocol.Version || req.TargetNodeID != s.nodeID ||
		req.MessageType != protocol.MetadataLookup || req.PartitionID != 0 || req.Epoch != 0 ||
		req.MessageID == "" || !failpoint.ValidRequestID(req.RequestID) ||
		req.RemainingTimeoutMs < 1 || req.RemainingTimeoutMs > 10000 ||
		method != r.Method || path != r.URL.RequestURI() ||
		(req.Bootstrap != nil && !metadata.ValidBootstrap(*req.Bootstrap)) {
		reply(protocol.CodeInvalidRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(req.RemainingTimeoutMs)*time.Millisecond)
	defer cancel()
	unavailable := func() {
		if ctx.Err() != nil {
			reply(protocol.CodeDeadlineExceeded)
			return
		}
		_, leader := s.raft.LeaderWithID()
		if leader != raft.ServerID(s.nodeID) && protocol.ValidMetadataNodeID(string(leader)) {
			res.LeaderID = string(leader)
			w.Header().Set("Location", "http://"+res.LeaderID+":8081"+path)
			reply(protocol.CodeNotMetadataLeader)
			return
		}
		reply(protocol.CodeMetadataUnavailable)
	}
	if s.raft.State() != raft.Leader {
		unavailable()
		return
	}
	term := s.raft.CurrentTerm()
	code, err := s.executeBounded(ctx, req)
	if err != nil {
		unavailable()
		return
	}
	if protocol.HTTPStatus(code) != http.StatusOK {
		reply(code)
		return
	}
	cmd, ok := s.machine.state.Load().Snapshot()
	if !ok {
		reply(protocol.CodeMetadataUnavailable)
		return
	}
	res.ClusterID, res.ConfigurationDigest = cmd.ClusterID, cmd.ConfigurationDigest
	res.MetadataRevision, res.LeaderID = 1, s.nodeID
	if req.Bootstrap == nil {
		if s.raft.State() != raft.Leader || s.raft.CurrentTerm() != term {
			unavailable()
			return
		}
		res.Consistency, res.PartitionCount, res.Partitions = "LINEARIZABLE", cmd.PartitionCount, cmd.Partitions
		w.Header().Set("X-Raft-Read-Term", strconv.FormatUint(term, 10))
		w.Header().Set("X-Raft-Commit-Index", strconv.FormatUint(s.raft.CommitIndex(), 10))
	}
	if code == protocol.CodeBootstrapped {
		if err := failpoint.Hit(failpoint.WithRequestID(ctx, req.RequestID), "metadata.after-bootstrap-commit.before-response"); err != nil {
			reply(protocol.CodeInternalError)
			return
		}
	}
	if ctx.Err() != nil {
		reply(protocol.CodeDeadlineExceeded)
		return
	}
	slog.Info("metadata.response", "nodeId", s.nodeID, "leaderId", res.LeaderID,
		"requestId", req.RequestID, "messageId", req.MessageID, "code", code,
		"metadataRevision", res.MetadataRevision, "raftTerm", s.raft.CurrentTerm())
	reply(code)
}

type raftResult struct {
	code string
	err  error
}

func (s *Server) executeBounded(ctx context.Context, req protocol.Request) (string, error) {
	if atomic.AddInt32(&s.pending, 1) > 32 {
		atomic.AddInt32(&s.pending, -1)
		return "", errors.New("metadata busy")
	}
	done := make(chan raftResult, 1)
	go func() {
		defer atomic.AddInt32(&s.pending, -1)
		code, err := s.execute(ctx, req)
		done <- raftResult{code, err}
	}()
	select {
	case result := <-done:
		return result.code, result.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *Server) execute(ctx context.Context, req protocol.Request) (string, error) {
	deadline, _ := ctx.Deadline()
	if req.Bootstrap != nil {
		if cmd, ok := s.machine.state.Load().Snapshot(); ok {
			if _, err := s.execute(ctx, protocol.Request{}); err != nil {
				return "", err
			}
			if cmd.ClusterID != req.ClusterID || cmd.ConfigurationDigest != req.ConfigurationDigest {
				return protocol.CodeClusterConfigMismatch, nil
			}
			return protocol.CodeAlreadyBootstrapped, nil
		}
		data, err := json.Marshal(req.Bootstrap)
		if err != nil {
			return "", err
		}
		if remaining := time.Until(deadline); remaining <= 0 {
			return "", context.DeadlineExceeded
		}
		s.proposals.Add(1)
		f := s.raft.Apply(data, time.Until(deadline))
		if err := f.Error(); err != nil {
			return "", err
		}
		code, ok := f.Response().(string)
		if !ok {
			return "", errors.New("missing bootstrap result")
		}
		return code, nil
	}
	term := s.raft.CurrentTerm()
	if err := s.raft.VerifyLeader().Error(); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.raft.Barrier(time.Until(deadline)).Error(); err != nil {
		return "", err
	}
	if s.raft.State() != raft.Leader || s.raft.CurrentTerm() != term {
		return "", raft.ErrNotLeader
	}
	return protocol.CodeOK, nil
}
