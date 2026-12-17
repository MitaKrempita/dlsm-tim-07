package metaserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"dlsm/internal/metadata"
	"dlsm/internal/protocol"
	"github.com/hashicorp/raft"
)

func TestCommittedMapSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	ids := []string{"meta-1", "meta-2", "meta-3"}
	peers := make(map[string]string)
	var sockets []net.Listener
	for _, id := range ids {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		sockets = append(sockets, l)
		peers[id] = l.Addr().String()
	}
	for _, l := range sockets {
		_ = l.Close()
	}
	var servers []*Server
	closeAll := func() {
		for _, s := range servers {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}
		servers = nil
	}
	t.Cleanup(closeAll)
	start := func(reverse bool) {
		for i := range ids {
			if reverse {
				i = len(ids) - 1 - i
			}
			id := ids[i]
			s, err := Open(id, filepath.Join(root, id), peers[id], peers)
			if err != nil {
				t.Fatal(err)
			}
			servers = append(servers, s)
		}
	}
	leader := func() *Server {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			for _, s := range servers {
				if s.raft.State() == raft.Leader {
					return s
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("no leader")
			case <-tick.C:
			}
		}
	}
	start(false)
	cmd := metadata.Initial()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	first := leader()
	call := func(target *Server, command *protocol.Bootstrap) *httptest.ResponseRecorder {
		req := protocol.Request{ProtocolVersion: protocol.Version, MessageType: protocol.MetadataLookup,
			SourceNodeID: "dbctl", TargetNodeID: target.nodeID, RequestID: "bootstrap-test", MessageID: "m1", RemainingTimeoutMs: 5000, Bootstrap: command}
		data, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		method, path := req.Endpoint()
		w := httptest.NewRecorder()
		target.ServeHTTP(w, httptest.NewRequest(method, path, bytes.NewReader(data)))
		var response protocol.Response
		if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || response.Validate(req, w.Code) != nil {
			t.Fatalf("invalid HTTP result %d: %s", w.Code, w.Body.String())
		}
		return w
	}
	if w := call(first, &cmd); w.Code != http.StatusOK {
		t.Fatalf("bootstrap returned %d", w.Code)
	}
	if w := call(first, &cmd); w.Code != http.StatusOK || first.proposals.Load() != 1 {
		t.Fatalf("duplicate proposed a second command: %d, %s", first.proposals.Load(), w.Body.String())
	}
	before := first.raft.CommitIndex()
	read := call(first, nil)
	term, termErr := strconv.ParseUint(read.Header().Get("X-Raft-Read-Term"), 10, 64)
	index, indexErr := strconv.ParseUint(read.Header().Get("X-Raft-Commit-Index"), 10, 64)
	if read.Code != http.StatusOK || termErr != nil || indexErr != nil ||
		term != first.raft.CurrentTerm() || index <= before || index > first.raft.CommitIndex() {
		t.Fatalf("missing Raft proof for metadata read: %d %v", read.Code, read.Header())
	}
	for _, peer := range servers {
		if peer == first {
			continue
		}
		if w := call(peer, nil); w.Code != http.StatusTemporaryRedirect && w.Code != http.StatusServiceUnavailable {
			t.Fatalf("follower served a map: %d", w.Code)
		} else if w.Header().Get("X-Raft-Read-Term") != "" || w.Header().Get("X-Raft-Commit-Index") != "" {
			t.Fatalf("follower attached Raft read proof: %v", w.Header())
		}
	}
	closeAll()
	start(true)
	s := leader()
	if code, err := s.execute(ctx, protocol.Request{}); err != nil || code != protocol.CodeOK {
		t.Fatalf("linearizable read = %q, %v", code, err)
	}
	got, ok := s.machine.state.Load().Snapshot()
	if !ok || got.ConfigurationDigest != cmd.ConfigurationDigest || len(got.Partitions) != 16 {
		t.Fatal("committed map did not survive restart")
	}
}
