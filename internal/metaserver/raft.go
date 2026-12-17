package metaserver

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"dlsm/internal/protocol"
	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
)

type Server struct {
	raft      *raft.Raft
	machine   *machine
	transport *raft.NetworkTransport
	store     *bolt.BoltStore
	nodeID    string
	pending   int32
	proposals atomic.Uint64
}

type advertisedStream struct {
	net.Listener
	address raft.ServerAddress
}

type advertisedAddress string

func (a advertisedAddress) Network() string { return "tcp" }
func (a advertisedAddress) String() string  { return string(a) }
func (s advertisedStream) Addr() net.Addr   { return advertisedAddress(s.address) }
func (s advertisedStream) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(address), timeout)
}

func Open(nodeID, path, bind string, peers map[string]string) (*Server, error) {
	if !protocol.ValidMetadataNodeID(nodeID) || len(peers) != 3 {
		return nil, errors.New("invalid metadata membership")
	}
	var membership raft.Configuration
	for _, id := range []string{"meta-1", "meta-2", "meta-3"} {
		if _, _, err := net.SplitHostPort(peers[id]); err != nil {
			return nil, err
		}
		membership.Servers = append(membership.Servers, raft.Server{
			ID: raft.ServerID(id), Address: raft.ServerAddress(peers[id]), Suffrage: raft.Voter,
		})
	}
	if err := os.MkdirAll(path, 0755); err != nil {
		return nil, err
	}
	storePath := filepath.Join(path, "raft.db")
	if info, err := os.Lstat(storePath); err == nil && !info.Mode().IsRegular() {
		return nil, errors.New("invalid Raft database file")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	store, err := bolt.NewBoltStore(storePath)
	if err != nil {
		return nil, err
	}
	s := &Server{store: store, machine: newMachine(), nodeID: nodeID}
	ok := false
	defer func() {
		if !ok {
			_ = s.Close()
		}
	}()
	snapshots, err := raft.NewFileSnapshotStore(path, 2, os.Stderr)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	s.transport = raft.NewNetworkTransport(advertisedStream{listener, raft.ServerAddress(peers[nodeID])}, 3, 2*time.Second, os.Stderr)
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(nodeID)
	exists, err := raft.HasExistingState(store, store, snapshots)
	if err != nil {
		return nil, err
	}
	identityKey := []byte("dlsm.node-id")
	stored, err := store.Get(identityKey)
	switch {
	case err == nil && string(stored) != nodeID:
		return nil, errors.New("Raft volume belongs to a different node")
	case errors.Is(err, bolt.ErrKeyNotFound) && !exists:
		if err := store.Set(identityKey, []byte(nodeID)); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	}
	if !exists && nodeID == "meta-1" {
		if err := raft.BootstrapCluster(cfg, store, store, snapshots, s.transport, membership); err != nil {
			return nil, err
		}
	}
	s.raft, err = raft.NewRaft(cfg, s.machine, store, store, snapshots, s.transport)
	if err != nil {
		return nil, err
	}
	ok = true
	return s, nil
}

func (s *Server) Close() error {
	var result error
	if s.raft != nil {
		result = s.raft.Shutdown().Error()
	}
	if s.transport != nil {
		result = errors.Join(result, s.transport.Close())
	}
	return errors.Join(result, s.store.Close())
}
