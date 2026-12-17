package metadata

import (
	"slices"
	"sync"

	"dlsm/internal/protocol"
)

type State struct {
	mu        sync.RWMutex
	committed *protocol.Bootstrap
}

func (s *State) Apply(cmd protocol.Bootstrap) string {
	if !ValidBootstrap(cmd) {
		return protocol.CodeInvalidRequest
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed != nil {
		if cmd.ClusterID != s.committed.ClusterID || cmd.ConfigurationDigest != s.committed.ConfigurationDigest {
			return protocol.CodeClusterConfigMismatch
		}
		return protocol.CodeAlreadyBootstrapped
	}
	expected := Initial()
	if cmd.ClusterID != expected.ClusterID || cmd.ConfigurationDigest != expected.ConfigurationDigest {
		return protocol.CodeInvalidRequest
	}
	committed := cloneBootstrap(cmd)
	s.committed = &committed
	return protocol.CodeBootstrapped
}

func (s *State) Snapshot() (protocol.Bootstrap, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.committed == nil {
		return protocol.Bootstrap{}, false
	}
	return cloneBootstrap(*s.committed), true
}

func cloneBootstrap(cmd protocol.Bootstrap) protocol.Bootstrap {
	cmd.StorageNodeIDs = slices.Clone(cmd.StorageNodeIDs)
	cmd.Partitions = slices.Clone(cmd.Partitions)
	for i := range cmd.Partitions {
		cmd.Partitions[i].ReplicaIDs = slices.Clone(cmd.Partitions[i].ReplicaIDs)
	}
	return cmd
}
