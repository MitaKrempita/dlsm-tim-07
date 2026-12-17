package metaserver

import (
	"encoding/json"
	"errors"
	"io"
	"sync/atomic"

	"dlsm/internal/metadata"
	"dlsm/internal/protocol"
	"github.com/hashicorp/raft"
)

type machine struct {
	state atomic.Pointer[metadata.State]
}

func newMachine() *machine {
	m := new(machine)
	m.state.Store(new(metadata.State))
	return m
}

func (m *machine) Apply(log *raft.Log) any {
	var cmd protocol.Bootstrap
	if json.Unmarshal(log.Data, &cmd) != nil {
		return protocol.CodeInvalidRequest
	}
	return m.state.Load().Apply(cmd)
}

func (m *machine) Snapshot() (raft.FSMSnapshot, error) {
	cmd, ok := m.state.Load().Snapshot()
	var snap *protocol.Bootstrap
	if ok {
		snap = &cmd
	}
	data, err := json.Marshal(snap)
	return snapshot(data), err
}

func (m *machine) Restore(r io.ReadCloser) error {
	defer r.Close()
	data, err := io.ReadAll(io.LimitReader(r, 65537))
	if err != nil {
		return err
	}
	var cmd *protocol.Bootstrap
	if len(data) > 65536 || json.Unmarshal(data, &cmd) != nil {
		return errors.New("invalid metadata snapshot")
	}
	state := new(metadata.State)
	if cmd != nil && state.Apply(*cmd) != protocol.CodeBootstrapped {
		return errors.New("invalid metadata snapshot identity")
	}
	m.state.Store(state)
	return nil
}

type snapshot []byte

func (s snapshot) Persist(sink raft.SnapshotSink) error {
	n, err := sink.Write(s)
	if err == nil && n != len(s) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = sink.Close()
	}
	if err != nil {
		_ = sink.Cancel()
	}
	return err
}

func (s snapshot) Release() {}
