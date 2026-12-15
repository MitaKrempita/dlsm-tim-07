// Owner: Fića. Shared black-box assertions for CP2 §31.2 and §32.2.
// Only dbctl owns the Compose project. Never issue writes to a cluster
// shared with another case or mounted with the user's storage volumes.
package cp2

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"time"

	"dlsm/test/harness"
	"dlsm/test/scenarios"
)

type workload func(*fixture) error

type fixture struct {
	ctx          context.Context
	env          *scenarios.Env
	nodes        [5]*harness.Client
	evidence     scenarios.ClusterEvidence
	model        [16]map[string][]byte
	sequences    [16]uint64
	want         [5]map[string]int64
	snapshots    int
	peerCalls    int
	host         transition
	meta         [3]*harness.Client
	metadataOnly bool
	boundaries   []boundary
}

type snapshot [5]*harness.ReplicationStatus

func storage(i int) string { return fmt.Sprintf("storage-%d", i%5+1) }
func primary(p uint32) int { return int(p) % 5 }

func replicas(p uint32) []string {
	i := primary(p)
	return []string{storage(i), storage(i + 1), storage(i + 2)}
}

// Keep placement, serialization and the logical oracle independent of the
// implementation under test (PI §16.2, CP2 §14.2).
func partition(key string) uint32 {
	sum := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint32(sum[:4]) % 16
}

func mutationDigest(op harness.OperationID, key string, value []byte, deleteKey bool) string {
	b := binary.BigEndian.AppendUint32([]byte{1}, op.PartitionID)
	b = binary.BigEndian.AppendUint64(b, op.Epoch)
	b = binary.BigEndian.AppendUint64(b, op.PartitionSequence)
	kind := byte(1)
	if deleteKey {
		kind = 2
	}
	b = append(b, kind)
	b = binary.BigEndian.AppendUint32(b, uint32(len(key)))
	b = append(b, key...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(value)))
	return fmt.Sprintf("%x", sha256.Sum256(append(b, value...)))
}

func (f *fixture) generation() *harness.Gen {
	d := sha256.Sum256([]byte(fmt.Sprintf("%s.%d", f.env.Case.ID(), f.env.Seed)))
	return harness.NewGen(binary.BigEndian.Uint64(d[:8]))
}

func isolated(run workload, required ...string) scenarios.RunFunc {
	return func(ctx context.Context, env *scenarios.Env) (err error) {
		env.Phase("setup")
		f := &fixture{ctx: ctx, env: env, evidence: scenarios.ClusterEvidence{
			Partitions: []uint32{}, OperationIDs: []string{}, Coverage: map[string]int{},
			ResetEpochs: map[string]int64{}, CounterDeltas: map[string]map[string]int64{},
		}}
		for i := range f.model {
			f.model[i] = map[string][]byte{}
		}
		for _, name := range required {
			f.evidence.Coverage[name] = 0
		}
		f.record()
		if os.Getenv("DLSM_TESTS_CLUSTER_CASE") != env.Case.ID() {
			return fmt.Errorf("requires a fresh isolated Compose project for %s with metadata bootstrap and five storage nodes", env.Case.ID())
		}
		s, err := env.Case.Subcase("cluster")
		if err != nil {
			return err
		}

		for i := range f.nodes {
			if f.nodes[i], err = env.Case.ClusterClient(s, storage(i)); err != nil {
				return err
			}
		}
		defer func() { err = errors.Join(err, f.clearRules()) }()
		f.host = hostTransitions(os.Getenv("DLSM_TESTS_CONTROL"), env.Case.Trace)
		for i := range f.meta {
			if f.meta[i], err = env.Case.ClusterClient(s, fmt.Sprintf("meta-%d", i+1)); err != nil {
				return err
			}
		}
		ready, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		for _, node := range f.nodes {
			if err := harness.WaitReady(ready, node, nil); err != nil {
				return err
			}
		}
		before, err := f.snapshot()
		if err != nil {
			return err
		}
		for _, node := range before {
			for _, p := range node.Partitions {
				if p.Prepared != 0 || p.InFlight != nil || p.LocalEngine.LastAccepted != 0 || p.State != p.Role+"_READY" || (p.Role == "PRIMARY" && *p.NextPartitionSequence != 1) {
					return fmt.Errorf("expected fresh replica %s p%d", node.NodeID, p.PartitionID)
				}
			}
		}
		if err := f.reset(before); err != nil {
			return err
		}
		env.OraclePassed("empty revision 1, exact assignment, counters reset")
		return run(f)
	}
}

func (f *fixture) record() {
	data, _ := json.Marshal(f.model)
	f.evidence.ModelDigest = fmt.Sprintf("%x", sha256.Sum256(data))
	f.env.RecordCluster(f.evidence)
}

func (f *fixture) snapshot() (snapshot, error) {
	var out snapshot
	f.evidence.Indices = nil
	defer f.record()
	for i, node := range f.nodes {
		st, err := node.ReplicationStatus(f.ctx)
		if err != nil {
			return out, err
		}
		out[i] = st
		if f.evidence.ConfigurationDigest == "" {
			f.evidence.ConfigurationDigest = st.ConfigurationDigest
			f.evidence.MetadataRevision = st.MetadataRevision
		}
		if st.ConfigurationDigest != f.evidence.ConfigurationDigest || st.ClusterID != "dlsm-course" || st.MetadataRevision != 1 || st.Lifecycle != "READY" {
			return out, fmt.Errorf("%s: cluster identity, revision or readiness mismatch", st.NodeID)
		}
		if err := checkAssignment(st); err != nil {
			return out, err
		}
		for _, p := range st.Partitions {
			f.evidence.Indices = append(f.evidence.Indices, scenarios.ReplicaIndices{NodeID: st.NodeID, PartitionID: p.PartitionID,
				Prepared: p.Prepared, Committed: p.Committed, Applied: p.Applied})
		}
		if epoch, ok := f.evidence.ResetEpochs[st.NodeID]; ok {
			if st.Stats["resetEpoch"] != epoch {
				return out, fmt.Errorf("%s: reset epoch changed", st.NodeID)
			}
			deltas := maps.Clone(st.Stats)
			delete(deltas, "resetEpoch")
			f.evidence.CounterDeltas[st.NodeID] = deltas
		}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return out, err
	}
	_, err = f.env.Case.SaveArtifact(fmt.Sprintf("cluster/status-%03d.json", f.snapshots), raw)
	f.snapshots++
	return out, err
}

func checkAssignment(s *harness.ReplicationStatus) error {
	for p := range uint32(16) {
		r := s.Replica(p)
		members := replicas(p)
		index := slices.Index(members, s.NodeID)
		if index < 0 && r == nil {
			continue
		}
		if index < 0 || r == nil || r.Epoch != 1 || !slices.Equal(r.ReplicaIDs, members) {
			return fmt.Errorf("%s p%d: unexpected assignment", s.NodeID, p)
		}
		if index == 0 {
			if r.Role != "PRIMARY" || r.NextPartitionSequence == nil || len(r.PeerProgress) != 2 {
				return fmt.Errorf("%s p%d: missing primary progress", s.NodeID, p)
			}
		} else if r.Role != "BACKUP" || r.NextPartitionSequence != nil || len(r.PeerProgress) != 0 {
			return fmt.Errorf("%s p%d: invalid backup role", s.NodeID, p)
		}
	}
	return nil
}

func (f *fixture) reset(before snapshot) error {
	for i, node := range f.nodes {
		epoch, err := node.ResetReplicationStats(f.ctx)
		if err != nil {
			return err
		}
		if epoch <= before[i].Stats["resetEpoch"] {
			return fmt.Errorf("%s: reset epoch did not advance", storage(i))
		}
		f.evidence.ResetEpochs[storage(i)] = epoch
		f.want[i] = map[string]int64{"routesLocal": 0, "routesForwarded": 0, "routingRefreshRetries": 0,
			"replicationOperationsApplied": 0, "replicationQuorumCompletions": 0, "distributedScansStarted": 0,
			"distributedScansSucceeded": 0, "distributedScansFailed": 0}
	}
	after, err := f.snapshot()
	if err != nil {
		return err
	}
	for i, node := range after {
		if !reflect.DeepEqual(node.Partitions, before[i].Partitions) {
			return fmt.Errorf("%s: reset changed replica state", storage(i))
		}
	}
	return f.checkCounters(after)
}

func (f *fixture) checkCounters(s snapshot) error {
	for i, node := range s {
		for name, want := range f.want[i] {
			if got := node.Stats[name]; got != want {
				return fmt.Errorf("%s %s = %d, want %d", node.NodeID, name, got, want)
			}
		}
	}
	return nil
}

func (f *fixture) scan(i int) error {
	f.env.Phase("ordered-scan")
	res := f.nodes[i].Scan(f.ctx, "a", "z", 1000)
	if err := res.Expect(200, ""); err != nil {
		return err
	}
	return f.checkScan(i, res)
}

func (f *fixture) checkScan(i int, res *harness.Result) error {
	var want []harness.Item
	for _, m := range f.model {
		for key, value := range m {
			if key >= "a" && key < "z" {
				want = append(want, harness.Item{Key: key, Value: value})
			}
		}
	}
	slices.SortFunc(want, func(a, b harness.Item) int { return bytes.Compare([]byte(a.Key), []byte(b.Key)) })
	if !slices.EqualFunc(res.Items, want, func(a, b harness.Item) bool { return a.Key == b.Key && bytes.Equal(a.Value, b.Value) }) {
		return errors.New("global scan differs from independent model")
	}
	f.want[i]["distributedScansStarted"]++
	f.want[i]["distributedScansSucceeded"]++
	f.evidence.Coverage["scan"]++
	f.evidence.Partitions = make([]uint32, 16)
	for p := range f.evidence.Partitions {
		f.evidence.Partitions[p] = uint32(p)
	}
	f.record()
	return nil
}

func (f *fixture) clearRules() error {
	if f.metadataOnly {
		return nil
	}
	clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var err error
	for _, node := range f.nodes {
		_, e1 := node.DeleteAllFailpoints(clean)
		_, e2 := node.DeleteAllNetworkRules(clean)
		err = errors.Join(err, e1, e2)
	}
	return err
}
