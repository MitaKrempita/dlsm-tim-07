// Owner: Fića. CP2 §31.2, §32.6. The worker keeps the independent model
// and trace alive across host-controlled process and volume transitions.
package cp2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"dlsm/test/harness"
)

type transition func(context.Context, string) ([]byte, error)

// One writer per direction. The host only accepts the fixed commands in
// test/cluster-run.sh. Never pass shell fragments or a volume name.
func hostTransitions(dir string, trace *harness.Trace) transition {
	seq := 0
	return func(ctx context.Context, action string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if dir == "" {
			return nil, errors.New("dbctl lifecycle control unavailable")
		}
		seq++
		base := filepath.Join(dir, fmt.Sprint(seq))
		trace.Note("cluster", "request "+action)
		if err := os.WriteFile(base+".tmp", []byte(action+"\n"), 0o644); err != nil {
			return nil, err
		}
		if err := os.Rename(base+".tmp", base+".request"); err != nil {
			return nil, err
		}
		ticker := time.NewTicker(harness.DefaultPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("host %s: %w", action, ctx.Err())
			case <-ticker.C:
				data, err := os.ReadFile(base + ".reply")
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if string(data) == "failed\n" || len(data) == 0 {
					return nil, fmt.Errorf("dbctl failed to execute %s", action)
				}
				trace.Note("cluster", "completed "+action)
				return data, nil
			}
		}
	}
}

func (f *fixture) transition(ctx context.Context, action string) error {
	b, err := f.host(ctx, action)
	if err != nil {
		return err
	}
	if string(b) != "ok\n" {
		return fmt.Errorf("invalid acknowledgement for %s", action)
	}
	return nil
}

// Only the local sequence spaces of a single replica may be compared
// across the restart. Counter epochs belong to the process that ended.
func recoveredPrefix(before, after snapshot, seq [16]uint64) error {
	if err := convergedPrefix(before, seq); err != nil {
		return err
	}
	if err := convergedPrefix(after, seq); err != nil {
		return err
	}
	for i, old := range before {
		now := after[i]
		if now.ClusterID != old.ClusterID || now.ConfigurationDigest != old.ConfigurationDigest ||
			now.MetadataRevision != old.MetadataRevision || len(now.Partitions) != len(old.Partitions) {
			return fmt.Errorf("%s: cluster or assignments changed across restart", storage(i))
		}
		for _, prev := range old.Partitions {
			got := now.Replica(prev.PartitionID)
			if got == nil || got.Epoch != prev.Epoch || got.Role != prev.Role || got.OperationDigest != prev.OperationDigest ||
				got.LocalEngine != prev.LocalEngine || got.LogEnd == nil || prev.LogEnd == nil || *got.LogEnd != *prev.LogEnd ||
				!harness.ValidDigest(prev.LogDigest) || got.LogDigest != prev.LogDigest {
				return fmt.Errorf("%s p%d: recovered replica differs from converged prefix", storage(i), prev.PartitionID)
			}
		}
	}
	return nil
}

func (f *fixture) cleanRestart(keys [16]string) error {
	before, err := f.beforeRestart(keys)
	if err != nil {
		return err
	}
	if err := f.finish(); err != nil {
		return err
	}
	f.env.Phase("clean-restart")
	if err := f.clearRules(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	if err := f.transition(ctx, "restart"); err != nil {
		return err
	}
	clear(f.evidence.ResetEpochs)
	clear(f.evidence.CounterDeltas)
	for _, node := range f.nodes {
		if err := harness.WaitReady(ctx, node, nil); err != nil {
			return err
		}
	}
	after, err := f.snapshot()
	if err != nil {
		return err
	}
	if err := recoveredPrefix(before, after, f.sequences); err != nil {
		return err
	}
	if err := f.reset(after); err != nil {
		return err
	}
	for p, key := range keys {
		if _, err := f.point((primary(uint32(p))+1)%5, harness.GetRequest(key)); err != nil {
			return err
		}
	}
	if err := f.scan(1); err != nil {
		return err
	}
	if err := f.finish(); err != nil {
		return err
	}
	f.credit(boundary{Requirement: "clean-restart", Status: f.statusFile()})
	f.env.OraclePassed("same log, engine sequences, all GETs and ordered scan after clean restart")
	return nil
}

func (f *fixture) saveObservation(name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = f.env.Case.SaveArtifact("cluster/"+name+".json", data)
	return err
}
