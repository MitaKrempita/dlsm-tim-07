package node

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"dlsm/internal/engine"
	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/metadata"
	"dlsm/internal/partition"
	"dlsm/internal/protocol"
	"dlsm/internal/replication"
	"dlsm/internal/replog"
	"dlsm/internal/stats"
)

type Replica struct {
	Assignment protocol.Assignment
	Engine     *engine.Engine
	Log        *replog.Writer
	Recovered  replication.Reconciliation
	lock       *os.File
}

type Volume struct {
	Replicas []*Replica
	lock     *os.File
}

func lockDirectory(dir string) (*os.File, error) {
	path := filepath.Join(dir, "LOCK")
	fd, err := syscall.Open(path, syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0644)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func OpenVolume(ctx context.Context, root, nodeID string, view protocol.Response, threshold int64, logger *slog.Logger) (_ *Volume, err error) {
	if !filepath.IsAbs(root) || !matchesType(root, true) || !protocol.ValidStorageNodeID(nodeID) || !metadata.ValidMap(view) {
		return nil, errors.New("invalid storage volume configuration")
	}
	lock, err := lockDirectory(root)
	if err != nil {
		return nil, err
	}
	v := &Volume{lock: lock}
	defer func() {
		if err != nil {
			err = errors.Join(err, v.Close())
		}
	}()
	identity, parts, fresh, err := checkLayout(root, nodeID, view)
	if err != nil {
		return nil, err
	}
	base := filepath.Join(root, "partitions")
	if fresh {
		if err := mkdir(ctx, base); err != nil {
			return nil, err
		}
	}
	digest, err := protocol.ParseDigest(identity.ConfigurationDigest)
	if err != nil {
		return nil, err
	}
	for _, part := range parts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p := part.PartitionID
		partCtx := failpoint.WithPartitionID(ctx, int(p))
		dir := filepath.Join(base, directoryName(p))
		journal := filepath.Join(dir, "replication")
		if fresh {
			for _, d := range []string{dir, journal} {
				if err := mkdir(ctx, d); err != nil {
					return nil, err
				}
			}
			if err := publishIdentity(ctx, dir, "partition.json", part); err != nil {
				return nil, err
			}
		}
		a := view.Partitions[p]
		a.ReplicaIDs = slices.Clone(a.ReplicaIDs)
		rep := &Replica{Assignment: a}
		v.Replicas = append(v.Replicas, rep)
		rep.lock, err = lockDirectory(journal)
		if err != nil {
			return nil, err
		}
		header := replog.Header{PartitionID: p, NodeID: nodeID, CreationEpoch: part.Epoch, ConfigurationDigest: digest}
		scan, err := rep.openLog(partCtx, journal, header, fresh)
		if err != nil {
			return nil, err
		}
		rep.Engine, err = engine.New(engine.Config{DataDir: filepath.Join(dir, "engine"), NodeID: nodeID,
			MemtableMaxBytes: threshold, Stats: new(stats.Counters), Logger: logger.With("partitionId", p), Replica: true})
		if err != nil {
			return nil, err
		}
		if err := rep.Engine.Recover(partCtx); err != nil {
			return nil, err
		}
		rep.Recovered, err = replication.Reconcile(partCtx, scan, rep.Log, rep.Engine)
		if errors.Is(err, replication.ErrIdentityUnknown) {
			rep.Recovered.Ready = false
			continue
		}
		if err != nil {
			return nil, err
		}
	}
	if fresh {
		if err := publishIdentity(ctx, root, "node.json", identity); err != nil {
			return nil, err
		}
	}
	return v, nil
}

func mkdir(ctx context.Context, path string) error {
	if err := fsio.Mkdir(ctx, path, ""); err != nil {
		return err
	}
	return fsio.SyncDir(ctx, filepath.Dir(path), "")
}

func (r *Replica) openLog(ctx context.Context, dir string, header replog.Header, fresh bool) (replog.ScanResult, error) {
	var err error
	if fresh {
		r.Log, err = replog.Create(ctx, dir, header)
		if err != nil {
			return replog.ScanResult{}, err
		}
	}
	path := filepath.Join(dir, replog.FileName)
	validate := func(_ int64, entry replog.Record) error {
		if entry.Type == replog.TypePrepare && partition.OfBytes(entry.Key) != header.PartitionID {
			return &LayoutError{protocol.CodePartitionDataMismatch, path}
		}
		return nil
	}
	scan, err := replog.Scan(path, validate)
	if err != nil {
		return scan, err
	}
	if err := scan.Corruption(); err != nil {
		return scan, err
	}
	if scan.Header != header {
		return scan, &LayoutError{protocol.CodePartitionDataMismatch, path}
	}
	if scan.Status == replog.StatusTornTail {
		if err := replog.TruncateTail(ctx, path, scan); err != nil {
			return scan, err
		}
		scan, err = replog.Scan(path, nil)
		if err != nil {
			return scan, err
		}
	}
	if !fresh {
		r.Log, err = replog.OpenWriter(path, scan)
	}
	return scan, err
}

func (v *Volume) Close() error {
	var err error
	for _, r := range v.Replicas {
		if r.Engine != nil {
			err = errors.Join(err, r.Engine.Close())
		}
		if r.Log != nil {
			err = errors.Join(err, r.Log.Close())
		}
		if r.lock != nil {
			err = errors.Join(err, r.lock.Close())
		}
	}
	v.Replicas = nil
	if v.lock != nil {
		err = errors.Join(err, v.lock.Close())
		v.lock = nil
	}
	return err
}
