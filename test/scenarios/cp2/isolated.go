// Owner: Fića. Destructive cases use fresh volumes and never restart a
// replica after a journal error. See CP2 §29.4, §31.2 and §32.6.
package cp2

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"dlsm/test/harness"
)

const bootstrapPause = "metadata.after-bootstrap-commit.before-response"

func (f *fixture) isolatedFailures() error {
	for i, hook := range []string{journalAppend, journalSync} {
		f.env.Phase("IO_ERROR:" + hook)
		if err := f.clearRules(); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(f.ctx, 70*time.Second)
		err := f.transition(ctx, "fresh")
		cancel()
		if err != nil {
			return err
		}
		if err := f.journalFailure(i, hook); err != nil {
			return err
		}

	}
	f.env.Phase(bootstrapPause)
	cmd, err := harness.ReadBootstrap(os.Getenv("DLSM_TESTS_BOOTSTRAP"))
	if err != nil {
		return err
	}
	if cmd.ConfigurationDigest != f.evidence.ConfigurationDigest {
		return errors.New("bootstrap command differs from healthy cluster")
	}
	if err := f.clearRules(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	if err := f.transition(ctx, "fresh-metadata"); err != nil {
		return err
	}
	f.metadataOnly = true
	if err := harness.WaitMetadataLive(ctx, f.meta); err != nil {
		return err
	}
	if err := f.bootstrapBoundary(ctx, cmd); err != nil {
		return err
	}

	return nil
}

func (f *fixture) bootstrapBoundary(ctx context.Context, cmd *harness.BootstrapCommand) (err error) {
	token, _ := f.env.Case.IDs.Reserve()
	defer func() {
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, node := range f.meta {
			_, e := node.DeleteFailpoint(clean, token)
			err = errors.Join(err, e)
		}
	}()
	for _, node := range f.meta {
		if _, err := node.ArmFailpoint(ctx, token, harness.FailpointRule{Name: bootstrapPause, Action: harness.ActionPause,
			PauseTimeoutMs: harness.Int64(10000), Filters: &harness.FailpointFilters{RequestID: &token}}); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	var calls sync.WaitGroup
	defer func() { cancel(); calls.Wait() }()
	first := make(chan error, 1)
	calls.Go(func() {
		reply, err := harness.MetadataCall(ctx, f.meta, 0, token, cmd)
		if err == nil && reply.Envelope.Code == "ALREADY_BOOTSTRAPPED" {
			err = errors.New("metadata group was not empty")
		}
		first <- err
	})
	// The leader can be any of the three nodes. A simultaneous wait must
	// not consume the whole pause budget on a follower.
	type activation struct {
		node int
		hit  harness.TokenStatus
		err  error
	}
	hits := make(chan activation, len(f.meta))
	watch, stop := context.WithCancel(ctx)
	defer stop()
	for i, node := range f.meta {
		calls.Go(func() {
			hit, err := harness.WaitToken(watch, node, nil, token)
			hits <- activation{i, hit, err}
		})
	}
	var a activation
	select {
	case err := <-first:
		return errors.Join(errors.New("bootstrap returned before pause"), err)
	case a = <-hits:
		if a.err != nil || a.hit.Token != token || a.hit.Name != bootstrapPause || a.hit.State != harness.TokenTriggered {
			return errors.Join(errors.New("missing bootstrap pause"), a.err)
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	stop()
	for range len(f.meta) - 1 {
		<-hits
	}
	for i, command := range []*harness.BootstrapCommand{nil, cmd, nil} {
		id, _ := f.env.Case.IDs.Reserve()
		reply, err := harness.MetadataCall(ctx, f.meta, 1+i%2, id, command)
		if err != nil {
			return err
		}
		if command == nil {
			if err := harness.VerifyMap(reply, cmd); err != nil {
				return err
			}
		} else if err := reply.Expect(200, "ALREADY_BOOTSTRAPPED"); err != nil {
			return err
		}
		if _, err := f.env.Case.SaveArtifact(fmt.Sprintf("cluster/bootstrap-%d.json", i), reply.Body); err != nil {
			return err
		}
	}
	select {
	case err := <-first:
		return errors.Join(errors.New("original call completed before release"), err)
	default:
	}
	if err := f.meta[a.node].ReleasePause(ctx, a.hit); err != nil {
		return err
	}
	if err := <-first; err != nil {
		return err
	}
	id, _ := f.env.Case.IDs.Reserve()
	final, err := harness.MetadataCall(ctx, f.meta, 0, id, nil)
	if err != nil {
		return err
	}
	if err := harness.VerifyMap(final, cmd); err != nil {
		return err
	}
	if _, err = f.env.Case.SaveArtifact("cluster/bootstrap-final.json", final.Body); err != nil {
		return err
	}
	f.credit(boundary{Requirement: "PAUSE:" + bootstrapPause, Node: fmt.Sprintf("meta-%d", a.node+1), Token: token, Status: "bootstrap-final.json"})
	return nil
}

// Drive a real backup through its peer API. A direct prepare/commit pair
// fixes the intended prefix before the failed append (no foreground quorum).
func (f *fixture) journalFailure(index int, hook string) error {
	g := f.generation()
	p := uint32((g.Rand().IntN(16) + index) % 16)
	owner := primary(p)
	target := (owner + 1 + g.Rand().IntN(2)) % 5
	node := f.nodes[target]
	st, err := node.ReplicationStatus(f.ctx)
	if err != nil {
		return err
	}
	rep := st.Replica(p)
	if st.ClusterID != "dlsm-course" || st.ConfigurationDigest != f.evidence.ConfigurationDigest || st.MetadataRevision != 1 || st.Lifecycle != "READY" ||
		rep == nil || rep.Role != "BACKUP" || rep.State != "BACKUP_READY" || rep.Epoch != 1 || rep.Prepared != 0 ||
		rep.LogEnd == nil || rep.LocalEngine.LastAccepted != 0 || checkAssignment(st) != nil {
		return errors.New("journal fixture is not a fresh revision-1 replica")
	}
	epoch, err := node.ResetReplicationStats(f.ctx)
	if err != nil {
		return err
	}
	kind := f.env.Params.String("io-record")
	key, value := keyFor(g, p), g.Value(23)
	op := harness.OperationID{PartitionID: p, Epoch: 1, PartitionSequence: 1}
	digest := mutationDigest(op, key, value, false)
	token, _ := f.env.Case.IDs.Reserve()
	if _, err := node.ArmFailpoint(f.ctx, token, harness.FailpointRule{Name: hook, Action: harness.ActionIOError,
		Filters: &harness.FailpointFilters{RequestID: &token, OperationID: &op, PartitionID: harness.Int64(int64(p)), RecordType: &kind}}); err != nil {
		return err
	}
	prepare := peerMessage{PeerEvidence: harness.PeerEvidence{RequestID: token, SourceNodeID: storage(owner), TargetNodeID: storage(target),
		PartitionID: &p, Epoch: &op.Epoch, MetadataRevision: 1, OperationID: &op, OperationDigest: digest,
		MessageType: "REPLICATION_PREPARE"}, Kind: "PUT", Key: key, Value: value}
	path := fmt.Sprintf("/internal/v1/partitions/%d/replication/", p)
	send := func(msg peerMessage, suffix string, status int, code string) (*harness.Result, error) {
		res, err := f.peer(msg, target, "POST", path+suffix)
		if err != nil {
			return nil, err
		}
		return res, res.Expect(status, code)
	}
	attempt := harness.JournalAttempt{Node: st.NodeID, ConfigurationDigest: st.ConfigurationDigest, RequestID: token,
		Operation: op, Digest: digest, Start: *rep.LogEnd, KeyLength: len(key), ValueLength: len(value)}
	offset, length := attempt.Frame(kind)
	msg, suffix := prepare, "prepare"
	if kind != "PREPARE" {
		if _, err := send(prepare, "prepare", 200, "PREPARED"); err != nil {
			return err
		}
		msg = peerMessage{PeerEvidence: prepare.PeerEvidence}
		msg.MessageType, suffix = "REPLICATION_COMMIT", "commit"
	}
	first, err := send(msg, suffix, 500, "REPLICATION_STORAGE_IO")
	if err != nil {
		return err
	}
	hit, err := harness.WaitToken(f.ctx, node, nil, token)
	if err != nil {
		return err
	}
	next, err := send(msg, suffix, 503, "PARTITION_NOT_READY")
	if err != nil {
		return err
	}
	after, err := node.ReplicationStatus(f.ctx)
	if err != nil {
		return err
	}
	failed := after.Replica(p)
	if failed == nil || (failed.State != "FAILED" && failed.State != "RECOVERY_REQUIRED") || after.Stats["resetEpoch"] != epoch ||
		after.ConfigurationDigest != st.ConfigurationDigest || after.MetadataRevision != 1 || hit.Token != token {
		return errors.New("journal write path did not fail in the same epoch")
	}
	if err := f.saveObservation(fmt.Sprintf("io-%d-status", index), after); err != nil {
		return err
	}
	if _, err := node.DeleteFailpoint(f.ctx, token); err != nil {
		return err
	}
	raw, err := f.host(f.ctx, fmt.Sprintf("inspect %s %d", storage(target), p))
	if err != nil {
		return err
	}
	if _, err := f.env.Case.SaveArtifact(fmt.Sprintf("cluster/io-%d-inspect.json", index), raw); err != nil {
		return err
	}
	attempt.LocalSequence = failed.LocalEngine.LastDurable
	end, err := attempt.CheckInspection(raw, kind, hook)
	if err != nil {
		return err
	}
	proof := harness.JournalFailure{NodeID: after.NodeID, Hit: hit, Progress: failed.ProgressIndices, LogEnd: end,
		EngineApplies: after.Stats["replicationOperationsApplied"], FirstCode: first.Envelope.Code, NextCode: next.Envelope.Code}
	if err := f.saveObservation(fmt.Sprintf("io-%d-proof", index), proof); err != nil {
		return err
	}
	if failed.LocalEngine.LastDurable-rep.LocalEngine.LastDurable != proof.EngineApplies || failed.LocalEngine.LastAccepted != failed.LocalEngine.LastDurable || failed.LogEnd == nil || *failed.LogEnd != end {
		return errors.New("local sequence does not reflect the single isolated operation")
	}
	if err := proof.Check(st.NodeID, hook, kind, op, digest, offset, length); err != nil {
		return err
	}
	f.credit(boundary{Requirement: "IO_ERROR:" + hook, Node: st.NodeID, Token: token, Partition: &p, Operation: &op, Status: fmt.Sprintf("io-%d-status.json", index)})
	return nil
}
