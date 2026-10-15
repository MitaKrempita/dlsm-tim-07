package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"dlsm/test/harness"
)

// 1 Empty volume; 2 PUT/overwrite/empty/DELETE, flush twice, restart;
// 3 SIGKILL; 4 mutations 200, PUBLISHED then NO_OP; 5 unchanged model;
// 6 SST authoritative, covered WAL gone, reads counted; 7 I4/I5/I9, no OS-crash proof.
func runFLS001(ctx context.Context, env *Env) error {
	r, err := newMaintenanceCase(ctx, env, "normal")
	if err != nil {
		return err
	}
	if err = r.fixture(); err != nil {
		return err
	}
	before, err := r.status()
	if err != nil {
		return err
	}
	walID := before.ActiveMemtable.WalSegmentID
	first, err := r.flush()
	if err != nil {
		return err
	}
	if first.Result != "PUBLISHED" || first.ManifestGeneration != before.Manifest.ManifestGeneration+1 {
		return errors.New("prvi flush nije objavio jednu generaciju")
	}
	st, err := r.idle()
	if err != nil {
		return err
	}
	if !slices.Equal(maintenanceIDs(st), first.PublishedTableIDs) {
		return errors.New("flush odgovor i manifest nemaju isti izlaz")
	}
	if err = r.filesGone(walRel(walID)); err != nil {
		return err
	}
	second, err := r.flush()
	if err != nil {
		return err
	}
	after, err := r.status()
	if err != nil {
		return err
	}
	if second.Result != "NO_OP" || second.ManifestGeneration != first.ManifestGeneration || st.Stats.FlushAttempts != after.Stats.FlushAttempts || st.Stats.FlushPublications != after.Stats.FlushPublications {
		return errors.New("NO_OP je objavio manifest ili povećao brojače")
	}
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			if err = r.stop(); err != nil {
				return err
			}
			if err = r.inspectBase(); err != nil {
				return err
			}
			if err = r.start(nil); err != nil {
				return err
			}
		}
		epoch, err := r.reset()
		if err != nil {
			return err
		}
		if err = r.verify(); err != nil {
			return err
		}
		st, err = r.status()
		if err != nil {
			return err
		}
		if st.Stats.ResetEpoch != epoch || st.Stats.SSTableDataBlocksRead == 0 {
			return errors.New("čitanja nisu dokazano koristila SST blokove u merenoj epohi")
		}
	}
	return nil
}

// 1 Unflushed confirmed fixture per hook; 2 flush/restart; 3 both SST CRASH hooks;
// 4 no maintenance success; 5 unchanged model; 6 old manifest/WAL, tmp cleanup;
// 7 I4/I6/I9, a synced temporary file is not published.
func runFLS002(ctx context.Context, env *Env) error {
	for i, hook := range []string{"sstable.after-write.before-sync", "sstable.after-sync.before-rename"} {
		if err := runUnpublishedFlush(ctx, env, fmt.Sprintf("temporary-%d", i), hook, false); err != nil {
			return err
		}
	}
	return nil
}

// 1 Unflushed confirmed fixture; 2 flush/restart; 3 finalized-output CRASH;
// 4 no flush success; 5 WAL restores model; 6 valid orphan removed, old H;
// 7 I4/I6, finalization does not publish a table.
func runFLS003(ctx context.Context, env *Env) error {
	return runUnpublishedFlush(ctx, env, "orphan", "flush.after-sstable-finalize.before-manifest", true)
}

func runUnpublishedFlush(ctx context.Context, env *Env, name, hook string, orphan bool) error {
	r, err := newMaintenanceCase(ctx, env, name)
	if err != nil {
		return err
	}
	if err = r.fixture(); err != nil {
		return err
	}
	old, err := r.disk()
	if err != nil {
		return err
	}
	if err = r.arm("crash", hook, harness.ActionCrash); err != nil {
		return err
	}
	if err = r.crash("FLUSH", "crash"); err != nil {
		return err
	}
	stopped, err := r.disk()
	if err != nil {
		return err
	}
	if err = sameManifest(old, stopped); err != nil {
		return err
	}
	if err = retainedInputs(old, stopped); err != nil {
		return err
	}
	if orphan {
		ids := stopped.unreferencedTables()
		if len(ids) != 1 {
			return fmt.Errorf("očekivan jedan konačni orphan, dobijeno %v", ids)
		}
		if _, err = r.inspect("sstable", strconv.FormatInt(ids[0], 10)); err != nil {
			return err
		}
	} else if len(stopped.tmpTableIDs()) != 1 {
		return errors.New("crash nije ostavio privremeni SST izlaz")
	}
	if err = r.inspectBase(); err != nil {
		return err
	}
	return r.recoverStopped(stopped)
}

// 1 Confirmed fixture, optionally an uncovered active suffix; 2 flush, two restarts;
// 3 CRASH after manifest publish; 4 no flush response; 5 model unchanged;
// 6 new manifest, only suffix replayed, covered WAL retired; 7 I4/I6, no double replay.
func runFLS004(ctx context.Context, env *Env) error {
	for _, suffix := range []bool{false, true} {
		r, err := newMaintenanceCase(ctx, env, fmt.Sprintf("covered-suffix-%t", suffix))
		if err != nil {
			return err
		}
		if err = r.fixture(); err != nil {
			return err
		}
		old, err := r.disk()
		if err != nil {
			return err
		}
		covered := r.sequence
		if err = r.arm("published", "flush.after-manifest-publish.before-wal-delete", harness.ActionCrash); err != nil {
			return err
		}
		if suffix {
			if err = r.arm("build", "sstable.after-write.before-sync", harness.ActionPause); err != nil {
				return err
			}
			p := r.send("FLUSH")
			if err = r.paused("build"); err != nil {
				return err
			}
			if err = r.apply("PUT", "suffix", r.value("suffix1")); err != nil {
				return err
			}
			if err = r.apply("PUT", "suffix", r.value("suffix2")); err != nil {
				return err
			}
			if err = r.release("build"); err != nil {
				return err
			}
			if _, _, err = harness.WaitCrash(ctx, r.client, r.node, "published"); err != nil {
				return err
			}
			if p.Wait().Outcome == harness.OutcomeResponse {
				return errors.New("crash flush vratio odgovor")
			}
		} else if err = r.crash("FLUSH", "published"); err != nil {
			return err
		}
		stopped, err := r.disk()
		if err != nil {
			return err
		}
		if stopped.Manifest.Generation != old.Manifest.Generation+1 || stopped.Manifest.FlushedThrough != covered || len(stopped.Manifest.Tables) != 1 {
			return errors.New("objavljen manifest ne pokriva upravo flush-ovanu generaciju")
		}
		if err = retainedInputs(old, stopped); err != nil {
			return err
		}
		if err = r.inspectBase(); err != nil {
			return err
		}
		if err = r.recoverStopped(stopped); err != nil {
			return err
		}
		for id := range old.walSegments() {
			if err = r.filesGone(walRel(id)); err != nil {
				return err
			}
		}
		if err = r.restartVerify(); err != nil {
			return err
		}
	}
	return nil
}

// 1 Unflushed confirmed fixture and M; 2 flush, retry, restart;
// 3 IO_ERROR before manifest rename; 4 STORAGE_IO/READY then PUBLISHED;
// 5 same model; 6 M and inputs retained, fresh retry ID; 7 I4, no hidden retry.
func runFLS005(ctx context.Context, env *Env) error {
	r, err := newMaintenanceCase(ctx, env, "retry")
	if err != nil {
		return err
	}
	if err = r.fixture(); err != nil {
		return err
	}
	old, err := r.disk()
	if err != nil {
		return err
	}
	epoch, err := r.reset()
	if err != nil {
		return err
	}
	if err = r.arm("io", "manifest.after-temp-sync.before-rename", harness.ActionIOError); err != nil {
		return err
	}
	_, raw, _ := r.client.Flush(ctx, 10000)
	if err = storageIO(raw); err != nil {
		return err
	}
	if _, err = harness.WaitToken(ctx, r.client, r.node, "io"); err != nil {
		return err
	}
	st, err := r.status()
	if err != nil {
		return err
	}
	if st.Lifecycle != "READY" || st.ImmutableMemtable == nil || st.Manifest.ManifestGeneration != old.Manifest.Generation || st.Stats.ResetEpoch != epoch || st.Stats.FlushAttempts != 1 || st.Stats.FlushPublications != 0 {
		return errors.New("IO_ERROR neuspeh je sakriven objavom/retry-jem ili pogrešnim lifecycle-om")
	}
	failed, err := r.disk()
	if err != nil {
		return err
	}
	if err = sameManifest(old, failed); err != nil {
		return err
	}
	if err = retainedInputs(old, failed); err != nil {
		return err
	}
	if err = r.verify(); err != nil {
		return err
	}
	if _, err = r.client.DeleteFailpoint(ctx, "io"); err != nil {
		return err
	}
	out, err := r.flush()
	if err != nil {
		return err
	}
	if out.Result != "PUBLISHED" || out.ManifestGeneration != old.Manifest.Generation+1 || len(out.PublishedTableIDs) != 1 || out.PublishedTableIDs[0] <= old.Manifest.NextTableID || out.PublishedTableIDs[0] <= failed.maxTableID() {
		return errors.New("retry nije objavio nov SST ID uz istu sledeću generaciju")
	}
	st, err = r.idle()
	if err != nil {
		return err
	}
	if st.Stats.FlushAttempts != 2 || st.Stats.FlushPublications != 1 || st.Stats.ResetEpoch != epoch {
		return errors.New("retry brojači nisu dva pokušaja i jedna objava")
	}
	if err = r.verify(); err != nil {
		return err
	}
	return r.restartVerify()
}

// 1 Unflushed fixture and old inputs; 2 flush, two restarts;
// 3 separate CRASH/IO_ERROR after rename before directory Sync;
// 4 no success, IO_ERROR is FAILED; 5 one model; 6 whole old/new manifest;
// 7 I4/I6/I9, not a claim both physical alternatives occur on this filesystem.
func runFLS006(ctx context.Context, env *Env) error {
	for _, action := range []string{harness.ActionCrash, harness.ActionIOError} {
		r, err := newMaintenanceCase(ctx, env, "rename-"+action)
		if err != nil {
			return err
		}
		if err = r.fixture(); err != nil {
			return err
		}
		old, err := r.disk()
		if err != nil {
			return err
		}
		if err = r.arm("rename", "manifest.after-rename.before-directory-sync", action); err != nil {
			return err
		}
		if action == harness.ActionCrash {
			if err = r.crash("FLUSH", "rename"); err != nil {
				return err
			}
		} else {
			_, raw, _ := r.client.Flush(ctx, 10000)
			if err = storageIO(raw); err != nil {
				return err
			}
			if _, err = harness.WaitToken(ctx, r.client, r.node, "rename"); err != nil {
				return err
			}
			if _, err = harness.WaitFailed(ctx, r.client, r.node); err != nil {
				return err
			}
			if err = r.stop(); err != nil {
				return err
			}
		}
		stopped, err := r.disk()
		if err != nil {
			return err
		}
		if err = retainedInputs(old, stopped); err != nil {
			return err
		}
		if stopped.Manifest.Generation == old.Manifest.Generation {
			if err = sameManifest(old, stopped); err != nil {
				return err
			}
		} else if stopped.Manifest.Generation != old.Manifest.Generation+1 || stopped.Manifest.FlushedThrough != r.sequence || len(stopped.Manifest.Tables) != 1 {
			return errors.New("rename granica je ostavila treći/delimičan manifest")
		}
		if err = r.inspectBase(); err != nil {
			return err
		}
		if err = r.recoverStopped(stopped); err != nil {
			return err
		}
		if err = r.restartVerify(); err != nil {
			return err
		}
	}
	return nil
}
