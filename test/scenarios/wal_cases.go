// Owner: Paja.
//
// wal_cases.go holds what CP1-WAL-004, CP1-WAL-005 and CP1-WAL-006 share:
// one subcase with one standalone node, its start and SIGKILL, the storage
// status, model reads, and the WAL bytes on disk counted from the files
// themselves rather than from the engine's counters.

package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"dlsm/test/harness"
)

// walRun is one subcase of a WAL scenario.
type walRun struct {
	ctx    context.Context
	env    *Env
	sub    *harness.Subcase
	node   *harness.ChildProcess
	client *harness.Client
	opts   harness.StartOptions
}

func newWALRun(ctx context.Context, env *Env, name string) (*walRun, error) {
	sub, err := env.Case.Subcase(name)
	if err != nil {
		return nil, err
	}
	node, err := env.Case.NewNode(sub, "standalone", "")
	if err != nil {
		return nil, err
	}
	return &walRun{ctx: ctx, env: env, sub: sub, node: node, client: env.Case.NewClient(sub, node),
		opts: harness.StartOptions{TestMode: true}}, nil
}

// start starts a new process over the subcase's volume and waits for
// READY within the standalone budget (PI §26.1).
func (w *walRun) start() error {
	ctx, cancel := context.WithTimeout(w.ctx, 20*time.Second)
	defer cancel()
	if err := harness.Restart(ctx, w.node, w.opts); err != nil {
		return err
	}
	return harness.WaitReady(ctx, w.client, w.node)
}

// crashRecovery starts a process with a bootstrap CRASH rule on a
// recovery hook and requires that it ends there without ever being ready
// (spec §26.3).
func (w *walRun) crashRecovery(token, hook string) error {
	opts := w.opts
	opts.BootstrapRules = []harness.FailpointRule{{Token: token, Name: hook, Action: harness.ActionCrash,
		AfterHits: harness.Int64(0), MaxTriggers: harness.Int64(1)}}
	if err := w.node.Start(w.ctx, opts); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(w.ctx, 20*time.Second)
	defer cancel()
	exit, err := harness.WaitExitNeverReady(ctx, w.client, w.node)
	if err != nil {
		return err
	}
	_, err = harness.CrashEvidence(w.client, w.node, exit, token)
	return err
}

// kill ends the process with SIGKILL, never a graceful stop (CLAUDE.md
// §10-K2).
func (w *walRun) kill() error {
	if err := w.node.Kill(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(w.ctx, 10*time.Second)
	defer cancel()
	_, err := harness.WaitExit(ctx, w.node)
	return err
}

// crash sends req, waits for the CRASH exit proven by token's activation
// line, and requires that no response arrived (§29.2: the client may see
// a lost connection, never an invented error).
func (w *walRun) crash(req harness.Request, token string) error {
	p := w.client.Send(w.ctx, req)
	ctx, cancel := context.WithTimeout(w.ctx, 15*time.Second)
	defer cancel()
	if _, _, err := harness.WaitCrash(ctx, w.client, w.node, token); err != nil {
		return err
	}
	if res := p.Wait(); res.Outcome == harness.OutcomeResponse {
		return fmt.Errorf("zahtev %s dobio HTTP %d %s pre pada", req.RequestID, res.HTTPStatus, res.Envelope.Code)
	}
	return nil
}

func (w *walRun) status() (*harness.StorageStatus, error) {
	st, _, err := w.client.StorageStatus(w.ctx)
	if err != nil {
		return nil, err
	}
	if st.Stats == nil || st.Manifest == nil || st.ActiveMemtable == nil {
		return nil, errors.New("nepotpun storage status")
	}
	return st, nil
}

func (w *walRun) save(name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = w.env.Case.SaveArtifact(w.sub.Name+"/"+name+".json", b)
	return err
}

// mutate sends one acknowledged PUT or DELETE and applies it to model.
func (w *walRun) mutate(model kvState, m mutation) error {
	var res *harness.Result
	if m.Kind == "PUT" {
		res = w.client.Put(w.ctx, m.Key, m.Value)
	} else {
		res = w.client.Delete(w.ctx, m.Key)
	}
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return fmt.Errorf("%s %s: %w", m.Kind, m.Key, err)
	}
	w.env.RecordOperation(int64(res.Index))
	model.apply(m)
	return nil
}

// get reads key: 200 gives the value, 404 NOT_FOUND gives absent, any
// other answer is an error.
func (w *walRun) get(key string) ([]byte, bool, error) {
	res := w.client.Get(w.ctx, key)
	if res.HTTPStatus == http.StatusNotFound {
		return nil, false, res.Expect(http.StatusNotFound, "NOT_FOUND")
	}
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return nil, false, err
	}
	return res.Value, true, nil
}

// checkModel requires that every key of keys reads exactly as in model.
func (w *walRun) checkModel(model kvState, keys []string, when string) error {
	for _, k := range keys {
		v, ok, err := w.get(k)
		if err != nil {
			return fmt.Errorf("GET %s %s: %w", k, when, err)
		}
		want, inModel := model[k]
		if ok != inModel || ok && !bytes.Equal(v, want) {
			return fmt.Errorf("GET %s %s: prisutan %v, u modelu %v, bajtovi jednaki %v", k, when, ok, inModel, bytes.Equal(v, want))
		}
	}
	return nil
}

// walBytes is the size of every WAL segment file on disk.
func (w *walRun) walBytes() (int64, error) {
	d, err := readDirState(w.sub.DataDir, w.node.Running())
	if err != nil {
		return 0, err
	}
	var n int64
	for _, f := range d.walSegments() {
		n += f.Size
	}
	return n, nil
}

// activeSegment returns the ID of the ACTIVE segment and the greatest
// segment ID in st.
func activeSegment(st *harness.StorageStatus) (active, greatest int64) {
	for _, s := range st.WALSegments {
		greatest = max(greatest, s.SegmentID)
		if s.Role == "ACTIVE" {
			active = s.SegmentID
		}
	}
	return active, greatest
}

// readFileBytes reads a file of a stopped data directory.
func readFileBytes(dataDir, rel string) ([]byte, error) {
	return os.ReadFile(filepath.Join(dataDir, rel))
}
