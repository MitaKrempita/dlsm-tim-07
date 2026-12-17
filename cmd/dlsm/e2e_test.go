//go:build unix

// Owner: Fića.
//
// e2e_test.go runs the real dlsm binary as a child process through
// test/harness, the way the scenario runner does (PI §25.2): it builds
// ./cmd/dlsm into a temporary directory and drives serve, healthcheck and
// inspect over their real interfaces. A bootstrap PAUSE on a recovery hook
// holds serve in RECOVERING, which is checked first; after release the real
// engine finishes recovery of an empty volume and becomes READY.

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/test/harness"
)

// buildDlsm builds this command into dir and returns the binary path.
func buildDlsm(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "dlsm")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/dlsm: %v\n%s", err, out)
	}
	return bin
}

// e2eCase is one harness case over a fresh work root.
func e2eCase(t *testing.T, bin, id string) (*harness.Case, *harness.Subcase) {
	t.Helper()
	root := t.TempDir()
	c, err := harness.NewCase(harness.CaseConfig{
		CaseID:         id,
		Seed:           12345,
		RunID:          "run-e2e",
		WorkRoot:       filepath.Join(root, "work"),
		ArtifactsRoot:  filepath.Join(root, "artifacts"),
		DlsmBinary:     bin,
		ConfigTemplate: filepath.Join("..", "..", "config", "cluster.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := c.Cleanup(ctx); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	s, err := c.Subcase("main")
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

// fileEntry is one entry of a directory listing.
type fileEntry struct {
	Path   string
	Dir    bool
	Size   int64
	SHA256 string
}

// listDir returns every entry under dir with size and SHA-256, sorted.
func listDir(t *testing.T, dir string) []fileEntry {
	t.Helper()
	var out []fileEntry
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		e := fileEntry{Path: rel, Dir: d.IsDir()}
		if !d.IsDir() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			e.Size, e.SHA256 = int64(len(data)), hex.EncodeToString(sum[:])
		}
		out = append(out, e)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(out, func(a, b fileEntry) int { return strings.Compare(a.Path, b.Path) })
	return out
}

// seedVolume fills dir like a volume that already holds a database, so a
// startup that touches it would show.
func seedVolume(t *testing.T, dir string) {
	t.Helper()
	files := map[string]string{
		"LOCK":                                 "",
		"node.json":                            `{"formatVersion":1,"nodeId":"standalone"}`,
		"lsm/MANIFEST.json":                    `{"formatVersion":1,"generation":3}`,
		"lsm/wal/wal-00000000000000000004.log": "LSMWAL01",
		"lsm/tmp/sst-00000000000000000009.sst.tmp": "partial",
	}
	for rel, content := range files {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "lsm", "sst"), 0o755); err != nil {
		t.Fatal(err)
	}
}

// waitLive polls /health/live every 20 ms until it answers 200, the
// process ends or ctx ends. It never sleeps as the condition itself.
func waitLive(ctx context.Context, t *testing.T, c *harness.Client, node *harness.ChildProcess) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		if res := c.Live(ctx); res.Outcome == harness.OutcomeResponse && res.HTTPStatus == http.StatusOK {
			return
		}
		select {
		case <-node.Done():
			t.Fatalf("dlsm exited before /health/live answered: %v", node.LastExit())
		case <-ctx.Done():
			t.Fatal("timed out waiting for /health/live")
		case <-tick.C:
		}
	}
}

// pidOf returns the PID of the latest start of node name from the trace.
func pidOf(t *testing.T, c *harness.Case, name string) int {
	t.Helper()
	pid := 0
	for _, e := range c.Trace.Events() {
		if e.Kind == harness.EventProcessStart && e.Process != nil && e.Process.Name == name {
			pid = e.Process.PID
		}
	}
	if pid == 0 {
		t.Fatalf("no process.start for %s in the trace", name)
	}
	return pid
}

// logEvents reads a stdout log of the child: every line must be one JSON
// object with timestamp, level, event and nodeId (PI §20.3).
func logEvents(t *testing.T, path, nodeID string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("stdout line is not one JSON object: %q", sc.Text())
		}
		for _, k := range []string{"timestamp", "level", "event"} {
			if _, ok := m[k]; !ok {
				t.Fatalf("log line without %s: %q", k, sc.Text())
			}
		}
		if m["nodeId"] != nodeID {
			t.Fatalf("log line with nodeId %v, want %s: %q", m["nodeId"], nodeID, sc.Text())
		}
		out = append(out, m)
	}
	return out
}

func hasEvent(events []map[string]any, name string, attrs map[string]any) bool {
	for _, e := range events {
		if e["event"] != name {
			continue
		}
		ok := true
		for k, v := range attrs {
			if e[k] != v {
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// exitCode runs bin with args and env and returns its exit code.
func exitCode(t *testing.T, bin string, env []string, args ...string) (int, string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var ee *exec.ExitError
	switch {
	case err == nil:
		return 0, stdout.String()
	case errors.As(err, &ee):
		return ee.ExitCode(), stdout.String()
	}
	t.Fatalf("run %s: %v", bin, err)
	return -1, ""
}

// cleanEnv is the test's environment without the variables serve reads.
func cleanEnv() []string {
	return slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == envTestMode || name == envMemtableMaxBytes || name == failpoint.BootstrapEnv
	})
}

func TestServeEndToEnd(t *testing.T) {
	bin := buildDlsm(t, t.TempDir())

	t.Run("bootstrap pause in recovering", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		c, s := e2eCase(t, bin, "dlsm-serve-recovering")
		node, err := c.NewNode(s, "node", "")
		if err != nil {
			t.Fatal(err)
		}
		err = node.Start(ctx, harness.StartOptions{TestMode: true, BootstrapRules: []harness.FailpointRule{{
			Token: "boot-1", Name: "recovery.after-manifest-load", Action: harness.ActionPause,
		}}})
		if err != nil {
			t.Fatal(err)
		}
		client := c.NewClient(s, node)
		waitLive(ctx, t, client, node)
		// Recovery stops at the bootstrap pause (spec §26.3); everything
		// below until the release is observed while the process is
		// RECOVERING.
		if _, err := harness.WaitToken(ctx, client, node, "boot-1"); err != nil {
			t.Fatal(err)
		}

		res := client.Live(ctx)
		var health struct {
			Status, Lifecycle, Code string
			Retryable               *bool
		}
		if err := json.Unmarshal(res.Body, &health); err != nil || res.HTTPStatus != 200 ||
			health.Status != "OK" || health.Lifecycle != "RECOVERING" {
			t.Fatalf("live: HTTP %d %s", res.HTTPStatus, res.Body)
		}
		res = client.Ready(ctx)
		health.Status, health.Lifecycle = "", ""
		if err := json.Unmarshal(res.Body, &health); err != nil || res.HTTPStatus != 503 ||
			health.Code != "NODE_NOT_READY" || health.Lifecycle != "RECOVERING" ||
			health.Retryable == nil || !*health.Retryable {
			t.Fatalf("ready: HTTP %d %s", res.HTTPStatus, res.Body)
		}

		// The harness checks the envelope: JSON, Cache-Control: no-store,
		// requestId echoed, partitionId 0 and epoch 0.
		put := client.Put(ctx, "k", []byte{0x00, 0xff, 0x10})
		if err := put.Expect(503, "NODE_NOT_READY"); err != nil {
			t.Fatal(err)
		}
		if r := put.Envelope.Retryable; r == nil || !*r {
			t.Fatalf("PUT in RECOVERING: retryable %v, want true", r)
		}

		cat := client.Call(ctx, harness.Request{Port: harness.AdminPort, Method: http.MethodGet,
			Path: "/admin/v1/failpoints/catalog", Op: "FAILPOINT_CATALOG"})
		var catalog struct {
			Failpoints []struct{ Name string } `json:"failpoints"`
		}
		if err := json.Unmarshal(cat.Body, &catalog); err != nil || cat.HTTPStatus != 200 {
			t.Fatalf("catalog: HTTP %d %s", cat.HTTPStatus, cat.Body)
		}
		var names []string
		for _, f := range catalog.Failpoints {
			names = append(names, f.Name)
		}
		var want []string
		for _, f := range failpoint.Catalog().Failpoints {
			want = append(want, f.Name)
		}
		if len(names) != 21 || !slices.Equal(names, want) {
			t.Fatalf("catalog names %v, want the 21 of spec §26.1", names)
		}

		// A bootstrap rule is visible through the token API (spec §26.3).
		st, _, err := client.FailpointStatus(ctx, "boot-1")
		if err != nil || st.State != harness.TokenTriggered || st.Name != "recovery.after-manifest-load" || st.Action != harness.ActionPause {
			t.Fatalf("bootstrap token: %+v, %v", st, err)
		}
		if _, err := client.ArmFailpoint(ctx, "t-1", harness.FailpointRule{Name: "wal.before-append", Action: harness.ActionIOError}); err != nil {
			t.Fatal(err)
		}
		st, _, err = client.FailpointStatus(ctx, "t-1")
		if err != nil || st.State != harness.TokenArmed || st.Name != "wal.before-append" || st.Action != harness.ActionIOError {
			t.Fatalf("armed token: %+v, %v", st, err)
		}
		rel := client.Call(ctx, harness.Request{Port: harness.AdminPort, Method: http.MethodPost,
			Path: "/admin/v1/failpoints/never-armed/release", Op: "FAILPOINT_RELEASE"})
		var relBody struct{ State string }
		if err := json.Unmarshal(rel.Body, &relBody); err != nil || rel.HTTPStatus != 200 || relBody.State != harness.TokenUnknown {
			t.Fatalf("release of an unknown token: HTTP %d %s", rel.HTTPStatus, rel.Body)
		}

		status, _, err := client.StorageStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if status.ProtocolVersion != 1 || status.NodeID != "standalone" || status.Lifecycle != "RECOVERING" ||
			status.EngineMode != "RECOVERING" || status.LastFatalError != nil ||
			status.WALSegments == nil || len(status.WALSegments) != 0 || status.SSTables == nil || len(status.SSTables) != 0 ||
			status.Manifest == nil || status.Maintenance == nil || status.Stats == nil || status.ActiveMemtable == nil {
			t.Fatalf("storage status in RECOVERING: %+v", status)
		}
		node2 := client.Call(ctx, harness.Request{Port: harness.AdminPort, Method: http.MethodGet,
			Path: "/admin/v1/status", Op: "NODE_STATUS"})
		var nodeStatus struct {
			NodeID     string `json:"nodeId"`
			Lifecycle  string `json:"lifecycle"`
			Partitions []struct {
				PartitionID *int64 `json:"partitionId"`
				Ready       *bool  `json:"ready"`
			} `json:"partitions"`
		}
		if err := json.Unmarshal(node2.Body, &nodeStatus); err != nil || node2.HTTPStatus != 200 ||
			nodeStatus.NodeID != "standalone" || nodeStatus.Lifecycle != "RECOVERING" ||
			len(nodeStatus.Partitions) != 1 || nodeStatus.Partitions[0].PartitionID == nil ||
			*nodeStatus.Partitions[0].PartitionID != 0 || nodeStatus.Partitions[0].Ready == nil || *nodeStatus.Partitions[0].Ready {
			t.Fatalf("node status: HTTP %d %s", node2.HTTPStatus, node2.Body)
		}

		// healthcheck against the running process: alive but not READY.
		config := filepath.Join(s.ArtifactDir, "node.cluster.json")
		if code, out := exitCode(t, bin, cleanEnv(), "healthcheck", "--config="+config); code != 1 || out != "" {
			t.Fatalf("healthcheck: exit %d stdout %q, want 1 and nothing", code, out)
		}

		// Release: recovery of the empty volume finishes and the engine
		// becomes READY.
		if res, err := client.ReleaseFailpoint(ctx, "boot-1"); err != nil || res.HTTPStatus != 200 {
			t.Fatalf("release boot-1: %v, %v", res, err)
		}
		if err := harness.WaitReady(ctx, client, node); err != nil {
			t.Fatal(err)
		}
		status, _, err = client.StorageStatus(ctx)
		if err != nil || status.Lifecycle != "READY" || status.EngineMode != "SERVING" || status.LastFatalError != nil {
			t.Fatalf("storage status after release: %+v, %v", status, err)
		}
		if code, out := exitCode(t, bin, cleanEnv(), "healthcheck", "--config="+config); code != 0 || out != "" {
			t.Fatalf("healthcheck when READY: exit %d stdout %q, want 0 and nothing", code, out)
		}

		// SIGTERM: orderly stop, exit 0 (spec §3).
		if err := syscall.Kill(pidOf(t, c, "node"), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		exit, err := harness.WaitExit(ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		if exit.Code != 0 || exit.Signal != "" {
			t.Fatalf("after SIGTERM: %v, want exit code 0", exit)
		}
		events := logEvents(t, filepath.Join(s.ArtifactDir, "node-1.stdout.log"), "standalone")
		for _, want := range []struct {
			name  string
			attrs map[string]any
		}{
			{"serve.started", map[string]any{"testMode": true, "bootstrapRules": float64(1), "memtableMaxBytes": float64(1048576)}},
			{"lifecycle.changed", map[string]any{"lifecycle": "RECOVERING"}},
			{"failpoint.armed", map[string]any{"token": "boot-1"}},
			{"engine.opened", map[string]any{"lifecycle": "READY"}},
			{"serve.stopping", nil},
			{"serve.stopped", map[string]any{"exitCode": float64(0)}},
		} {
			if !hasEvent(events, want.name, want.attrs) {
				t.Errorf("no %s event with %v in the log", want.name, want.attrs)
			}
		}
		// The engine initialized the empty volume (spec §14.2).
		for _, rel := range []string{"LOCK", "node.json", "lsm/MANIFEST.json", "lsm/wal", "lsm/sst", "lsm/tmp"} {
			if _, err := os.Stat(filepath.Join(s.DataDir, rel)); err != nil {
				t.Errorf("after first start: %v", err)
			}
		}
	})

	startupError := func(t *testing.T, id string, opts harness.StartOptions) []map[string]any {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		c, s := e2eCase(t, bin, id)
		seedVolume(t, s.DataDir)
		before := listDir(t, s.DataDir)
		node, err := c.NewNode(s, "node", "")
		if err != nil {
			t.Fatal(err)
		}
		if err := node.Start(ctx, opts); err != nil {
			t.Fatal(err)
		}
		exit, err := harness.WaitExit(ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		if exit.Code == 0 || exit.Signal != "" {
			t.Fatalf("exit %v, want a non-zero exit code", exit)
		}
		if exit.Code != exitUsage {
			t.Fatalf("exit %v, want code %d (configuration error)", exit, exitUsage)
		}
		if after := listDir(t, s.DataDir); !slices.Equal(before, after) {
			t.Fatalf("data directory changed by a refused start: %v -> %v", before, after)
		}
		events := logEvents(t, filepath.Join(s.ArtifactDir, "node-1.stdout.log"), "standalone")
		if !hasEvent(events, "serve.config.invalid", map[string]any{"level": "ERROR"}) {
			t.Fatalf("no serve.config.invalid event: %v", events)
		}
		if hasEvent(events, "serve.started", nil) {
			t.Fatal("serve.started logged for a refused start")
		}
		return events
	}

	t.Run("invalid bootstrap value", func(t *testing.T) {
		raw := "@@not-base64@@"
		startupError(t, "dlsm-serve-bad-bootstrap", harness.StartOptions{TestMode: true, BootstrapRaw: &raw})
	})
	t.Run("bootstrap rule outside the catalog", func(t *testing.T) {
		startupError(t, "dlsm-serve-bad-rule", harness.StartOptions{TestMode: true, BootstrapRules: []harness.FailpointRule{{
			Token: "x", Name: "recovery.no-such-hook", Action: harness.ActionCrash,
		}}})
	})
	t.Run("bootstrap without TEST_MODE", func(t *testing.T) {
		startupError(t, "dlsm-serve-bootstrap-no-test", harness.StartOptions{TestMode: false, BootstrapRules: []harness.FailpointRule{{
			Token: "x", Name: "recovery.after-manifest-load", Action: harness.ActionCrash,
		}}})
	})

	t.Run("invalid MEMTABLE_MAX_BYTES and flags", func(t *testing.T) {
		dir := t.TempDir()
		seedVolume(t, dir)
		before := listDir(t, dir)
		config := filepath.Join("..", "..", "config", "cluster.json")
		for _, value := range []string{"abc", "0", "-5", ""} {
			env := append(cleanEnv(), envMemtableMaxBytes+"="+value)
			if code, _ := exitCode(t, bin, env, "serve", "--node-id=standalone", "--data-dir="+dir, "--config="+config); code != exitUsage {
				t.Fatalf("MEMTABLE_MAX_BYTES=%q: exit %d, want %d", value, code, exitUsage)
			}
		}
		for _, args := range [][]string{
			{"serve"},
			{"serve", "--data-dir=" + dir, "--config=" + config},
			// `--cluster` with a storage id is a valid start since the storage
			// runtime exists: the node waits for metadata (CP2 §10) instead of
			// failing usage, so it is no longer listed here.
			{"serve", "--cluster", "--node-id=standalone", "--data-dir=" + dir, "--config=" + config},
			{"serve", "--node-id=storage-4", "--data-dir=" + dir, "--config=" + config},
			{"serve", "--node-id=meta-1", "--data-dir=" + dir, "--config=" + config},
			{"serve", "--node-id=standalone", "--data-dir=" + dir, "--config=" + filepath.Join(dir, "absent.json")},
			{"inspect"},
			{"nope"},
		} {
			if code, _ := exitCode(t, bin, cleanEnv(), args...); code != exitUsage {
				t.Fatalf("%v: exit %d, want %d", args, code, exitUsage)
			}
		}
		if after := listDir(t, dir); !slices.Equal(before, after) {
			t.Fatalf("data directory changed: %v -> %v", before, after)
		}
	})
}
