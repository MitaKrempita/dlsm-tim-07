//go:build unix

package harness

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// newTestCase builds a case whose "dlsm" is this test binary (TestMain).
func newTestCase(t *testing.T, id string) *Case {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	c, err := NewCase(CaseConfig{
		CaseID:         id,
		Seed:           12345,
		RunID:          "run-test",
		WorkRoot:       filepath.Join(root, "work"),
		ArtifactsRoot:  filepath.Join(root, "artifacts"),
		DlsmBinary:     bin,
		ConfigTemplate: filepath.Join("..", "..", "config", "cluster.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Cleanup(context.Background()); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	return c
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// fakeEnv reads the environment line the fake printed at a start.
func fakeEnv(t *testing.T, sub *Subcase, name string, start int) map[string]string {
	t.Helper()
	f, err := os.Open(filepath.Join(sub.ArtifactDir, name+"-"+strconv.Itoa(start)+".stdout.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	if !sc.Scan() {
		t.Fatalf("no output from %s start %d", name, start)
	}
	var m map[string]string
	if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestChildProcessReadyKillAndExplicitEnv(t *testing.T) {
	// Values in the runner's environment must never reach the child.
	t.Setenv(EnvMemtableMaxBytes, "999")
	t.Setenv(EnvBootstrapFailures, "inherited")
	t.Setenv(EnvTestMode, "inherited")

	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-001")
	sub, err := c.Subcase("main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub.DataDir, "probe.bin"), []byte{1, 2, 3}, 0o644); err != nil {
		t.Fatal(err)
	}
	node, err := c.NewNode(sub, "node", "")
	if err != nil {
		t.Fatal(err)
	}
	cl := c.NewClient(sub, node)

	if err := node.Start(ctx, StartOptions{TestMode: true, MemtableMaxBytes: 4096}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, cl, node); err != nil {
		t.Fatal(err)
	}
	if err := node.Start(ctx, StartOptions{}); err == nil {
		t.Fatal("second Start while running succeeded")
	}

	// Offline edits are refused while the process holds the directory.
	if _, err := sub.PatchByte("probe.bin", 0, 9); !errors.Is(err, ErrDirBusy) {
		t.Fatalf("PatchByte while running: %v, want ErrDirBusy", err)
	}
	other, _ := c.Subcase("clone")
	if err := other.CloneDataFrom(sub); !errors.Is(err, ErrDirBusy) {
		t.Fatalf("clone while running: %v, want ErrDirBusy", err)
	}

	if err := node.Kill(); err != nil {
		t.Fatal(err)
	}
	exit, err := WaitExit(ctx, node)
	if err != nil {
		t.Fatal(err)
	}
	if !exit.Killed || exit.Code != -1 || exit.Signal != "killed" || exit.Start != 1 {
		t.Fatalf("exit = %+v, want SIGKILL by harness", exit)
	}
	if node.Running() {
		t.Fatal("Running after exit")
	}

	edit, err := sub.PatchByte("probe.bin", 1, 9)
	if err != nil {
		t.Fatalf("PatchByte after exit: %v", err)
	}
	if *edit.OldByte != 2 || *edit.NewByte != 9 || edit.LengthBefore != 3 || edit.Offset != 1 {
		t.Fatalf("edit = %+v", edit)
	}
	if err := other.CloneDataFrom(sub); err != nil {
		t.Fatalf("clone after exit: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(other.DataDir, "probe.bin"))
	if err != nil || string(got) != "\x01\x09\x03" {
		t.Fatalf("clone content %v, %v", got, err)
	}

	env := fakeEnv(t, sub, "node", 1)
	if env[EnvTestMode] != "true" || env[EnvMemtableMaxBytes] != "4096" {
		t.Fatalf("child env = %v", env)
	}
	if _, ok := env[EnvBootstrapFailures]; ok {
		t.Fatalf("bootstrap variable inherited: %v", env)
	}
}

func TestChildProcessRestartAndBootstrapEnv(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-002")
	sub, _ := c.Subcase("main")
	node, err := c.NewNode(sub, "node", "")
	if err != nil {
		t.Fatal(err)
	}
	cl := c.NewClient(sub, node)
	if err := node.Start(ctx, StartOptions{TestMode: true}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, cl, node); err != nil {
		t.Fatal(err)
	}
	rules := []FailpointRule{{Token: "recovery-crash-1", Name: "recovery.after-manifest-load", Action: ActionCrash}}
	if err := Restart(ctx, node, StartOptions{BootstrapRules: rules}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, cl, node); err != nil {
		t.Fatal(err)
	}
	if node.Starts() != 2 {
		t.Fatalf("starts = %d", node.Starts())
	}
	env := fakeEnv(t, sub, "node", 2)
	if _, ok := env[EnvTestMode]; ok {
		t.Fatalf("TEST_MODE set though TestMode=false: %v", env)
	}
	raw, err := base64.StdEncoding.DecodeString(env[EnvBootstrapFailures])
	if err != nil {
		t.Fatal(err)
	}
	var decoded []FailpointRule
	if err := json.Unmarshal(raw, &decoded); err != nil || len(decoded) != 1 || decoded[0].Token != "recovery-crash-1" {
		t.Fatalf("bootstrap = %s (%v)", raw, err)
	}
	if exits := countKind(c.Trace, EventProcessExit); exits != 1 {
		t.Fatalf("process.exit events = %d, want 1", exits)
	}
}

func countKind(tr *Trace, kind string) int {
	n := 0
	for _, e := range tr.Events() {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

func TestChildProcessExitCodeEndsWaitAtOnce(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-003")
	sub, _ := c.Subcase("main")
	node, _ := c.NewNode(sub, "node", "")
	cl := c.NewClient(sub, node)
	if err := node.Start(ctx, StartOptions{NodeID: "exit-7"}); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	err := WaitReady(ctx, cl, node)
	var exited *ExitedError
	if !errors.As(err, &exited) {
		t.Fatalf("WaitReady = %v, want ExitedError", err)
	}
	if exited.Exit.Code != 7 || exited.Exit.Killed {
		t.Fatalf("exit = %+v", exited.Exit)
	}
	if time.Since(began) > 10*time.Second {
		t.Fatal("WaitReady ran to its deadline instead of seeing the exit")
	}
}

func TestNewNodeRejectsDuplicateNameInSubcase(t *testing.T) {
	c := newTestCase(t, "CP1-TEST-010")
	sub, err := c.Subcase("main")
	if err != nil {
		t.Fatal(err)
	}
	first, err := c.NewNode(sub, "node", "")
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(sub.ArtifactDir, "node.cluster.json")
	before, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.NewNode(sub, "node", ""); err == nil {
		t.Fatal("second node with the same name in one subcase was accepted")
	}
	after, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("rejected node overwrote the config of the first node")
	}
	if pub, adm := first.Ports(); !strings.Contains(string(after), strconv.Itoa(pub)) || !strings.Contains(string(after), strconv.Itoa(adm)) {
		t.Fatal("config on disk does not match the first node's ports")
	}
	// The same name is free in another subcase (its own artifact directory).
	other, err := c.Subcase("other")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.NewNode(other, "node", ""); err != nil {
		t.Fatalf("same name in another subcase: %v", err)
	}
}

func TestSecondProcessOwnPortsFailsOnLock(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-004")
	sub, _ := c.Subcase("startup-guard")
	first, _ := c.NewNode(sub, "first", "")
	second, err := c.NewNode(sub, "second", sub.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	p1, a1 := first.Ports()
	p2, a2 := second.Ports()
	if p1 == p2 || a1 == a2 || p1 == a2 || a1 == p2 {
		t.Fatalf("ports overlap: %d/%d and %d/%d", p1, a1, p2, a2)
	}
	cl := c.NewClient(sub, first)
	if err := first.Start(ctx, StartOptions{TestMode: true}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, cl, first); err != nil {
		t.Fatal(err)
	}
	if err := second.Start(ctx, StartOptions{TestMode: true}); err != nil {
		t.Fatal(err)
	}
	exit, err := WaitExit(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	if exit.Code != 3 {
		t.Fatalf("second exit = %+v, want code 3", exit)
	}
	if !first.Running() {
		t.Fatal("first process ended")
	}
	out, err := os.ReadFile(filepath.Join(sub.ArtifactDir, "second-1.stdout.log"))
	if err != nil || !strings.Contains(string(out), `"lock.busy"`) {
		t.Fatalf("second stdout %q, %v", out, err)
	}
	// The directory is still busy: the first process holds it.
	if _, err := sub.PatchByte("LOCK", 0, 1); !errors.Is(err, ErrDirBusy) {
		t.Fatalf("PatchByte = %v, want ErrDirBusy", err)
	}
}

func TestWaitFailedChildProcess(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-005")
	sub, _ := c.Subcase("main")
	node, _ := c.NewNode(sub, "node", "")
	cl := c.NewClient(sub, node)
	if err := node.Start(ctx, StartOptions{NodeID: "failed", TestMode: true}); err != nil {
		t.Fatal(err)
	}
	st, err := WaitFailed(ctx, cl, node)
	if err != nil {
		t.Fatal(err)
	}
	if st.Lifecycle != LifecycleFailed || st.LastFatalError == nil || st.LastFatalError.Code != "WAL_FRAME" {
		t.Fatalf("status = %+v", st)
	}
	if !node.Running() {
		t.Fatal("process ended")
	}
}

func TestCleanupIsIdempotentAndKeepsArtifacts(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-006")
	sub, _ := c.Subcase("main")
	node, _ := c.NewNode(sub, "node", "")
	cl := c.NewClient(sub, node)
	if err := node.Start(ctx, StartOptions{TestMode: true}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, cl, node); err != nil {
		t.Fatal(err)
	}
	if err := cl.Put(ctx, "alpha", []byte{0}).Expect(200, ""); err != nil {
		t.Fatal(err)
	}
	if err := c.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Cleanup(ctx); err != nil {
		t.Fatalf("second cleanup: %v", err)
	}
	if node.Running() {
		t.Fatal("node still running")
	}
	if _, err := os.Stat(c.WorkDir()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("work dir after cleanup: %v", err)
	}
	data, err := os.ReadFile(c.TracePath())
	if err != nil {
		t.Fatal(err)
	}
	var doc TraceFile
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.CaseID != "CP1-TEST-006" || doc.Seed != "12345" || doc.SchemaVersion != 1 {
		t.Fatalf("trace header = %+v", doc)
	}
	kinds := map[string]bool{}
	for _, e := range doc.Events {
		kinds[e.Kind] = true
	}
	for _, k := range []string{EventProcessStart, EventHTTPInvoke, EventHTTPSent, EventHTTPComplete, EventProcessKill, EventProcessExit, EventWait} {
		if !kinds[k] {
			t.Errorf("trace has no %s event", k)
		}
	}
	paths := c.ArtifactPaths()
	if paths[0] != c.TracePath() || len(paths) < 4 {
		t.Fatalf("artifact paths = %v", paths)
	}
	for _, p := range paths {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("artifact %s: %v", p, err)
		}
	}
}

func TestCleanupClosesCase(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-007")
	sub, _ := c.Subcase("main")
	node, err := c.NewNode(sub, "node", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(ctx, StartOptions{TestMode: true}); err != nil {
		t.Fatal(err)
	}
	if err := c.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	// A scenario woken by the cleanup (its process was killed) must not
	// leave a new process behind, even with a live context.
	if err := Restart(context.Background(), node, StartOptions{TestMode: true}); !errors.Is(err, ErrCaseClosed) {
		t.Fatalf("Restart after cleanup = %v, want ErrCaseClosed", err)
	}
	if err := node.Start(context.Background(), StartOptions{}); !errors.Is(err, ErrCaseClosed) {
		t.Fatalf("Start after cleanup = %v, want ErrCaseClosed", err)
	}
	if node.Running() || node.Starts() != 1 {
		t.Fatalf("after cleanup: running %v, starts %d", node.Running(), node.Starts())
	}
	if _, err := c.NewNode(sub, "late", ""); !errors.Is(err, ErrCaseClosed) {
		t.Fatalf("NewNode after cleanup = %v, want ErrCaseClosed", err)
	}
	if _, err := c.Subcase("late"); !errors.Is(err, ErrCaseClosed) {
		t.Fatalf("Subcase after cleanup = %v, want ErrCaseClosed", err)
	}
}

func TestEndedContextStartsNothing(t *testing.T) {
	c := newTestCase(t, "CP1-TEST-008")
	sub, _ := c.Subcase("main")
	node, err := c.NewNode(sub, "node", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := node.Start(ctx, StartOptions{TestMode: true}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start with ended ctx = %v, want context.Canceled", err)
	}
	if err := Restart(ctx, node, StartOptions{TestMode: true}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Restart with ended ctx = %v, want context.Canceled", err)
	}
	if node.Running() || node.Starts() != 0 || countKind(c.Trace, EventProcessStart) != 0 {
		t.Fatalf("a process was started: running %v, starts %d", node.Running(), node.Starts())
	}
}

// A stopped node keeps its ports until Cleanup: the kernel may offer them
// again, but a node created meanwhile must not get them, or the stopped
// node could not restart (code review).
func TestPortsStayReservedUntilCleanup(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-011")
	sub, _ := c.Subcase("main")
	a, err := c.NewNode(sub, "a", "")
	if err != nil {
		t.Fatal(err)
	}
	cl := c.NewClient(sub, a)
	if err := a.Start(ctx, StartOptions{TestMode: true}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, cl, a); err != nil {
		t.Fatal(err)
	}
	if err := a.Kill(); err != nil {
		t.Fatal(err)
	}
	if _, err := WaitExit(ctx, a); err != nil {
		t.Fatal(err)
	}
	pa, aa := a.Ports()

	// The kernel hands A's now free ports out first.
	orig := listenLoopback
	t.Cleanup(func() { listenLoopback = orig })
	offered := []int{pa, aa}
	listenLoopback = func() (net.Listener, error) {
		if len(offered) > 0 {
			p := offered[0]
			offered = offered[1:]
			return net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(p))
		}
		return orig()
	}
	b, err := c.NewNode(sub, "b", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(offered) != 0 {
		t.Fatalf("A's ports were not offered: %v", offered)
	}
	pb, ab := b.Ports()
	for _, p := range []int{pb, ab} {
		if p == pa || p == aa {
			t.Fatalf("B got A's port: A %d/%d, B %d/%d", pa, aa, pb, ab)
		}
	}

	// A still restarts on its own ports.
	if err := a.Start(ctx, StartOptions{TestMode: true}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, cl, a); err != nil {
		t.Fatal(err)
	}

	if err := c.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	for _, p := range []int{pa, aa, pb, ab} {
		if portReserved(p) {
			t.Fatalf("port %d still reserved after cleanup", p)
		}
	}
}

// TestNewNodeReleasesPortsWhenCaseClosesMeanwhile covers Cleanup starting
// while NewNode runs: the node is never added to the case, so Cleanup does
// not release its ports and NewNode must.
func TestNewNodeReleasesPortsWhenCaseClosesMeanwhile(t *testing.T) {
	c := newTestCase(t, "CP1-TEST-012")
	sub, _ := c.Subcase("main")

	// Cleanup begins after the gate passed, while the ports are chosen.
	orig := listenLoopback
	t.Cleanup(func() { listenLoopback = orig })
	var got []int
	listenLoopback = func() (net.Listener, error) {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		l, err := orig()
		if err == nil {
			got = append(got, l.Addr().(*net.TCPAddr).Port)
		}
		return l, err
	}
	n, err := c.NewNode(sub, "a", "")
	if !errors.Is(err, ErrCaseClosed) {
		t.Fatalf("NewNode after close: node %v, err %v", n, err)
	}
	if len(got) < 2 {
		t.Fatalf("ports were not chosen: %v", got)
	}
	for _, p := range got {
		if portReserved(p) {
			t.Fatalf("port %d still reserved after NewNode returned ErrCaseClosed", p)
		}
	}
}
