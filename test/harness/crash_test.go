//go:build unix

package harness

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"dlsm/internal/failpoint"
)

func TestExitKindOf(t *testing.T) {
	for _, tc := range []struct {
		name  string
		exit  Exit
		kind  string
		crash bool
	}{
		{"crash failpoint", Exit{Code: failpoint.CrashExitCode}, ExitKindCrash, true},
		{"crash, then a SIGKILL that came too late", Exit{Code: failpoint.CrashExitCode, KillAfterExit: true}, ExitKindCrash, true},
		{"harness SIGKILL", Exit{Code: -1, Signal: "killed", Killed: true}, ExitKindKilled, false},
		{"SIGKILL the harness did not send", Exit{Code: -1, Signal: "killed"}, ExitKindSignal, false},
		{"other signal", Exit{Code: -1, Signal: "terminated"}, ExitKindSignal, false},
		{"ordinary failure", Exit{Code: 1}, ExitKindStatus, false},
		{"Go runtime exit", Exit{Code: 2}, ExitKindStatus, false},
		{"clean exit", Exit{Code: 0}, ExitKindStatus, false},
	} {
		if got := ExitKindOf(tc.exit); got != tc.kind {
			t.Errorf("%s: kind %s, want %s", tc.name, got, tc.kind)
		}
		if got := tc.exit.Crashed(); got != tc.crash {
			t.Errorf("%s: Crashed %v, want %v", tc.name, got, tc.crash)
		}
	}
}

func TestReapRecordsExitKind(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-020")
	sub, _ := c.Subcase("main")
	for _, tc := range []struct {
		nodeID string
		kill   bool
		kind   string
	}{
		{"exit-99", false, ExitKindCrash},
		{"exit-7", false, ExitKindStatus},
		{"ready", true, ExitKindKilled},
	} {
		node, err := c.NewNode(sub, tc.nodeID, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := node.Start(ctx, StartOptions{NodeID: tc.nodeID}); err != nil {
			t.Fatal(err)
		}
		if tc.kill {
			if err := WaitReady(ctx, c.NewClient(sub, node), node); err != nil {
				t.Fatal(err)
			}
			if err := node.Kill(); err != nil {
				t.Fatal(err)
			}
		}
		exit, err := WaitExit(ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		if exit.Kind != tc.kind || exit.Kind != ExitKindOf(exit) {
			t.Fatalf("%s: exit %+v, want kind %s", tc.nodeID, exit, tc.kind)
		}
	}
}

func TestWaitCrashNeedsCrashExitAndTokenLine(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-021")
	sub, _ := c.Subcase("main")

	crash, _ := c.NewNode(sub, "crash", "")
	cl := c.NewClient(sub, crash)
	if err := crash.Start(ctx, StartOptions{NodeID: "exit-99"}); err != nil {
		t.Fatal(err)
	}
	exit, trig, err := WaitCrash(ctx, cl, crash, "fake-crash")
	if err != nil {
		t.Fatal(err)
	}
	if !exit.Crashed() || trig.Failpoint != "wal.after-record-prefix" || trig.Hit != 2 || trig.Trigger != 1 ||
		trig.PrefixBytes == nil || *trig.PrefixBytes != 17 || trig.FrameLength == nil || *trig.FrameLength != 40 {
		t.Fatalf("exit %+v trigger %+v", exit, trig)
	}
	var evidence *FailpointEvent
	for _, e := range c.Trace.Events() {
		if e.Kind == EventFailpointEvident {
			evidence = e.Failpoint
		}
	}
	if evidence == nil || evidence.Source != EvidenceLog || evidence.Exit == nil || !evidence.Exit.Crashed() ||
		evidence.State == nil || evidence.State.State != TokenTriggered || evidence.State.Name != "wal.after-record-prefix" {
		t.Fatalf("trace evidence %+v", evidence)
	}

	// The same crash does not prove another token.
	if _, _, err := WaitCrash(ctx, cl, crash, "other-token"); !errors.Is(err, ErrNoTrigger) {
		t.Fatalf("other token: %v, want ErrNoTrigger", err)
	}

	// An ordinary failure is not a crash, whatever its log says.
	plain, _ := c.NewNode(sub, "plain", "")
	if err := plain.Start(ctx, StartOptions{NodeID: "exit-7"}); err != nil {
		t.Fatal(err)
	}
	var unexpected *UnexpectedExitError
	if _, _, err := WaitCrash(ctx, c.NewClient(sub, plain), plain, "fake-crash"); !errors.As(err, &unexpected) ||
		unexpected.Exit.Code != 7 || unexpected.Want != ExitKindCrash {
		t.Fatalf("exit-7: %v", err)
	}

	// Nor is the harness's own SIGKILL.
	killed, _ := c.NewNode(sub, "killed", "")
	kcl := c.NewClient(sub, killed)
	if err := killed.Start(ctx, StartOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := WaitReady(ctx, kcl, killed); err != nil {
		t.Fatal(err)
	}
	if err := killed.Kill(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := WaitCrash(ctx, kcl, killed, "fake-crash"); !errors.As(err, &unexpected) || !unexpected.Exit.Killed {
		t.Fatalf("killed: %v", err)
	}
}

func TestFindTriggerSkipsOtherLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node-1.stdout.log")
	log := `not json
{"event":"failpoint.armed","token":"t1"}
{"event":"failpoint.triggered","failpoint":"wal.before-append","action":"PAUSE","token":"t1","hit":1,"trigger":1}
{"event":"failpoint.triggered","failpoint":"wal.before-append","action":"CRASH","token":"t2","hit":3,"trigger":1,"requestId":"CP1-MDL-002.1.4"}
`
	if err := os.WriteFile(path, []byte(log), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := FindTrigger(path, "t2")
	if err != nil {
		t.Fatal(err)
	}
	if got.Action != ActionCrash || got.Hit != 3 || got.RequestID == nil || *got.RequestID != "CP1-MDL-002.1.4" {
		t.Fatalf("got %+v", got)
	}
	if _, err := FindTrigger(path, "t3"); !errors.Is(err, ErrNoTrigger) {
		t.Fatalf("t3: %v", err)
	}
	events, err := LogEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"failpoint.armed", TriggerEvent, TriggerEvent}; !slices.Equal(events, want) {
		t.Fatalf("events %v, want %v", events, want)
	}
}

func TestWaitExitNeverReady(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-022")
	sub, _ := c.Subcase("main")

	crash, _ := c.NewNode(sub, "crash", "")
	if err := crash.Start(ctx, StartOptions{NodeID: "exit-99"}); err != nil {
		t.Fatal(err)
	}
	exit, err := WaitExitNeverReady(ctx, c.NewClient(sub, crash), crash)
	if err != nil || !exit.Crashed() {
		t.Fatalf("exit %+v, err %v", exit, err)
	}

	// A start that reports readiness fails the wait at once.
	ready, _ := c.NewNode(sub, "ready", "")
	if err := ready.Start(ctx, StartOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := WaitExitNeverReady(ctx, c.NewClient(sub, ready), ready); err == nil {
		t.Fatal("ready start accepted")
	}
	if !ready.Running() {
		t.Fatal("the wait must not stop the process")
	}
}

func TestWaitStatus(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-023")
	sub, _ := c.Subcase("main")
	node, _ := c.NewNode(sub, "node", "")
	cl := c.NewClient(sub, node)
	if err := node.Start(ctx, StartOptions{NodeID: "failed"}); err != nil {
		t.Fatal(err)
	}
	st, err := WaitStatus(ctx, cl, node, "failed", func(st *StorageStatus) (bool, string) {
		return st.Lifecycle == LifecycleFailed, st.Lifecycle
	})
	if err != nil || st.LastFatalError == nil {
		t.Fatalf("status %+v, err %v", st, err)
	}
}

func TestMakeDirRecordsEdit(t *testing.T) {
	c := newTestCase(t, "CP1-TEST-024")
	sub, _ := c.Subcase("dirs")
	for _, rel := range []string{"lsm", "lsm/wal"} {
		if _, err := sub.MakeDir(rel); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sub.MakeDir("lsm/a/b"); err == nil {
		t.Fatal("missing parent accepted")
	}
	if _, err := sub.MakeDir("../outside"); err == nil {
		t.Fatal("path outside the data directory accepted")
	}
	if fi, err := os.Stat(filepath.Join(sub.DataDir, "lsm", "wal")); err != nil || !fi.IsDir() {
		t.Fatalf("lsm/wal: %v", err)
	}
	n := 0
	for _, e := range c.Trace.Events() {
		if e.Kind == EventFileEdit && e.File.Edit == EditMkdir {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("%d mkdir edits in the trace, want 2", n)
	}
}
