//go:build linux

package harness

import (
	"syscall"
	"testing"
	"unsafe"
)

// waitExitedNoReap blocks until the child pid has exited, without reaping
// it (waitid with WNOWAIT), so it stays a zombie for Kill.
func waitExitedNoReap(t *testing.T, pid int) {
	t.Helper()
	const pPID = 1
	var info [128]byte // siginfo_t
	for {
		_, _, errno := syscall.Syscall6(syscall.SYS_WAITID, pPID, uintptr(pid),
			uintptr(unsafe.Pointer(&info[0])), syscall.WEXITED|syscall.WNOWAIT, 0, 0)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			t.Fatalf("waitid: %v", errno)
		}
		return
	}
}

// A process that exits on its own (code 99, like a CRASH failpoint) and
// gets Kill before reap must not be reported as killed by the harness:
// Process.Kill of an unreaped child returns nil.
func TestKillAfterOwnExitIsNotKilled(t *testing.T) {
	ctx := testCtx(t)
	c := newTestCase(t, "CP1-TEST-007")
	sub, _ := c.Subcase("main")
	node, err := c.NewNode(sub, "node", "")
	if err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	node.beforeWait = func() { <-gate }
	if err := node.Start(ctx, StartOptions{NodeID: "exit-99"}); err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	pid := node.cmd.Process.Pid
	node.mu.Unlock()
	waitExitedNoReap(t, pid)

	if !node.Running() {
		t.Fatal("not Running before reap")
	}
	if err := node.Kill(); err != nil {
		t.Fatal(err)
	}
	close(gate)
	exit, err := WaitExit(ctx, node)
	if err != nil {
		t.Fatal(err)
	}
	if exit.Code != 99 || exit.Signal != "" || exit.Killed || !exit.KillAfterExit {
		t.Fatalf("exit = %+v, want code 99, not killed by harness, kill after exit", exit)
	}
	for _, e := range c.Trace.Events() {
		if e.Kind == EventProcessExit && (e.Process.Exit.Killed || !e.Process.Exit.KillAfterExit) {
			t.Fatalf("trace exit = %+v", *e.Process.Exit)
		}
	}
}
