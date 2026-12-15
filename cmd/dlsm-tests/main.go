// Command dlsm-tests lists and runs the Checkpoint 1 and 2 scenarios and writes
// reports/<suite>-<seed>.json (spec §32; spec File 01 §24.2, §25.3).
//
// Owner: Fića.
//
//	dlsm-tests checkpoint-1 --list
//	dlsm-tests checkpoint-1 --seed N [--case ID]... [--param [ID.]name=value]...
//	dlsm-tests smoke put|get --public-url URL [--seed N]
//
// "smoke" is the client half of ./dbctl smoke (smoke.go); it writes no
// report.
//
// It runs inside the student-tests image, where ./dbctl test mounts a
// fresh volume at the work root and ./reports at /work/reports. Exit
// status: 0 only when every selected scenario PASSED; 1 when a run ended
// with a scenario not PASSED; 2 for an invalid invocation or a report that
// could not be written. Whenever the command line parses and names a seed
// the report is written before the exit, also when the selection or a
// parameter is rejected or the setup fails (spec File 01 §25.3); a usage
// error (bad syntax, no seed, invalid run ID) exits 2 without a report.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"dlsm/test/scenarios"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr, scenarios.All(), defaultOptions())
	stop()
	os.Exit(code)
}
