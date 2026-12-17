// Command dlsm runs the storage service ("serve"), the readiness probe of
// the standalone image ("healthcheck") and the offline inspectors
// ("inspect manifest|wal|sstable").
//
// Owner: Fića. serve.go starts the process (spec §3, §26.3; PI §20, §21.2),
// healthcheck.go is the Docker HEALTHCHECK (the image has no curl or wget,
// CLAUDE.md §10-L5), inspect.go dispatches to the inspectors the format
// owners register (spec §25). DESIGN.md, "cmd/dlsm", has the decisions.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

// Exit codes shared by the subcommands. serve also exits with
// failpoint.CrashExitCode (99) on a CRASH failpoint; inspect returns 3 for
// an inspector that does not exist yet (inspect.go); healthcheck uses only
// 0 and 1, because Docker reserves 2 (healthcheck.go).
const (
	exitOK    = 0
	exitFail  = 1
	exitUsage = 2
)

// inspect takes --data-dir so the child-process runner in student-tests, which
// has no Docker socket, can read a scenario's own directory (spec File 01
// §25.2). Package flag stops at the first non-flag argument, so flags come
// before <file-or-tableId>.
const usage = `usage:
  dlsm meta --node-id=<meta-id> --data-dir=<dir> --config=<cluster.json>
  dlsm bootstrap [--print]
  dlsm inspect metadata
  dlsm inspect routing <key>
  dlsm serve [--cluster] --node-id=<id> --data-dir=<dir> --config=<cluster.json>
  dlsm healthcheck [--config=<cluster.json>]
  dlsm inspect manifest [--data-dir=<dir>]
  dlsm inspect wal [--data-dir=<dir>] [--partition=<0..15>]
  dlsm inspect replication [--data-dir=<dir>] --partition=<0..15>
  dlsm inspect sstable [--data-dir=<dir>] <file-or-tableId>
healthcheck reads /etc/dlsm/cluster.json and inspect reads /var/lib/dlsm
unless the flag is given.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	switch args[0] {
	case "meta":
		const executable = "/usr/local/bin/dlsm-meta"
		err := syscall.Exec(executable, append([]string{executable}, args[1:]...), os.Environ())
		fmt.Fprintln(stderr, err)
		return exitFail
	case "serve":
		// Without NotifyContext a Go process ends abruptly on SIGTERM, in
		// the middle of started requests (DESIGN.md, "cmd/dlsm").
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
		defer stop()
		// After the first signal the default action comes back, so a
		// second SIGTERM or SIGINT ends a stop that hangs.
		go func() {
			<-ctx.Done()
			stop()
		}()
		return serve(ctx, args[1:], stdout, stderr, defaultServeDeps())
	case "healthcheck":
		return healthcheck(args[1:], stderr, healthcheckTimeout)

	case "bootstrap":
		return metadataCommand(args[1:], true, stdout, stderr)
	case "inspect":
		if len(args) > 1 && (args[1] == "metadata" || args[1] == "routing") {
			return metadataCommand(args[1:], false, stdout, stderr)
		}
		return runInspect(args[1:], stdout, stderr, inspectors)
	default:
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
}
