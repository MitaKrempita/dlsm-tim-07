// Command dlsm runs the storage service ("serve") and the offline
// inspectors ("inspect manifest|wal|sstable").
//
// Owner: Fića. The subcommands are not implemented yet; this entry point
// exists so the image builds and the serve and inspect command lines are
// fixed early. A readiness probe subcommand is still missing: the standalone
// image has no curl or wget, so "./dbctl up standalone" needs one to wait for
// /health/ready through Docker, e.g. from a HEALTHCHECK (CLAUDE.md §10-L5).
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
)

// inspect takes --data-dir so the child-process runner in student-tests, which
// has no Docker socket, can read a scenario's own directory (spec File 01
// §25.2). Package flag stops at the first non-flag argument, so flags come
// before <file-or-tableId>.
const usage = `usage:
  dlsm serve --node-id=<id> --data-dir=<dir> --config=<cluster.json>
  dlsm inspect manifest [--data-dir=<dir>]
  dlsm inspect wal [--data-dir=<dir>]
  dlsm inspect sstable [--data-dir=<dir>] <file-or-tableId>
inspect reads /var/lib/dlsm unless --data-dir is given.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ContinueOnError)
		fs.SetOutput(stderr)
		fs.String("node-id", "", "configured node identity")
		fs.String("data-dir", "", "root of the persistent state")
		fs.String("config", "", "path to cluster.json")
		if err := fs.Parse(args[1:]); err != nil {
			return 2
		}
		fmt.Fprintln(stderr, "dlsm serve: not implemented yet")
		return 1
	case "inspect":
		fmt.Fprintln(stderr, "dlsm inspect: not implemented yet")
		return 1
	default:
		fmt.Fprint(stderr, usage)
		return 2
	}
}
