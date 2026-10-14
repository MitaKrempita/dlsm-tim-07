// Command dlsm runs the storage service ("serve") and the offline
// inspectors ("inspect manifest|wal|sstable").
//
// Owner: Fića. The subcommands are not implemented yet; this entry point
// exists so the image builds and the command line is fixed early.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
)

const usage = `usage:
  dlsm serve --node-id=<id> --data-dir=<dir> --config=<cluster.json>
  dlsm inspect manifest|wal|sstable <file-or-tableId>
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
