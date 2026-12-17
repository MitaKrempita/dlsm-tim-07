// Owner: Fića (dispatcher). Each inspector belongs to the owner of its
// format: manifest Mita, wal Paja, sstable Dimi (CLAUDE.md §4).
//
// inspect.go is "dlsm inspect": it parses the command line and calls the
// inspector registered for the kind (spec §25).
//
//	dlsm inspect manifest [--data-dir=<dir>]
//	dlsm inspect wal [--data-dir=<dir>] [--partition=<0..15>]            (--partition: CP2, Paja)
//	dlsm inspect sstable [--data-dir=<dir>] [--partition=<0..15>] <file-or-tableId>   (--partition: CP2, Dimi)
//	dlsm inspect replication [--data-dir=<dir>] --partition=<0..15>   (CP2, Paja)
//
// Exit codes (the contract dbctl passes on unchanged):
//
//	0  VALID or TORN_TAIL (a torn tail is reported, never cut)
//	1  CORRUPT, a missing requested object or an unsupported version
//	2  wrong usage
//	3  the inspector for this kind is not implemented yet
//
// Inspectors only read (spec §25): they never truncate, delete, normalise
// or run the cleanup of recovery, and never take LOCK, so they also work
// on the read-only snapshot dbctl makes while the service runs. Output is
// deterministic: segments and tables by numeric ID, records by position,
// index entries by key.

package main

import (
	"flag"
	"fmt"
	"io"
)

// DefaultDataDir is the standalone volume (spec §3).
const DefaultDataDir = "/var/lib/dlsm"

// exitNotImplemented is returned for a kind with no inspector yet.
const exitNotImplemented = 3

// Inspector kinds (spec §25).
const (
	inspectManifest = "manifest"
	inspectWAL      = "wal"
	inspectSSTable  = "sstable"
	// inspectReplication reads partitions/p-NN/replication/replication.log
	// of a cluster storage volume (CP2 §28.2).
	inspectReplication = "replication"
)

// InspectRequest is one inspector call.
type InspectRequest struct {
	// DataDir is --data-dir: the root holding lsm/ (spec §14).
	DataDir string
	// Target is <file-or-tableId> for sstable, "" otherwise. The
	// inspector decides whether it names a file or a tableId.
	Target string
	// Partition is --partition for replication (required), wal and sstable
	// (optional: the engine of partitions/p-NN/ on a cluster volume), -1
	// otherwise.
	Partition int
	Stdout    io.Writer
	Stderr    io.Writer
}

// InspectFunc inspects and returns the exit code: 0 for VALID or
// TORN_TAIL, 1 for CORRUPT, a missing object or an unsupported version,
// 2 for a target that cannot be a file or a tableId. Any other value is
// reported as 1.
type InspectFunc func(req InspectRequest) int

// inspectors is the registry. An owner adds an inspector from an init
// function in a file of their own (e.g. cmd/dlsm/inspect_wal.go):
//
//	func init() { registerInspector(inspectWAL, inspectWALSegments) }
//
// It is filled only by init functions and read afterwards, so it needs no
// lock; it holds no engine state (CLAUDE.md §1).
var inspectors = map[string]InspectFunc{}

// registerInspector adds the inspector for kind. It panics for an unknown
// kind or a second registration, so a mistake fails every test at once.
func registerInspector(kind string, fn InspectFunc) {
	switch kind {
	case inspectManifest, inspectWAL, inspectSSTable, inspectReplication:
	default:
		panic("dlsm: unknown inspector kind " + kind)
	}
	if fn == nil {
		panic("dlsm: nil inspector for " + kind)
	}
	if _, dup := inspectors[kind]; dup {
		panic("dlsm: inspector registered twice for " + kind)
	}
	inspectors[kind] = fn
}

const inspectUsage = `usage:
  dlsm inspect manifest [--data-dir=<dir>]
  dlsm inspect wal [--data-dir=<dir>] [--partition=<0..15>]
  dlsm inspect sstable [--data-dir=<dir>] [--partition=<0..15>] <file-or-tableId>
  dlsm inspect replication [--data-dir=<dir>] --partition=<0..15>
--data-dir defaults to /var/lib/dlsm; flags come before <file-or-tableId>.
`

// runInspect parses args (after "inspect") and runs the inspector from
// registry.
func runInspect(args []string, stdout, stderr io.Writer, registry map[string]InspectFunc) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, inspectUsage)
		return exitUsage
	}
	kind := args[0]
	switch kind {
	case inspectManifest, inspectWAL, inspectSSTable, inspectReplication:
	default:
		fmt.Fprintf(stderr, "dlsm inspect: unknown kind %q\n", kind)
		fmt.Fprint(stderr, inspectUsage)
		return exitUsage
	}
	fs := flag.NewFlagSet("inspect "+kind, flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", DefaultDataDir, "root of the persistent state")
	partition := fs.Int("partition", -1, "partition 0..15 (replication, wal, sstable)")
	if err := fs.Parse(args[1:]); err != nil {
		fmt.Fprint(stderr, inspectUsage)
		return exitUsage
	}
	if *dataDir == "" {
		fmt.Fprintln(stderr, "dlsm inspect: --data-dir is empty")
		return exitUsage
	}
	req := InspectRequest{DataDir: *dataDir, Partition: -1, Stdout: stdout, Stderr: stderr}
	switch {
	case kind == inspectReplication && (*partition < 0 || *partition > 15):
		fmt.Fprintln(stderr, "dlsm inspect replication: --partition=<0..15> is required")
		fmt.Fprint(stderr, inspectUsage)
		return exitUsage
	case (kind == inspectWAL || kind == inspectSSTable) && *partition != -1 && (*partition < 0 || *partition > 15):
		fmt.Fprintf(stderr, "dlsm inspect %s: --partition must be 0..15\n", kind)
		return exitUsage
	case kind == inspectManifest && *partition != -1:
		fmt.Fprintf(stderr, "dlsm inspect %s: --partition is only for replication, wal and sstable\n", kind)
		return exitUsage
	case kind == inspectSSTable && fs.NArg() != 1:
		fmt.Fprintln(stderr, "dlsm inspect sstable: exactly one <file-or-tableId> is required")
		fmt.Fprint(stderr, inspectUsage)
		return exitUsage
	case kind == inspectSSTable:
		req.Target = fs.Arg(0)
		if req.Target == "" {
			fmt.Fprintln(stderr, "dlsm inspect sstable: <file-or-tableId> is empty")
			return exitUsage
		}
		req.Partition = *partition
	case kind == inspectReplication && fs.NArg() != 0:
		fmt.Fprintf(stderr, "dlsm inspect replication: unexpected argument %q\n", fs.Arg(0))
		return exitUsage
	case kind == inspectReplication:
		req.Partition = *partition
	case fs.NArg() != 0:
		fmt.Fprintf(stderr, "dlsm inspect %s: unexpected argument %q\n", kind, fs.Arg(0))
		fmt.Fprint(stderr, inspectUsage)
		return exitUsage
	case kind == inspectWAL:
		req.Partition = *partition
	}
	fn := registry[kind]
	if fn == nil {
		fmt.Fprintf(stderr, "dlsm inspect %s: inspector not implemented yet\n", kind)
		return exitNotImplemented
	}
	switch code := fn(req); code {
	case exitOK, exitFail, exitUsage:
		return code
	default:
		fmt.Fprintf(stderr, "dlsm inspect %s: inspector returned %d, reported as 1\n", kind, code)
		return exitFail
	}
}
