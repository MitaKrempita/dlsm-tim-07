// Owner: Fića.
//
// args.go parses the command line. A syntax error, a missing seed or a
// suite other than checkpoint-1 or checkpoint-2 is a usage error (exit 2, no report: the
// report name needs the seed). Selection and parameter errors are found
// later, once the seed is known, so that they still produce a report.

package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"dlsm/test/harness"
)

const Suite = "checkpoint-1"
const clusterSuite = "checkpoint-2"

// EnvRunID is how ./dbctl test hands its generated run ID to the runner,
// so the volume name and the work directories share it.
const EnvRunID = "DLSM_TESTS_RUN_ID"

// options are the runner's environment defaults; flags override them.
type options struct {
	WorkRoot       string
	ReportsDir     string
	DlsmBinary     string
	ConfigTemplate string
	RunID          string
	// Grace bounds the wait for a scenario that is still running after
	// its budget ended and the case cleanup killed its processes.
	Grace time.Duration
}

// DefaultWorkRoot is where ./dbctl test mounts the per-run volume. The
// image does not create it, so a run without the mount fails in setup
// instead of writing data to the container layer (spec §3).
const DefaultWorkRoot = "/var/lib/dlsm-tests"

func defaultOptions() options {
	return options{
		WorkRoot:       DefaultWorkRoot,
		ReportsDir:     "reports",
		DlsmBinary:     harness.DefaultDlsmBinary,
		ConfigTemplate: harness.DefaultConfigTemplate,
		RunID:          os.Getenv(EnvRunID),
		Grace:          10 * time.Second,
	}
}

// invocation is a parsed command line.
type invocation struct {
	Suite   string
	List    bool
	Seed    uint64
	SeedSet bool
	Cases   []string // as given, duplicates removed
	Params  []string // raw "[ID.]name=value"
	Opts    options
}

type listFlag struct{ values *[]string }

func (l listFlag) String() string { return "" }
func (l listFlag) Set(v string) error {
	*l.values = append(*l.values, v)
	return nil
}

func usage(w io.Writer) {
	fmt.Fprintf(w, `usage:
  dlsm-tests %[1]s|checkpoint-2 --list
  dlsm-tests %[1]s|checkpoint-2 --seed N [--case ID]... [--param [ID.]name=value]...
  dlsm-tests smoke put|get --public-url URL [--seed N]   (client of ./dbctl smoke)

  --list              print the suite’s scenario IDs, one per line
  --seed N            unsigned 64-bit decimal seed, required to run
  --case ID           run only this scenario (repeatable; default all)
  --param name=value  override a scenario parameter; "ID.name=value"
                      limits it to one scenario (repeatable)
  --work-root DIR     mounted per-run volume (default %[2]s)
  --reports-dir DIR   report directory (default reports)
  --dlsm-binary PATH  production dlsm binary
  --config-template PATH
                      cluster.json the instance configs are made from
  --run-id ID         run ID (default $%[3]s or generated)
`, Suite, DefaultWorkRoot, EnvRunID)
}

// parseArgs parses args (without the program name).
func parseArgs(args []string, def options, stderr io.Writer) (invocation, error) {
	inv := invocation{Opts: def}
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		usage(stderr)
		return inv, errors.New("missing suite name")
	}
	if args[0] != Suite && args[0] != clusterSuite {
		return inv, fmt.Errorf("unknown suite %q; expected %s or %s", args[0], Suite, clusterSuite)
	}
	inv.Suite = args[0]
	fs := flag.NewFlagSet("dlsm-tests "+inv.Suite, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { usage(stderr) }
	fs.BoolVar(&inv.List, "list", false, "")
	fs.Func("seed", "", func(v string) error {
		if inv.SeedSet {
			return errors.New("--seed given twice")
		}
		s, err := harness.ParseSeed(v)
		if err != nil {
			return fmt.Errorf("not an unsigned 64-bit decimal: %q", v)
		}
		inv.Seed, inv.SeedSet = s, true
		return nil
	})
	var cases []string
	fs.Var(listFlag{&cases}, "case", "")
	fs.Var(listFlag{&inv.Params}, "param", "")
	fs.StringVar(&inv.Opts.WorkRoot, "work-root", def.WorkRoot, "")
	fs.StringVar(&inv.Opts.ReportsDir, "reports-dir", def.ReportsDir, "")
	fs.StringVar(&inv.Opts.DlsmBinary, "dlsm-binary", def.DlsmBinary, "")
	fs.StringVar(&inv.Opts.ConfigTemplate, "config-template", def.ConfigTemplate, "")
	fs.StringVar(&inv.Opts.RunID, "run-id", def.RunID, "")
	if err := fs.Parse(args[1:]); err != nil {
		return inv, err
	}
	if fs.NArg() > 0 {
		return inv, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	for _, caseID := range cases {
		if !slices.Contains(inv.Cases, caseID) {
			inv.Cases = append(inv.Cases, caseID)
		}
	}
	if inv.List {
		if inv.SeedSet || len(cases) > 0 || len(inv.Params) > 0 {
			return inv, errors.New("--list takes no --seed, --case or --param")
		}
		return inv, nil
	}
	if !inv.SeedSet {
		return inv, errors.New("--seed N is required to run scenarios (--list needs none)")
	}
	if inv.Opts.RunID == "" {
		runID, err := newRunID()
		if err != nil {
			return inv, err
		}
		inv.Opts.RunID = runID
	}
	if !harness.ValidRequestID(inv.Opts.RunID) || inv.Opts.RunID == "." || inv.Opts.RunID == ".." {
		return inv, fmt.Errorf("invalid run id %q", inv.Opts.RunID)
	}
	return inv, nil
}

// newRunID names the resources of a run started without ./dbctl. It is
// not test data, so it does not come from the seed.
func newRunID() (string, error) {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate run id: %w", err)
	}
	return "run-" + hex.EncodeToString(b[:]), nil
}
