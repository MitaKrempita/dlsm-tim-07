// Owner: Fića.
//
// smoke.go is the client half of "./dbctl smoke", the smoke test on the
// real standalone container in its own Compose project (docs/tim/fica.md,
// item 10; spec File 01 §25.2, organization 1). dbctl drives the lifecycle
// from the host (up, kill, up, cleanup) and calls this command twice in a
// short-lived student-tests container on the project network, which has no
// Docker socket (File 01 §26.2):
//
//	dlsm-tests smoke put --public-url http://standalone:8080 --seed N
//	dlsm-tests smoke get --public-url http://standalone:8080 --seed N
//
// Both phases derive the same key and value from the seed, so nothing has
// to pass between the two containers. The value has non-text bytes
// (CLAUDE.md §10-K5). Request IDs are deterministic: "smoke.<seed>.0" for
// the PUT and "smoke.<seed>.1" for the GET (CLAUDE.md §10-K7). Calls go
// through the harness client, which never retries (K17) and checks every
// public envelope. Exit status: 0 when the phase passed, 1 when it did not,
// 2 for a usage error.

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"dlsm/test/harness"
)

// SmokeCommand is the dlsm-tests subcommand of the smoke test.
const SmokeCommand = "smoke"

// smokeCaseID prefixes the smoke test's request IDs. It is not a CP1
// scenario ID and never appears in a report.
const smokeCaseID = "smoke"

// DefaultSmokeSeed is the seed when --seed is absent; ./dbctl smoke passes
// its own (the same default).
const DefaultSmokeSeed uint64 = 12345

// smokePlan is what both phases of one seed agree on.
type smokePlan struct {
	Key   string
	Value []byte
	PutID string
	GetID string
}

// newSmokePlan derives the key, the value (1024..4096 bytes, at least one
// non-text byte) and the request IDs from seed alone.
func newSmokePlan(seed uint64) smokePlan {
	gen := harness.NewGen(seed)
	key := "smoke-" + gen.Key(8, 16)
	value := gen.Value(1024 + gen.Rand().IntN(3073))
	prefix := smokeCaseID + "." + harness.FormatSeed(seed) + "."
	return smokePlan{Key: key, Value: value, PutID: prefix + "0", GetID: prefix + "1"}
}

// smokeEndpoints is the public URL of the service under test; the smoke
// test makes no admin call.
type smokeEndpoints struct{ public string }

func (e smokeEndpoints) PublicBaseURL() string { return e.public }
func (e smokeEndpoints) AdminBaseURL() string  { return "" }

func smokeUsage(w io.Writer) {
	fmt.Fprintf(w, `usage:
  dlsm-tests %[1]s put|get --public-url URL [--seed N]

  put   PUT the seed's key and value; passes on 200
  get   GET the seed's key; passes on 200 with the same bytes
  --public-url URL  base URL of the public port, e.g. http://standalone:8080
  --seed N          unsigned 64-bit decimal (default %[2]d); both phases need the same
`, SmokeCommand, DefaultSmokeSeed)
}

// runSmoke is "dlsm-tests smoke ..." without the process; args exclude
// "smoke".
func runSmoke(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help") {
		smokeUsage(stderr)
		return 0
	}
	if len(args) == 0 || (args[0] != "put" && args[0] != "get") {
		smokeUsage(stderr)
		return 2
	}
	phase := args[0]
	fs := flag.NewFlagSet("dlsm-tests "+SmokeCommand+" "+phase, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { smokeUsage(stderr) }
	publicURL := fs.String("public-url", "", "")
	seed := DefaultSmokeSeed
	fs.Func("seed", "", func(v string) error {
		s, err := harness.ParseSeed(v)
		if err != nil {
			return fmt.Errorf("not an unsigned 64-bit decimal: %q", v)
		}
		seed = s
		return nil
	})
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "dlsm-tests %s: unexpected argument %q\n", SmokeCommand, fs.Arg(0))
		return 2
	}
	base, err := smokeBaseURL(*publicURL)
	if err != nil {
		fmt.Fprintf(stderr, "dlsm-tests %s: %v\n", SmokeCommand, err)
		return 2
	}

	plan := newSmokePlan(seed)
	ids, err := harness.NewRequestIDs(smokeCaseID, seed)
	if err != nil {
		fmt.Fprintf(stderr, "dlsm-tests %s: %v\n", SmokeCommand, err)
		return 2
	}
	client := harness.NewClient(smokeEndpoints{public: base}, harness.NewTrace(smokeCaseID, seed, ""), ids, phase)
	if phase == "put" {
		err = smokePut(ctx, client, plan, stdout)
	} else {
		err = smokeGet(ctx, client, plan, stdout)
	}
	if err != nil {
		fmt.Fprintf(stderr, "dlsm-tests %s %s: FAILED: %v\n", SmokeCommand, phase, err)
		return 1
	}
	return 0
}

// smokeBaseURL accepts only "http://host:port" (an optional trailing slash
// is dropped), because request paths are appended to it as they are.
func smokeBaseURL(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("--public-url is required")
	}
	raw = strings.TrimSuffix(raw, "/")
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.Path != "" || u.RawQuery != "" ||
		u.Fragment != "" || u.User != nil || u.Port() == "" {
		return "", fmt.Errorf("--public-url %q is not http://host:port", raw)
	}
	return raw, nil
}

func smokePut(ctx context.Context, c *harness.Client, plan smokePlan, stdout io.Writer) error {
	res := c.Call(ctx, harness.PutRequest(plan.Key, plan.Value).WithRequestID(plan.PutID))
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "smoke put: OK key=%s valueLen=%d valueSHA256=%s requestId=%s\n",
		plan.Key, len(plan.Value), smokeDigest(plan.Value), plan.PutID)
	return nil
}

func smokeGet(ctx context.Context, c *harness.Client, plan smokePlan, stdout io.Writer) error {
	res := c.Call(ctx, harness.GetRequest(plan.Key).WithRequestID(plan.GetID))
	if err := res.Expect(http.StatusOK, ""); err != nil {
		return err
	}
	if !res.Found {
		return fmt.Errorf("GET %s: 200 without a value", plan.GetID)
	}
	if !bytes.Equal(res.Value, plan.Value) {
		return fmt.Errorf("GET %s: value differs from the one PUT: got %d bytes (SHA-256 %s), want %d bytes (SHA-256 %s)",
			plan.GetID, len(res.Value), smokeDigest(res.Value), len(plan.Value), smokeDigest(plan.Value))
	}
	fmt.Fprintf(stdout, "smoke get: OK key=%s valueLen=%d valueSHA256=%s requestId=%s\n",
		plan.Key, len(res.Value), smokeDigest(res.Value), plan.GetID)
	return nil
}

func smokeDigest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
