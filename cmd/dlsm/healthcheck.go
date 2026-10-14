// Owner: Fića.
//
// healthcheck.go is "dlsm healthcheck", the readiness probe of the
// standalone image, which has no curl or wget (CLAUDE.md §10-L5). Docker
// runs it as HEALTHCHECK, and "./dbctl up standalone" waits for the
// container to become healthy through "docker compose up --wait".
//
//	dlsm healthcheck [--config=<cluster.json>]
//
// It sends GET http://127.0.0.1:<standalone.adminPort>/health/ready with a
// 2 s deadline and exits 0 only for 200 (lifecycle READY, PI §20.1). Every
// other outcome, including a bad command line or config, exits 1: Docker
// reserves exit code 2 of a health check. Nothing is written to stdout;
// a short diagnostic goes to stderr, which Docker keeps in the health log.

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// healthcheckTimeout bounds the whole probe; the image's HEALTHCHECK
// --timeout is longer.
const healthcheckTimeout = 2 * time.Second

func healthcheck(args []string, stderr io.Writer, timeout time.Duration) int {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", DefaultConfigPath, "path to cluster.json")
	if err := fs.Parse(args); err != nil {
		return exitFail
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "dlsm healthcheck: unexpected argument %q\n", fs.Arg(0))
		return exitFail
	}
	p, err := loadPorts(*configPath)
	if err != nil {
		fmt.Fprintf(stderr, "dlsm healthcheck: %v\n", err)
		return exitFail
	}
	url := "http://127.0.0.1:" + strconv.Itoa(p.Admin) + "/health/ready"

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		fmt.Fprintf(stderr, "dlsm healthcheck: %v\n", err)
		return exitFail
	}
	client := &http.Client{
		// No proxy, no connection reuse, no redirects: the probe asks
		// exactly this process and reports exactly its answer.
		Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(stderr, "dlsm healthcheck: %v\n", err)
		return exitFail
	}
	// The body (lifecycle) is not needed; the status decides.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(stderr, "dlsm healthcheck: /health/ready answered %d\n", resp.StatusCode)
		return exitFail
	}
	return exitOK
}
