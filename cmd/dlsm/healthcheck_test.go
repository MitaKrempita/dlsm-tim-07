// Owner: Fića.

package main

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// configForAdmin writes a cluster.json whose admin port is the port of
// addr ("127.0.0.1:N").
func configForAdmin(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := strconv.Atoi(port)
	public := 1
	if n == 1 {
		public = 2
	}
	return writeConfig(t, fmt.Sprintf(`{"standalone":{"publicPort":%d,"adminPort":%d}}`, public, n))
}

func TestHealthcheckExitsZeroOnlyForReady(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   int
	}{
		{http.StatusOK, 0},
		{http.StatusServiceUnavailable, 1},
		{http.StatusInternalServerError, 1},
		{http.StatusTemporaryRedirect, 1}, // never followed
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			var gotPath, gotMethod string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath, gotMethod = r.URL.Path, r.Method
				if tc.status == http.StatusTemporaryRedirect {
					w.Header().Set("Location", "/health/live")
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()
			var stderr bytes.Buffer
			code := healthcheck([]string{"--config=" + configForAdmin(t, srv.Listener.Addr().String())}, &stderr, 2*time.Second)
			if code != tc.want {
				t.Fatalf("exit = %d, want %d; stderr %q", code, tc.want, stderr.String())
			}
			if gotMethod != http.MethodGet || gotPath != "/health/ready" {
				t.Fatalf("request %s %s, want GET /health/ready", gotMethod, gotPath)
			}
			if tc.want == 0 && stderr.Len() != 0 {
				t.Fatalf("stderr on success: %q", stderr.String())
			}
		})
	}
}

func TestHealthcheckFailsWithExitOne(t *testing.T) {
	// A port nothing listens on: take one and close it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := configForAdmin(t, ln.Addr().String())
	ln.Close()

	// A server that never answers: the deadline must end the probe.
	block := make(chan struct{})
	hang := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-block }))
	defer hang.Close()
	defer close(block)
	hanging := configForAdmin(t, hang.Listener.Addr().String())

	for _, tc := range []struct {
		name string
		args []string
	}{
		{"connection refused", []string{"--config=" + closed}},
		{"no answer", []string{"--config=" + hanging}},
		{"missing config", []string{"--config=" + filepath.Join(t.TempDir(), "absent.json")}},
		{"unknown flag", []string{"--nope"}},
		{"positional argument", []string{"--config=" + closed, "extra"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			// Exit 2 is reserved by Docker for a health check, so every
			// failure, misuse included, is 1.
			if code := healthcheck(tc.args, &stderr, 300*time.Millisecond); code != 1 {
				t.Fatalf("exit = %d, want 1", code)
			}
			if stderr.Len() == 0 {
				t.Fatal("no diagnostic on stderr")
			}
		})
	}
}

func TestRunDispatchesHealthcheck(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"healthcheck", "--config=" + filepath.Join(t.TempDir(), "absent.json")}, &stdout, &stderr)
	if code != 1 || stdout.Len() != 0 {
		t.Fatalf("exit = %d, stdout %q; want 1 and nothing on stdout", code, stdout.String())
	}
}
