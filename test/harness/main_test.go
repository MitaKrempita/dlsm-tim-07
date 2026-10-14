//go:build unix

package harness

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
)

// TestMain doubles as a fake dlsm: the harness starts the test binary
// itself with "serve --node-id=... --data-dir=... --config=...". The real
// dlsm serve does not exist yet; the fake listens on the ports of its
// instance config, takes the flock on LOCK like dlsm (spec §14.1), and
// behaves according to --node-id:
//
//	exit-7   exit with code 7 at once
//	exit-99  log the activation of token "fake-crash" and exit with code
//	         99 at once (like a CRASH failpoint)
//	failed   ready 503, status lifecycle FAILED with lastFatalError
//	other    ready 200, status lifecycle READY
//
// A held LOCK prints {"event":"lock.busy"} and exits with code 3.
// fakeLock keeps the fake's LOCK file open for the life of the process.
var fakeLock *os.File

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		os.Exit(fakeServe(os.Args[2:]))
	}
	os.Exit(m.Run())
}

func fakeServe(args []string) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	nodeID := fs.String("node-id", "", "")
	dataDir := fs.String("data-dir", "", "")
	config := fs.String("config", "", "")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	out := json.NewEncoder(os.Stdout)
	env := map[string]any{"event": "fake.start", "nodeId": *nodeID}
	for _, name := range []string{EnvTestMode, EnvMemtableMaxBytes, EnvBootstrapFailures} {
		if v, ok := os.LookupEnv(name); ok {
			env[name] = v
		}
	}
	_ = out.Encode(env)
	switch *nodeID {
	case "exit-7":
		return 7
	case "exit-99":
		// Like a CRASH failpoint: the registry's activation line, then 99.
		_ = out.Encode(map[string]any{"event": TriggerEvent, "failpoint": "wal.after-record-prefix",
			"action": ActionCrash, "token": "fake-crash", "hit": 2, "trigger": 1,
			"prefixBytes": 17, "frameLength": 40})
		return 99
	}

	lock, err := os.OpenFile(filepath.Join(*dataDir, "LOCK"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = out.Encode(map[string]string{"event": "lock.busy"})
		return 3
	}
	fakeLock = lock // a reachable *os.File keeps the flock (CLAUDE.md §10-A13)

	data, err := os.ReadFile(*config)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	var cfg struct {
		Standalone struct {
			PublicPort int `json:"publicPort"`
			AdminPort  int `json:"adminPort"`
		} `json:"standalone"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	lifecycle, readyCode := LifecycleReady, http.StatusOK
	fatal := "null"
	if *nodeID == "failed" {
		lifecycle, readyCode = LifecycleFailed, http.StatusServiceUnavailable
		fatal = `{"code":"WAL_FRAME","message":"wal/wal-00000000000000000001.log offset 24"}`
	}
	admin := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/health/ready":
			w.WriteHeader(readyCode)
			fmt.Fprintf(w, `{"lifecycle":%q}`, lifecycle)
		case "/admin/v1/storage/status":
			fmt.Fprintf(w, `{"protocolVersion":1,"nodeId":%q,"lifecycle":%q,"lastFatalError":%s}`, *nodeID, lifecycle, fatal)
		case "/admin/v1/failpoints":
			fmt.Fprint(w, `{"status":"OK"}`)
		default:
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"status":"ERROR","code":"INVALID_REQUEST"}`)
		}
	})
	public := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		fmt.Fprintf(w, `{"status":"OK","requestId":%q,"partitionId":0,"epoch":0}`, r.Header.Get("X-Request-Id"))
	})
	serve := func(port int, h http.Handler) error {
		l, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			return err
		}
		go func() { _ = http.Serve(l, h) }()
		return nil
	}
	if err := serve(cfg.Standalone.AdminPort, admin); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := serve(cfg.Standalone.PublicPort, public); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	select {} // until SIGKILL
}
