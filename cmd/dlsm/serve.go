// Owner: Fića.
//
// serve.go is "dlsm serve": one storage process of the standalone profile
// (spec §3). The startup order is fixed (spec §26.3, CLAUDE.md §10-G10):
//
//	flags → logger → TEST_MODE → DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64 →
//	MEMTABLE_MAX_BYTES → cluster.json ports → failpoint registry with the
//	bootstrap rules → fsio hook → counters → admin 8082 (RECOVERING) and
//	public 8080 (503) → engine construction and recovery
//
// Every configuration error stops the process with exit code 2 before
// anything touches the data directory: serve itself never opens it, only
// the engine does, and the engine is constructed last. A bad bootstrap
// value is a test configuration error, not lifecycle FAILED (spec §26.3).
//
// SIGTERM and SIGINT stop the process in order: release every failpoint
// pause (a paused operation may hold engineLock or maintenanceLock), shut
// both HTTP servers down within shutdownTimeout, close the engine, exit 0.
// Durability never depends on this (spec §3): tests stop the process with
// a CRASH failpoint or SIGKILL (CLAUDE.md §10-K2).

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/httpapi"
	"dlsm/internal/protocol"
	"dlsm/internal/stats"
)

// Environment variables read by serve (CLAUDE.md §6 "Env"). The engine
// reads none of them; serve passes the values on (CLAUDE.md §1).
const (
	envTestMode         = "TEST_MODE"
	envMemtableMaxBytes = "MEMTABLE_MAX_BYTES"
)

// defaultMemtableMaxBytes is 1 MiB (CLAUDE.md §6).
const defaultMemtableMaxBytes = 1 << 20

const (
	// shutdownTimeout bounds the whole orderly stop: Compose sends SIGKILL
	// 10 s after SIGTERM.
	shutdownTimeout = 8 * time.Second
	// readHeaderTimeout bounds how long a client may take to send the
	// request headers. There is no WriteTimeout: a request may wait for
	// its own deadline (up to 10 s) or at a PAUSE failpoint far longer.
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

// standalonePartition is the partition of every standalone request and
// hook (PI §16.4): partitionId 0.
const standalonePartition = 0

// serveDeps are the parts of serve that tests replace.
type serveDeps struct {
	newStorage      storageFactory
	lookupEnv       func(string) (string, bool)
	openEngine      EngineFactory
	listen          func(network, address string) (net.Listener, error)
	shutdownTimeout time.Duration
}

func defaultServeDeps() serveDeps {
	return serveDeps{
		lookupEnv:       os.LookupEnv,
		openEngine:      openEngine,
		newStorage:      newStorageRuntime,
		listen:          net.Listen,
		shutdownTimeout: shutdownTimeout,
	}
}

// serveConfig is the validated configuration of one process.
type serveConfig struct {
	NodeID           string
	DataDir          string
	ConfigPath       string
	Ports            ports
	Peers            map[string]string
	TestMode         bool
	MemtableMaxBytes int64
	Bootstrap        []failpoint.TokenRule
}

// serveFlags holds the three required flags.
type serveFlags struct {
	Cluster    bool
	NodeID     string
	DataDir    string
	ConfigPath string
}

// parseServeFlags parses the command line. All three flags are required
// and non-empty; positional arguments are refused.
func parseServeFlags(args []string, stderr io.Writer) (serveFlags, error) {
	var f serveFlags
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.BoolVar(&f.Cluster, "cluster", false, "run a cluster storage node")
	fs.StringVar(&f.NodeID, "node-id", "", "configured node identity (required)")
	fs.StringVar(&f.DataDir, "data-dir", "", "root of the persistent state (required)")
	fs.StringVar(&f.ConfigPath, "config", "", "path to cluster.json (required)")
	if err := fs.Parse(args); err != nil {
		return serveFlags{}, err
	}
	switch {
	case fs.NArg() != 0:
		return serveFlags{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case f.NodeID == "":
		return serveFlags{}, errors.New("--node-id is required")
	case f.DataDir == "":
		return serveFlags{}, errors.New("--data-dir is required")
	case f.ConfigPath == "":
		return serveFlags{}, errors.New("--config is required")
	}
	return f, nil
}

// parseTestMode reads TEST_MODE. Only "true" enables test mode; unset,
// empty and "false" disable it. Any other value is refused, so a typo
// never silently turns the failpoint API off (DESIGN.md, "cmd/dlsm").
func parseTestMode(value string, set bool) (bool, error) {
	if !set {
		return false, nil
	}
	switch value {
	case "true":
		return true, nil
	case "", "false":
		return false, nil
	}
	return false, fmt.Errorf("%s must be \"true\" or \"false\"", envTestMode)
}

// parseMemtableMaxBytes reads MEMTABLE_MAX_BYTES: unset means 1 MiB;
// otherwise decimal digits only (no sign, space or exponent) forming an
// integer in 1..2^63-1. Set but empty is refused.
func parseMemtableMaxBytes(value string, set bool) (int64, error) {
	if !set {
		return defaultMemtableMaxBytes, nil
	}
	if value == "" || strings.Trim(value, "0123456789") != "" {
		return 0, fmt.Errorf("%s must be a positive decimal integer", envMemtableMaxBytes)
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s is out of range", envMemtableMaxBytes)
	}
	if n <= 0 {
		return 0, fmt.Errorf("%s must be a positive decimal integer", envMemtableMaxBytes)
	}
	return n, nil
}

// loadServeConfig validates everything after the flags, in startup order.
// It reads the environment and cluster.json and nothing else.
func loadServeConfig(f serveFlags, lookupEnv func(string) (string, bool)) (serveConfig, error) {
	cfg := serveConfig{NodeID: f.NodeID, DataDir: f.DataDir, ConfigPath: f.ConfigPath}
	var err error
	v, set := lookupEnv(envTestMode)
	if cfg.TestMode, err = parseTestMode(v, set); err != nil {
		return serveConfig{}, err
	}
	// Unset and empty are the same for the bootstrap variable: no rules
	// (DESIGN.md, "internal/failpoint", Bootstrap).
	v, _ = lookupEnv(failpoint.BootstrapEnv)
	parseBootstrap := failpoint.ParseBootstrap
	if f.Cluster {
		parseBootstrap = failpoint.ParseClusterBootstrap
	}
	if cfg.Bootstrap, err = parseBootstrap(v, cfg.TestMode); err != nil {
		return serveConfig{}, err
	}
	v, set = lookupEnv(envMemtableMaxBytes)
	if cfg.MemtableMaxBytes, err = parseMemtableMaxBytes(v, set); err != nil {
		return serveConfig{}, err
	}
	if f.Cluster {
		cfg.Peers, err = loadStoragePeers(cfg.ConfigPath)
		cfg.Ports = ports{Public: 8080, Admin: 8082}
	} else {
		cfg.Ports, err = loadPorts(cfg.ConfigPath)
	}
	if err != nil {
		return serveConfig{}, err
	}
	return cfg, nil
}

// serve runs "dlsm serve" until ctx ends (SIGTERM or SIGINT) and returns
// the exit code: 0 after an orderly stop, 1 when a port cannot be served
// or the engine refuses to open, 2 for a usage or configuration error.
func serve(ctx context.Context, args []string, stdout, stderr io.Writer, deps serveDeps) int {
	flags, err := parseServeFlags(args, stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(stderr, "dlsm serve: %v\n", err)
		}
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	logger := newLogger(stdout, flags.NodeID, slog.LevelInfo)

	// A cluster volume must never be initialized as a standalone engine.
	// Until the node runtime can verify the committed map (CP2 §13), reject
	// both explicit cluster startup and a missing flag on a cluster node.
	if flags.Cluster && !protocol.ValidStorageNodeID(flags.NodeID) {
		configError(logger, stderr, errors.New("--cluster requires --node-id=storage-1 through storage-5"))
		return exitUsage
	}
	if !flags.Cluster && (strings.HasPrefix(flags.NodeID, "storage-") || strings.HasPrefix(flags.NodeID, "meta-")) {
		configError(logger, stderr, errors.New("a cluster node cannot serve in standalone mode"))
		return exitUsage
	}
	if flags.Cluster && deps.newStorage == nil {
		configError(logger, stderr, errors.New("cluster startup requires metadata bootstrap and the storage node runtime"))
		return exitUsage
	}

	cfg, err := loadServeConfig(flags, deps.lookupEnv)
	if err != nil {
		configError(logger, stderr, err)
		return exitUsage
	}

	if flags.Cluster {
		return serveStorage(ctx, cfg, logger, stderr, deps)
	}
	zero := standalonePartition
	reg := failpoint.New(failpoint.Options{
		TestMode: cfg.TestMode, Logger: logger, DefaultPartitionID: &zero,
	})
	// Before recovery and before any hook can run (spec §26.3).
	if err := reg.Install(cfg.Bootstrap); err != nil {
		configError(logger, stderr, err)
		return exitUsage
	}
	failpoint.SetDefault(reg)
	fsio.SetHook(failpoint.Hit)

	s := &server{
		cfg:      cfg,
		deps:     deps,
		log:      logger,
		reg:      reg,
		counters: stats.New(),
		holder:   newEngineHolder(cfg.NodeID),
	}
	return s.run(ctx)
}

// configError reports a configuration error: one log event on stdout and
// a short line on stderr. It is not lifecycle FAILED.
func configError(logger *slog.Logger, stderr io.Writer, err error) {
	logger.Error("serve.config.invalid", "code", "INVALID_CONFIGURATION", "reason", err.Error())
	fmt.Fprintf(stderr, "dlsm serve: %v\n", err)
}

// server is one running serve process.
type server struct {
	cfg      serveConfig
	deps     serveDeps
	log      *slog.Logger
	reg      *failpoint.Registry
	counters *stats.Counters
	holder   *engineHolder
}

// openResult is what the engine factory returned.
type openResult struct {
	engine Engine
	err    error
}

func (s *server) run(ctx context.Context) int {
	ids := httpapi.NewRequestIDs()
	withRequest := func(ctx context.Context, requestID string, partitionID int64) context.Context {
		return failpoint.WithPartitionID(failpoint.WithRequestID(ctx, requestID), int(partitionID))
	}
	admin := s.newHTTPServer("admin", httpapi.NewAdmin(httpapi.AdminConfig{
		Status: s.holder, Maintenance: s.holder, Stats: s.counters,
		TestMode: s.cfg.TestMode, Failpoints: s.reg, Logger: s.log,
		WithRequest: withRequest, RequestIDs: ids,
	}))
	public := s.newHTTPServer("public", httpapi.NewPublic(httpapi.PublicConfig{
		Store: s.holder, Logger: s.log, WithRequest: withRequest, RequestIDs: ids,
	}))

	// Admin first: health and the bootstrap failpoints must be reachable
	// before the engine can reach a recovery hook (spec §26.3).
	adminLn, err := s.deps.listen("tcp", ":"+strconv.Itoa(s.cfg.Ports.Admin))
	if err != nil {
		s.log.Error("http.listen.failed", "port", "admin", "address", ":"+strconv.Itoa(s.cfg.Ports.Admin), "error", err.Error())
		return exitFail
	}
	publicLn, err := s.deps.listen("tcp", ":"+strconv.Itoa(s.cfg.Ports.Public))
	if err != nil {
		adminLn.Close()
		s.log.Error("http.listen.failed", "port", "public", "address", ":"+strconv.Itoa(s.cfg.Ports.Public), "error", err.Error())
		return exitFail
	}
	serveErr := make(chan error, 2)
	for _, p := range []struct {
		srv *http.Server
		ln  net.Listener
	}{{admin, adminLn}, {public, publicLn}} {
		go func() {
			if err := p.srv.Serve(p.ln); !errors.Is(err, http.ErrServerClosed) {
				serveErr <- err
			}
		}()
	}
	s.log.Info("serve.started",
		"publicAddress", publicLn.Addr().String(), "adminAddress", adminLn.Addr().String(),
		"testMode", s.cfg.TestMode, "memtableMaxBytes", s.cfg.MemtableMaxBytes,
		"bootstrapRules", len(s.cfg.Bootstrap))
	s.log.Info("lifecycle.changed", "lifecycle", httpapi.LifecycleRecovering)

	engineCtx, cancelEngine := context.WithCancel(ctx)
	defer cancelEngine()
	opened := make(chan openResult, 1)
	go func() {
		e, err := s.deps.openEngine(engineCtx, EngineConfig{
			NodeID: s.cfg.NodeID, DataDir: s.cfg.DataDir, MemtableMaxBytes: s.cfg.MemtableMaxBytes,
			Stats: s.counters, Logger: s.log,
		})
		opened <- openResult{e, err}
	}()

	code := exitOK
	reason := ""
	openPending := true
wait:
	for {
		select {
		case <-ctx.Done():
			reason = context.Cause(ctx).Error()
			break wait
		case err := <-serveErr:
			s.log.Error("http.serve.failed", "error", err.Error())
			code, reason = exitFail, "http server failed"
			break wait
		case r := <-opened:
			openPending = false
			var stop bool
			if stop, code, reason = s.afterOpen(ctx, r); stop {
				break wait
			}
		}
	}

	s.log.Info("serve.stopping", "reason", reason)
	cancelEngine()
	// A paused operation may hold engineLock or maintenanceLock; release
	// it before anything waits for that operation (docs/tim/fica.md, 9).
	s.reg.DeleteAll()
	sctx, cancel := context.WithTimeout(context.Background(), s.deps.shutdownTimeout)
	defer cancel()
	s.shutdownHTTP(sctx, map[string]*http.Server{"admin": admin, "public": public})
	// A failpoint armed by a request that was still in flight when the
	// listeners closed would pause again; release that one too.
	s.reg.DeleteAll()

	if openPending {
		select {
		case r := <-opened:
			if r.err == nil && r.engine != nil {
				s.holder.set(r.engine)
			}
		case <-sctx.Done():
			s.log.Warn("engine.open.abandoned", "reason", "shutdown deadline")
		}
	}
	if e := s.holder.current(); e != nil {
		if !s.closeEngine(sctx, e) && code == exitOK {
			code = exitFail
		}
	}
	s.log.Info("serve.stopped", "exitCode", code)
	return code
}

// afterOpen handles the factory result while serve waits and reports
// whether serve must stop, with the exit code and reason. When the stop was
// already requested, both select cases were ready and either may have been
// chosen: an engine, or an error the cancellation caused, is the orderly
// stop (exit 0, spec §3, no engine.open.failed), and an engine that did
// open is kept, so the shutdown closes it. Any other error, e.g. LOCK held
// (CLAUDE.md §11), still exits 1.
func (s *server) afterOpen(ctx context.Context, r openResult) (stop bool, code int, reason string) {
	canceled := errors.Is(r.err, context.Canceled) || errors.Is(r.err, context.DeadlineExceeded)
	if ctx.Err() != nil && (r.err == nil || canceled) {
		if r.err == nil && r.engine != nil {
			s.holder.set(r.engine)
		}
		return true, exitOK, context.Cause(ctx).Error()
	}
	if !s.engineOpened(r) {
		return true, exitFail, "engine refused to open"
	}
	return false, exitOK, ""
}

// engineOpened publishes the factory result. It returns false when the
// process must stop.
func (s *server) engineOpened(r openResult) bool {
	switch {
	case errors.Is(r.err, errEngineUnavailable):
		// Stay in RECOVERING: health, status and failpoints keep working
		// for the tests of the platform; ready stays 503.
		s.log.Warn("engine.unavailable", "lifecycle", httpapi.LifecycleRecovering, "reason", r.err.Error())
		return true
	case r.err != nil:
		s.log.Error("engine.open.failed", "error", r.err.Error())
		return false
	case r.engine == nil:
		s.log.Error("engine.open.failed", "error", "the factory returned no engine")
		return false
	}
	s.holder.set(r.engine)
	// The engine logs its own lifecycle transitions from here on.
	s.log.Info("engine.opened", "lifecycle", r.engine.Lifecycle())
	return true
}

// shutdownHTTP stops both servers concurrently; a server whose requests
// do not finish before ctx ends is closed forcibly.
func (s *server) shutdownHTTP(ctx context.Context, servers map[string]*http.Server) {
	var wg sync.WaitGroup
	for name, srv := range servers {
		wg.Go(func() {
			if err := srv.Shutdown(ctx); err != nil {
				s.log.Warn("http.shutdown.forced", "port", name, "error", err.Error())
				srv.Close()
			}
		})
	}
	wg.Wait()
}

// closeEngine calls Close within ctx. It reports false when Close failed
// or did not return in time.
func (s *server) closeEngine(ctx context.Context, e Engine) bool {
	done := make(chan error, 1)
	go func() { done <- e.Close() }()
	select {
	case err := <-done:
		if err != nil {
			s.log.Error("engine.close.failed", "error", err.Error())
			return false
		}
		s.log.Info("engine.closed")
		return true
	case <-ctx.Done():
		s.log.Error("engine.close.failed", "error", "shutdown deadline")
		return false
	}
}

// newHTTPServer returns a server for handler whose own errors (accept
// failures, malformed requests) go to the JSON log (CLAUDE.md §10-I2).
func (s *server) newHTTPServer(port string, handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          log.New(serverErrorWriter{log: s.log, port: port}, "", 0),
	}
}

// serverErrorWriter turns each line of http.Server.ErrorLog into one
// "http.server.error" event, so the log stays one JSON object per line
// with a stable event name.
type serverErrorWriter struct {
	log  *slog.Logger
	port string
}

func (w serverErrorWriter) Write(p []byte) (int, error) {
	w.log.Warn("http.server.error", "port", w.port, "error", strings.TrimSpace(string(p)))
	return len(p), nil
}
