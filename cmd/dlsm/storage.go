// Owner: Fića. Storage process wiring, CP2 §3, §13 and §26.
// The node runtime owns the root lock, recovery and committed metadata.
// This layer never derives authority from the static list of addresses.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"sync/atomic"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/httpapi"
	"dlsm/internal/protocol"
	"dlsm/internal/router"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

// The constructor only connects components. Recover starts after all ports
// are bound. Close must also release resources of a partial recovery.
type storageFactory func(serveConfig, *transport.Client, *stats.ClusterCounters, *slog.Logger) (storageNode, error)

type storageNode interface {
	Recover(context.Context) error
	Close(context.Context) error
	Status() httpapi.ClusterStatus // immutable snapshot, also during recovery
	PartitionOf(string) uint32
	Current(context.Context, uint32) (protocol.Authority, string)
	Refresh(context.Context, uint32) (protocol.Authority, string)
	Handle(context.Context, protocol.Request) protocol.Response
	Scan(context.Context, string, string, int) (httpapi.ScanResult, string)
}

// Check the fixed Compose topology. The bootstrap command and configuration
// digest belong to the metadata service, never to this address book.
func loadStoragePeers(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, withoutPath(err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
	if err != nil {
		return nil, withoutPath(err)
	}
	var file struct {
		Cluster struct {
			StorageNodes, MetaNodes []string
			Ports                   struct{ Public, Peer, Admin, Raft int }
		}
	}
	if len(data) > maxConfigBytes || json.Unmarshal(data, &file) != nil {
		return nil, errors.New("invalid cluster configuration")
	}
	cfg := file.Cluster
	if !slices.Equal(cfg.StorageNodes, []string{"storage-1", "storage-2", "storage-3", "storage-4", "storage-5"}) ||
		!slices.Equal(cfg.MetaNodes, []string{"meta-1", "meta-2", "meta-3"}) ||
		cfg.Ports.Public != 8080 || cfg.Ports.Peer != 8081 || cfg.Ports.Admin != 8082 || cfg.Ports.Raft != 8083 {
		return nil, errors.New("expected the fixed cluster membership and ports")
	}
	peers := make(map[string]string, 8)
	for _, id := range slices.Concat(cfg.StorageNodes, cfg.MetaNodes) {
		peers[id] = "http://" + id + ":8081"
	}
	return peers, nil
}

func serveStorage(ctx context.Context, cfg serveConfig, logger *slog.Logger, stderr io.Writer, deps serveDeps) int {
	reg := failpoint.New(failpoint.Options{NodeID: cfg.NodeID, TestMode: cfg.TestMode, Logger: logger})
	if err := reg.Install(cfg.Bootstrap); err != nil {
		configError(logger, stderr, err)
		return exitUsage
	}
	failpoint.SetDefault(reg)
	fsio.SetHook(failpoint.Hit)
	defer reg.DeleteAll()
	var rules *transport.Rules
	if cfg.TestMode {
		rules = &transport.Rules{}
	}
	client := transport.New(cfg.Peers, rules)
	counts := new(stats.ClusterCounters)
	client.Counters, client.Logger = counts, logger
	node, err := deps.newStorage(cfg, client, counts, logger)
	if err != nil || node == nil {
		logger.Error("storage.init.failed", "code", protocol.CodeInternalError)
		return exitFail
	}

	// One gate for health, local calls and all inbound RPCs. Even a late
	// successful recovery cannot publish READY after shutdown begins.
	var active atomic.Bool
	status := func() httpapi.ClusterStatus {
		s := node.Status()
		if !active.Load() {
			s.Lifecycle = httpapi.LifecycleRecovering
		}
		return s
	}
	current := func(ctx context.Context, p uint32) (protocol.Authority, string) {
		if !active.Load() {
			return protocol.Authority{}, protocol.CodeNodeNotReady
		}
		return node.Current(ctx, p)
	}
	ids := httpapi.NewRequestIDs()
	clusterAdmin := &httpapi.ClusterAdmin{Status: status, Stats: counts}
	if local, ok := node.(interface {
		PartitionMaintenance(uint32) (httpapi.Maintenance, uint64, string)
	}); ok {
		clusterAdmin.Maintenance = local.PartitionMaintenance
	}
	admin := httpapi.NewAdmin(httpapi.AdminConfig{Cluster: clusterAdmin,
		TestMode: cfg.TestMode, Failpoints: reg, NetworkRules: rules, Logger: logger, RequestIDs: ids})
	rt := &router.Router{NodeID: cfg.NodeID, PartitionOf: node.PartitionOf, Current: current, Refresh: node.Refresh,
		Primary: node.Handle, Forward: client.Do, Counters: counts, Failpoints: reg, Logger: logger}
	public := httpapi.NewPublic(httpapi.PublicConfig{Cluster: &httpapi.ClusterPublic{
		Lifecycle: func() string { return status().Lifecycle }, Router: rt, Scan: node.Scan}, Logger: logger, RequestIDs: ids})
	peer := &httpapi.Peer{NodeID: cfg.NodeID, PartitionOf: node.PartitionOf, Authority: current, Handle: node.Handle, Counters: counts, Logger: logger}
	s := &server{log: logger}
	servers := make(map[string]*http.Server, 3)
	listeners := make(map[string]net.Listener, 3)
	for _, port := range []struct {
		name    string
		number  int
		handler http.Handler
	}{
		{"admin", cfg.Ports.Admin, admin}, {"peer", 8081, peer}, {"public", cfg.Ports.Public, public},
	} {
		ln, err := deps.listen("tcp", fmt.Sprintf(":%d", port.number))
		if err != nil {
			for _, l := range listeners {
				l.Close()
			}
			stop, cancel := context.WithTimeout(context.Background(), deps.shutdownTimeout)
			defer cancel()
			if err := node.Close(stop); err != nil {
				logger.Error("storage.close.failed", "code", protocol.CodeInternalError)
			}
			logger.Error("http.listen.failed", "port", port.name, "error", err.Error())
			return exitFail
		}
		listeners[port.name] = ln
		servers[port.name] = s.newHTTPServer(port.name, port.handler)
	}
	failed := make(chan string, len(servers))
	for name, srv := range servers {
		go func() {
			if err := srv.Serve(listeners[name]); !errors.Is(err, http.ErrServerClosed) {
				failed <- name
			}
		}()
	}
	startup, cancel := context.WithCancel(ctx)
	opened := make(chan error, 1)
	go func(done chan<- error) { done <- node.Recover(startup) }(opened)
	code := exitOK
wait:
	for {
		select {
		case <-ctx.Done():
			break wait
		case name := <-failed:
			logger.Error("http.serve.failed", "port", name)
			code = exitFail
			break wait
		case err := <-opened:
			opened = nil
			if ctx.Err() != nil {
				break wait
			}
			if err != nil {
				logger.Error("storage.recovery.failed", "code", protocol.CodeNodeNotReady)
				code = exitFail
				break wait
			}
			active.Store(true)
			logger.Info("storage.recovered")
		}
	}
	active.Store(false)
	cancel()
	stop, cancelStop := context.WithTimeout(context.Background(), deps.shutdownTimeout)
	defer cancelStop()
	reg.DeleteAll()
	if rules != nil {
		rules.DeleteAll()
	}
	s.shutdownHTTP(stop, servers)
	// In-flight admin requests could have installed new rules while draining.
	reg.DeleteAll()
	if rules != nil {
		rules.DeleteAll()
	}
	if opened != nil {
		select {
		case <-opened:
		case <-stop.Done():
			logger.Error("storage.recovery.timeout")
			return exitFail
		}
	}
	if err := node.Close(stop); err != nil {
		logger.Error("storage.close.failed", "code", protocol.CodeInternalError)
		return exitFail
	}
	return code
}
