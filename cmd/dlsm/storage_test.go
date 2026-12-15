package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
	"dlsm/internal/httpapi"
	"dlsm/internal/protocol"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

// No cluster service is simulated in production. This fixture holds startup
// at the boundary where the node normally verifies and recovers its replicas.
type testStorage struct {
	started, release chan struct{}
	closed           atomic.Bool
	calls            atomic.Int32
}

func (n *testStorage) Recover(ctx context.Context) error {
	close(n.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-n.release:
		return nil
	}
}
func (n *testStorage) Close(context.Context) error {
	if n.closed.Swap(true) {
		return errors.New("closed twice")
	}
	return nil
}
func (*testStorage) Status() httpapi.ClusterStatus {
	return httpapi.ClusterStatus{NodeID: "storage-4", Lifecycle: "READY", MetadataRevision: 1,
		Partitions: []httpapi.ReplicaStatus{{PartitionID: 13, Role: "PRIMARY", State: "PRIMARY_READY", Epoch: 1}}}
}
func (*testStorage) PartitionOf(string) uint32 { return 13 }
func (*testStorage) Current(context.Context, uint32) (protocol.Authority, string) {
	return protocol.Authority{MetadataRevision: 1, Epoch: 1, PrimaryNodeID: "storage-4", ReplicaIDs: []string{"storage-4", "storage-5", "storage-1"}}, ""
}
func (n *testStorage) Refresh(ctx context.Context, p uint32) (protocol.Authority, string) {
	return n.Current(ctx, p)
}
func (n *testStorage) Handle(_ context.Context, r protocol.Request) protocol.Response {
	n.calls.Add(1)
	return protocol.Response{Code: protocol.CodeOK, PartitionID: 13, Epoch: 1, MetadataRevision: 1, Key: r.Key, Value: protocol.Value("A"), ObservedMutationSequence: 1, CommitIndex: 1, AppliedIndex: 1}
}
func (*testStorage) Scan(context.Context, string, string, int) (httpapi.ScanResult, string) {
	return httpapi.ScanResult{}, protocol.CodePartitionUnavailable
}

func TestStorageListeners(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		name := "recovered"
		if cancelEarly {
			name = "stop-during-recovery"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			node := &testStorage{started: make(chan struct{}), release: make(chan struct{})}
			addrs := map[string]string{}
			deps := defaultServeDeps()
			deps.lookupEnv = func(k string) (string, bool) {
				if k == envTestMode {
					return "true", true
				}
				return "", false
			}
			deps.listen = func(_, addr string) (net.Listener, error) {
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err == nil {
					addrs[addr] = "http://" + l.Addr().String()
				}
				return l, err
			}
			deps.newStorage = func(cfg serveConfig, c *transport.Client, counters *stats.ClusterCounters, log *slog.Logger) (storageNode, error) {
				if c.Counters != counters || len(cfg.Peers) != 8 || cfg.Peers["storage-4"] != "http://storage-4:8081" || cfg.Peers["meta-3"] != "http://meta-3:8081" {
					return nil, errors.New("wrong client configuration")
				}
				return node, nil
			}
			args := []string{"--cluster", "--node-id=storage-4", "--config=../../config/cluster.json", "--data-dir=" + t.TempDir()}
			done := make(chan struct{})
			var code int
			go func() { defer close(done); code = serve(ctx, args, io.Discard, io.Discard, deps) }()
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("storage did not stop")
				}
				fsio.SetHook(nil)
				failpoint.SetDefault(nil)
				if code != exitOK || !node.closed.Load() {
					t.Errorf("exit %d, closed %v", code, node.closed.Load())
				}
			})
			select {
			case <-done:
				t.Fatalf("early exit %d", code)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-node.started:
			}
			admin, public := addrs[":8082"], addrs[":8080"]
			for path, want := range map[string]int{admin + "/health/live": 200, admin + "/health/ready": 503, public + "/v1/kv/alpha": 503} {
				if status, _ := call(t, "GET", path, "before"); status != want {
					t.Fatalf("%s: %d", path, status)
				}
			}
			if status, body := call(t, "GET", admin+"/admin/v1/failpoints/catalog", "hooks"); status != 200 || len(body["failpoints"].([]any)) != 38 {
				t.Fatalf("catalog %d: %v", status, body)
			}
			peer := transport.New(map[string]string{"storage-4": addrs[":8081"]}, nil)
			get := func() protocol.Response {
				res, err := peer.Do(ctx, protocol.Request{ProtocolVersion: 1, MessageType: protocol.RoutedGet, RequestID: "remote", SourceNodeID: "storage-2", TargetNodeID: "storage-4", RouteHop: 1, PartitionID: 13, Epoch: 1, MetadataRevision: 1, Key: "alpha"})
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			if r := get(); r.Code != protocol.CodeNodeNotReady || node.calls.Load() != 0 {
				t.Fatalf("early call: %+v", r)
			}
			if cancelEarly {
				return
			}
			close(node.release)
			for {
				if ctx.Err() != nil {
					t.Fatal(ctx.Err())
				}
				if status, _ := call(t, "GET", admin+"/health/ready", "ready"); status == 200 {
					break
				}
			}
			if status, b := call(t, "GET", public+"/v1/kv/alpha", "local"); status != 200 || b["value"] != "QQ==" {
				t.Fatalf("local %d: %v", status, b)
			}
			if r := get(); r.Code != protocol.CodeOK || string(r.Value) != "A" || node.calls.Load() != 2 {
				t.Fatalf("remote %+v, calls %d", r, node.calls.Load())
			}
			if status, b := call(t, "GET", admin+"/admin/v1/replication/status", "stats"); status != 200 || b["stats"].(map[string]any)["routesLocal"] != float64(1) {
				t.Fatalf("counters %d: %v", status, b)
			}
		})
	}
}

func TestStorageRefusesInvalidTopology(t *testing.T) {
	for _, p := range []string{filepath.Join(t.TempDir(), "missing"), writeConfig(t, `{"cluster":{"storageNodes":["storage-1"]}}`)} {
		if _, err := loadStoragePeers(p); err == nil {
			t.Fatal("accepted invalid topology")
		}
	}
}

func TestStorageBindFailure(t *testing.T) {
	defer fsio.SetHook(nil)
	defer failpoint.SetDefault(nil)
	node := &testStorage{started: make(chan struct{}), release: make(chan struct{})}
	deps := defaultServeDeps()
	deps.lookupEnv = func(string) (string, bool) { return "", false }
	deps.newStorage = func(serveConfig, *transport.Client, *stats.ClusterCounters, *slog.Logger) (storageNode, error) {
		return node, nil
	}
	var bound net.Listener
	deps.listen = func(_, address string) (net.Listener, error) {
		if address == ":8081" {
			return nil, errors.New("busy")
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		bound = l
		return l, err
	}
	code := serve(t.Context(), []string{"--cluster", "--node-id=storage-4", "--data-dir=" + t.TempDir(), "--config=../../config/cluster.json"}, io.Discard, io.Discard, deps)
	if code != exitFail || !node.closed.Load() || bound == nil {
		t.Fatalf("exit %d, closed %v", code, node.closed.Load())
	}
	if !errors.Is(bound.Close(), net.ErrClosed) {
		t.Fatal("admin listener leaked")
	}
	select {
	case <-node.started:
		t.Fatal("recovery started before all ports were bound")
	default:
	}
}
