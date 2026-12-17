package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/metaserver"
)

func run(ctx context.Context, nodeID, dir, configPath string) error {
	raw, err := os.ReadFile(configPath)
	if err != nil {
		return err
	}
	var config struct {
		Cluster struct {
			MetaNodes []string
			Ports     struct{ Raft, Peer, Admin int }
		}
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		return err
	}
	p := config.Cluster.Ports
	if p.Raft != 8083 || p.Peer != 8081 || p.Admin != 8082 ||
		!slices.Equal(config.Cluster.MetaNodes, []string{"meta-1", "meta-2", "meta-3"}) {
		return errors.New("invalid metadata topology")
	}
	peers := make(map[string]string, 3)
	for _, id := range config.Cluster.MetaNodes {
		peers[id] = fmt.Sprintf("%s:%d", id, p.Raft)
	}
	s, err := metaserver.Open(nodeID, filepath.Join(dir, "raft"), ":8083", peers)
	if err != nil {
		return err
	}
	reg := failpoint.New(failpoint.Options{NodeID: nodeID, TestMode: os.Getenv("TEST_MODE") == "true"})
	failpoint.SetDefault(reg)
	peer := &http.Server{Addr: ":8081", Handler: s, ReadHeaderTimeout: 2 * time.Second}
	admin := &http.Server{Addr: ":8082", Handler: s.Admin(reg), ReadHeaderTimeout: 2 * time.Second}
	failed := make(chan error, 2)
	go func() { failed <- peer.ListenAndServe() }()
	go func() { failed <- admin.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	reg.DeleteAll()
	stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, peer.Shutdown(stop), admin.Shutdown(stop), s.Close())
}

func main() {
	id := flag.String("node-id", "", "")
	dir := flag.String("data-dir", "/var/lib/dlsm", "")
	config := flag.String("config", "/etc/dlsm/cluster.json", "")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx, *id, *dir, *config); err != nil {
		log.Fatal(err)
	}
}
