//go:build !linux

package main

import (
	"errors"
	"log/slog"

	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

// The storage runtime (volume recovery with flock, replica layout) is built
// for Linux only, where the Docker services run (CLAUDE.md §10-A19). This
// stub keeps `go build ./...` and `go vet ./...` working on developer hosts;
// a cluster start there fails before touching the data directory.
func newStorageRuntime(serveConfig, *transport.Client, *stats.ClusterCounters, *slog.Logger) (storageNode, error) {
	return nil, errors.New("the cluster storage runtime is available on linux only")
}
