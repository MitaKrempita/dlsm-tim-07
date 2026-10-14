// Owner: Fića.
//
// config.go reads the two values dlsm takes from cluster.json:
// standalone.publicPort and standalone.adminPort (PI §17.1; 8080 and 8082
// in the image). Everything else in the file describes the Compose profile
// or the later cluster and is ignored here. nodeId and dataDir never come
// from this file, only from --node-id and --data-dir (docs/tim/fica.md,
// "Šta daješ"), so a test can start a second process with other ports over
// the same directory and see it fail on LOCK.

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// DefaultConfigPath is the cluster.json baked into the images.
const DefaultConfigPath = "/etc/dlsm/cluster.json"

// maxConfigBytes bounds the file read; the real file is under 1 KiB.
const maxConfigBytes = 1 << 20

// ports are the listener ports of the standalone profile.
type ports struct {
	Public int
	Admin  int
}

// loadPorts reads standalone.publicPort and standalone.adminPort from the
// cluster.json at path. Both are required integers in 1..65535 and must
// differ. Keys are matched exactly, case included (encoding/json would
// accept "PublicPort" for a struct field). Errors name the file by its
// base name and the field, never the content of the file.
func loadPorts(path string) (ports, error) {
	p, err := readPorts(path)
	if err != nil {
		// The base name only: log reasons carry no absolute path
		// (DESIGN.md, "Logovi"; CLAUDE.md §10-A15).
		return ports{}, fmt.Errorf("config %s: %w", filepath.Base(path), err)
	}
	return p, nil
}

func readPorts(path string) (ports, error) {
	f, err := os.Open(path)
	if err != nil {
		return ports{}, withoutPath(err)
	}
	defer f.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(io.LimitReader(f, maxConfigBytes+1)); err != nil {
		return ports{}, withoutPath(err)
	}
	if buf.Len() > maxConfigBytes {
		return ports{}, fmt.Errorf("larger than %d bytes", maxConfigBytes)
	}
	// One Unmarshal of the whole file: it rejects data after the object,
	// which Decoder.Decode would not (CLAUDE.md §10-E14).
	var top map[string]json.RawMessage
	if err := json.Unmarshal(buf.Bytes(), &top); err != nil || top == nil {
		return ports{}, errors.New("not a JSON object")
	}
	raw, ok := top["standalone"]
	if !ok {
		return ports{}, errors.New("standalone is missing")
	}
	var standalone map[string]json.RawMessage
	if err := json.Unmarshal(raw, &standalone); err != nil || standalone == nil {
		return ports{}, errors.New("standalone is not an object")
	}
	var p ports
	if p.Public, err = portField(standalone, "publicPort"); err != nil {
		return ports{}, err
	}
	if p.Admin, err = portField(standalone, "adminPort"); err != nil {
		return ports{}, err
	}
	if p.Public == p.Admin {
		return ports{}, fmt.Errorf("standalone.publicPort and standalone.adminPort are both %d", p.Public)
	}
	return p, nil
}

// withoutPath drops the path an *fs.PathError carries, keeping the cause.
func withoutPath(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return fmt.Errorf("%s: %w", pe.Op, pe.Err)
	}
	return err
}

// portField returns the TCP port stored under standalone.<name>.
func portField(obj map[string]json.RawMessage, name string) (int, error) {
	raw, ok := obj[name]
	if !ok {
		return 0, fmt.Errorf("standalone.%s is missing", name)
	}
	var port *int
	// A fraction, a string or a number out of int range fails here; null
	// leaves port nil.
	if err := json.Unmarshal(raw, &port); err != nil || port == nil {
		return 0, fmt.Errorf("standalone.%s is not an integer", name)
	}
	if *port < 1 || *port > 65535 {
		return 0, fmt.Errorf("standalone.%s is %d, outside 1..65535", name, *port)
	}
	return *port, nil
}
