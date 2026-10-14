// Owner: Fića.

package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"
)

func TestLoggerWritesOneJSONObjectPerLine(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger(&buf, "standalone", slog.LevelDebug)

	log.Info("lifecycle.changed", "lifecycle", "READY")
	log.Warn("wal.sync.failed", "code", "STORAGE_IO", "walSegmentId", int64(6),
		"error", errors.New("injected"))
	log.With("requestId", "CP1-WAL-005.12345.0").Debug("kv.put.accepted",
		"partitionId", 0, "epoch", 0, "mutationSequence", int64(48))
	// A group attribute may itself use the names "time" and "msg"; only
	// the top-level keys are renamed.
	log.Error("recovery.failed", slog.Group("detail", "time", "x", "msg", "y"))

	wantEvents := []string{"lifecycle.changed", "wal.sync.failed", "kv.put.accepted", "recovery.failed"}
	wantLevels := []string{"INFO", "WARN", "DEBUG", "ERROR"}

	sc := bufio.NewScanner(&buf)
	n := 0
	for sc.Scan() {
		var obj map[string]any
		dec := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		if err := dec.Decode(&obj); err != nil {
			t.Fatalf("line %d is not a JSON object: %v: %s", n, err, sc.Bytes())
		}
		if dec.More() {
			t.Fatalf("line %d has data after the object: %s", n, sc.Bytes())
		}
		if n >= len(wantEvents) {
			t.Fatalf("unexpected extra line %d: %s", n, sc.Bytes())
		}
		ts, ok := obj["timestamp"].(string)
		if !ok {
			t.Fatalf("line %d: timestamp missing or not a string: %s", n, sc.Bytes())
		}
		if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
			t.Errorf("line %d: timestamp %q is not RFC 3339: %v", n, ts, err)
		}
		if obj["level"] != wantLevels[n] {
			t.Errorf("line %d: level = %v, want %s", n, obj["level"], wantLevels[n])
		}
		if obj["event"] != wantEvents[n] {
			t.Errorf("line %d: event = %v, want %s", n, obj["event"], wantEvents[n])
		}
		if obj["nodeId"] != "standalone" {
			t.Errorf("line %d: nodeId = %v, want standalone", n, obj["nodeId"])
		}
		for _, k := range []string{"time", "msg"} {
			if _, ok := obj[k]; ok {
				t.Errorf("line %d: unexpected top-level key %q: %s", n, k, sc.Bytes())
			}
		}
		n++
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if n != len(wantEvents) {
		t.Fatalf("got %d lines, want %d", n, len(wantEvents))
	}
}

func TestLoggerKeepsGroupKeysAndAttrs(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger(&buf, "n1", slog.LevelInfo)
	log.Info("recovery.failed", slog.Group("detail", "time", "x", "msg", "y"), "partitionId", 0)

	var obj struct {
		Detail      map[string]string `json:"detail"`
		PartitionID *int              `json:"partitionId"`
	}
	if err := json.Unmarshal(buf.Bytes(), &obj); err != nil {
		t.Fatal(err)
	}
	if obj.Detail["time"] != "x" || obj.Detail["msg"] != "y" {
		t.Errorf("group keys were renamed: %s", buf.Bytes())
	}
	if obj.PartitionID == nil || *obj.PartitionID != 0 {
		t.Errorf("partitionId 0 missing: %s", buf.Bytes())
	}
}

func TestLoggerHonoursLevel(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger(&buf, "n1", slog.LevelInfo)
	log.Debug("hidden.event")
	if buf.Len() != 0 {
		t.Fatalf("debug line written at info level: %s", buf.Bytes())
	}
}
