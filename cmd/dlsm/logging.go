// Owner: Fića.
//
// logging.go builds the process logger: JSON Lines on stdout, one object
// per line (spec File 01 §20.3, §27). Every line carries "timestamp",
// "level", "event" and "nodeId". slog.NewJSONHandler writes "time" and
// "msg" by default, so ReplaceAttr renames them (CLAUDE.md §10-I15).
//
// Convention for every caller: the slog message IS the stable event name,
// e.g. log.Warn("wal.sync.failed", "code", "STORAGE_IO", ...). There is no
// free-text message field; a short cause goes in an attribute ("error",
// "reason"). Values and Base64 payloads are never logged.

package main

import (
	"io"
	"log/slog"
	"time"
)

// newLogger returns a JSON logger that writes to w, drops records below
// level and adds nodeId to every line. The engine and the HTTP layer get
// this *slog.Logger (or a With child) from serve; nothing sets it as a
// package global.
func newLogger(w io.Writer, nodeID string, level slog.Leveler) *slog.Logger {
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: renameBuiltinKeys,
	})
	return slog.New(h).With("nodeId", nodeID)
}

// renameBuiltinKeys maps slog's top-level "time" to "timestamp" (UTC,
// RFC 3339 with nanoseconds) and "msg" to "event". Keys inside groups are
// left alone. The timestamp is diagnostic only; it never decides which
// version is newer (CLAUDE.md §10-A16).
func renameBuiltinKeys(groups []string, a slog.Attr) slog.Attr {
	if len(groups) != 0 {
		return a
	}
	switch a.Key {
	case slog.TimeKey:
		if t, ok := a.Value.Any().(time.Time); ok {
			return slog.String("timestamp", t.UTC().Format(time.RFC3339Nano))
		}
		a.Key = "timestamp"
	case slog.MessageKey:
		a.Key = "event"
	}
	return a
}
