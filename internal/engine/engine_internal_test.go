// Owner: Boki.
//
// engine_internal_test.go checks the engine skeleton of task 3: New, the
// single state transition under stateMu, the status snapshot that never
// takes engineLock (CLAUDE.md §10-H3) and Close. Every wait is bounded by a
// context deadline in a select, never proven by time.Sleep (CLAUDE.md §0.8).

package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dlsm/internal/manifest"
	"dlsm/internal/stats"
	"dlsm/internal/wal"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		DataDir:          filepath.Join(t.TempDir(), "data"),
		NodeID:           "standalone",
		MemtableMaxBytes: DefaultMemtableMaxBytes,
		Stats:            stats.New(),
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func newTestEngine(t *testing.T) *Engine {
	t.Helper()
	e, err := New(testConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// engineInMode returns a new engine moved to mode along allowed transitions.
func engineInMode(t *testing.T, mode string) *Engine {
	t.Helper()
	e := newTestEngine(t)
	var path []string
	switch mode {
	case EngineModeServing:
		path = []string{EngineModeServing}
	case EngineModeBackpressured:
		path = []string{EngineModeServing, EngineModeBackpressured}
	case EngineModeFailed:
		path = []string{EngineModeFailed}
	}
	for _, to := range path {
		if !e.transition(to, &FatalError{Code: CategoryChecksum, Message: "setup"}) {
			t.Fatalf("setup transition to %s refused", to)
		}
	}
	return e
}

// within runs f in its own goroutine and fails unless f returns before the
// test deadline.
func within(t *testing.T, what string, f func()) {
	t.Helper()
	ctx := testContext(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("%s did not return before the deadline", what)
	}
}

// TestNewRejectsInvalidConfig: every invalid field is a *ConfigError naming
// the field, no engine is returned and nothing is created on disk.
func TestNewRejectsInvalidConfig(t *testing.T) {
	for _, c := range []struct {
		name, field string
		edit        func(*Config)
	}{
		{"empty DataDir", "DataDir", func(c *Config) { c.DataDir = "" }},
		{"relative DataDir", "DataDir", func(c *Config) { c.DataDir = filepath.Join("relative-data-dir", "data") }},
		{"empty NodeID", "NodeID", func(c *Config) { c.NodeID = "" }},
		{"zero MemtableMaxBytes", "MemtableMaxBytes", func(c *Config) { c.MemtableMaxBytes = 0 }},
		{"negative MemtableMaxBytes", "MemtableMaxBytes", func(c *Config) { c.MemtableMaxBytes = -1 }},
		{"nil Stats", "Stats", func(c *Config) { c.Stats = nil }},
		{"nil Logger", "Logger", func(c *Config) { c.Logger = nil }},
	} {
		t.Run(c.name, func(t *testing.T) {
			parent := t.TempDir()
			cfg := testConfig(t)
			cfg.DataDir = filepath.Join(parent, "data")
			c.edit(&cfg)
			e, err := New(cfg)
			var ce *ConfigError
			if !errors.As(err, &ce) || ce.Field != c.field {
				t.Fatalf("New error = %v, want *ConfigError for %s", err, c.field)
			}
			if e != nil {
				t.Fatal("New returned an engine with an error")
			}
			entries, err := os.ReadDir(parent)
			if err != nil || len(entries) != 0 {
				t.Fatalf("New touched the parent of DataDir: %v, %v", entries, err)
			}
			if _, err := os.Stat("relative-data-dir"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("New created a relative DataDir: %v", err)
			}
		})
	}
}

// TestNewStartsRecoveringWithoutFiles: a valid configuration gives an engine
// in RECOVERING that has not touched DataDir (task 3, spec §22).
func TestNewStartsRecoveringWithoutFiles(t *testing.T) {
	cfg := testConfig(t)
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if got := e.Lifecycle(); got != LifecycleRecovering {
		t.Errorf("Lifecycle = %s, want RECOVERING", got)
	}
	if st := e.Status(); st.EngineMode != EngineModeRecovering || st.NodeID != cfg.NodeID {
		t.Errorf("engineMode, nodeId = %s, %s", st.EngineMode, st.NodeID)
	}
	if _, err := os.Stat(cfg.DataDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("DataDir exists after New: %v", err)
	}
}

// TestStatusAnswersWhileEngineLockHeld: a PAUSE inside a critical section
// holds engineLock; the admin API must still answer (CLAUDE.md §10-H3).
func TestStatusAnswersWhileEngineLockHeld(t *testing.T) {
	e := engineInMode(t, EngineModeServing)
	e.engineLock.Lock()
	defer e.engineLock.Unlock()
	var lifecycle, mode string
	within(t, "Status and Lifecycle under a held engineLock", func() {
		lifecycle, mode = e.Lifecycle(), e.Status().EngineMode
	})
	if lifecycle != LifecycleReady || mode != EngineModeServing {
		t.Fatalf("lifecycle, engineMode = %s, %s, want READY, SERVING", lifecycle, mode)
	}
}

// TestTransitions: every pair of modes; only RECOVERING→SERVING,
// SERVING⇄BACKPRESSURED and any non-FAILED mode→FAILED change the mode,
// staying in the same non-FAILED mode is accepted without effect (§22).
func TestTransitions(t *testing.T) {
	modes := []string{EngineModeRecovering, EngineModeServing, EngineModeBackpressured, EngineModeFailed}
	allowed := map[[2]string]bool{
		{EngineModeRecovering, EngineModeRecovering}:       true,
		{EngineModeRecovering, EngineModeServing}:          true,
		{EngineModeRecovering, EngineModeFailed}:           true,
		{EngineModeServing, EngineModeServing}:             true,
		{EngineModeServing, EngineModeBackpressured}:       true,
		{EngineModeServing, EngineModeFailed}:              true,
		{EngineModeBackpressured, EngineModeBackpressured}: true,
		{EngineModeBackpressured, EngineModeServing}:       true,
		{EngineModeBackpressured, EngineModeFailed}:        true,
	}
	lifecycle := map[string]string{
		EngineModeRecovering:    LifecycleRecovering,
		EngineModeServing:       LifecycleReady,
		EngineModeBackpressured: LifecycleReady,
		EngineModeFailed:        LifecycleFailed,
	}
	for _, from := range modes {
		for _, to := range modes {
			t.Run(from+"->"+to, func(t *testing.T) {
				e := engineInMode(t, from)
				want := allowed[[2]string{from, to}]
				if got := e.transition(to, &FatalError{Code: CategoryDataBlock, Message: "test"}); got != want {
					t.Fatalf("transition = %v, want %v", got, want)
				}
				mode := from
				if want {
					mode = to
				}
				st := e.Status()
				if st.EngineMode != mode || st.Lifecycle != lifecycle[mode] || e.Lifecycle() != lifecycle[mode] ||
					st.WriteBackpressure != (mode == EngineModeBackpressured) {
					t.Fatalf("snapshot %s/%s backpressure=%v, want mode %s", st.Lifecycle, st.EngineMode, st.WriteBackpressure, mode)
				}
			})
		}
	}
}

// TestFailedIsTerminal: nothing leaves FAILED, and a second failure keeps
// the first lastFatalError (§22).
func TestFailedIsTerminal(t *testing.T) {
	e := newTestEngine(t)
	e.transition(EngineModeServing, nil)
	first := &FatalError{Code: CategoryWALFrame, Message: "wal-00000000000000000002.log offset 24: bad frame"}
	if !e.transition(EngineModeFailed, first) {
		t.Fatal("SERVING→FAILED refused")
	}
	for _, to := range []string{EngineModeServing, EngineModeBackpressured, EngineModeRecovering} {
		if e.transition(to, nil) {
			t.Errorf("FAILED→%s accepted", to)
		}
	}
	if e.transition(EngineModeFailed, &FatalError{Code: CategoryChecksum, Message: "second"}) {
		t.Error("second FAILED reported as a change")
	}
	st := e.Status()
	want := FatalErrorStatus{Code: first.Code, Message: first.Message}
	if st.Lifecycle != LifecycleFailed || st.EngineMode != EngineModeFailed || st.LastFatalError == nil || *st.LastFatalError != want {
		t.Fatalf("status %s/%s lastFatalError %+v, want FAILED with %+v", st.Lifecycle, st.EngineMode, st.LastFatalError, want)
	}
}

// TestTransitionWakesWaitingWriter: a writer that took the wake channel
// under engineLock and released the lock (CLAUDE.md §10-C5) is woken by
// FAILED and by the end of backpressure.
func TestTransitionWakesWaitingWriter(t *testing.T) {
	for _, c := range []struct{ from, to string }{
		{EngineModeServing, EngineModeFailed},
		{EngineModeBackpressured, EngineModeFailed},
		{EngineModeBackpressured, EngineModeServing},
	} {
		t.Run(c.from+"->"+c.to, func(t *testing.T) {
			e := engineInMode(t, c.from)
			ctx := testContext(t)
			ready, woke := make(chan struct{}), make(chan struct{})
			go func() {
				e.LockEngine()
				wake, _ := e.writerWakeLocked()
				e.UnlockEngine()
				close(ready)
				select {
				case <-wake:
					close(woke)
				case <-ctx.Done():
				}
			}()
			select {
			case <-ready:
			case <-ctx.Done():
				t.Fatal("writer did not take the wake channel")
			}
			select {
			case <-woke:
				t.Fatal("writer woke before the transition")
			default:
			}
			if !e.transition(c.to, errors.New("wal sync failed")) {
				t.Fatalf("transition %s→%s refused", c.from, c.to)
			}
			select {
			case <-woke:
			case <-ctx.Done():
				t.Fatal("writer not woken by the transition")
			}
		})
	}
}

// TestFailedWakeChannelStaysClosed: a writer that asks for the channel after
// FAILED never blocks on it.
func TestFailedWakeChannelStaysClosed(t *testing.T) {
	e := engineInMode(t, EngineModeFailed)
	e.LockEngine()
	wake, mode := e.writerWakeLocked()
	e.UnlockEngine()
	if mode != EngineModeFailed {
		t.Fatalf("mode = %s", mode)
	}
	select {
	case <-wake:
	default:
		t.Fatal("wake channel open after FAILED")
	}
}

// TestFailWithoutEngineLockDoesNotBlock: the maintenance worker may go to
// FAILED without engineLock (CLAUDE.md §10-E6); it must not wait for a
// holder of engineLock (DESIGN.md, lock rule 6).
func TestFailWithoutEngineLockDoesNotBlock(t *testing.T) {
	e := engineInMode(t, EngineModeServing)
	e.engineLock.Lock()
	defer e.engineLock.Unlock()
	within(t, "transition to FAILED while engineLock is held", func() {
		e.transition(EngineModeFailed, &FatalError{Code: CategoryManifestInvalid, Message: "lsm: sync failed"})
	})
	if st := e.Status(); st.Lifecycle != LifecycleFailed || st.LastFatalError == nil {
		t.Fatalf("status %s, lastFatalError %v", st.Lifecycle, st.LastFatalError)
	}
}

// TestFatalStatusFromError: the code is *FatalError → Category() →
// StorageIO() or a raw *fs.PathError, *os.LinkError, *os.SyscallError, also
// wrapped (as classify in internal/httpapi) → INTERNAL_ERROR, and the
// message never holds an absolute path (CLAUDE.md §10-A15, G13).
func TestFatalStatusFromError(t *testing.T) {
	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "lsm", "MANIFEST.json")
	corrupt := wal.NewCorruption(5, 24, wal.CategoryWALSequenceOrder, "sequence not increasing")
	for _, c := range []struct {
		name string
		err  error
		want FatalErrorStatus
	}{
		{"fatal error", fmt.Errorf("recover: %w", &FatalError{Code: CategoryFooter, Message: "sst-00000000000000000003.sst: bad footer"}),
			FatalErrorStatus{CategoryFooter, "sst-00000000000000000003.sst: bad footer"}},
		{"categorized", corrupt, FatalErrorStatus{CategoryWALSequenceOrder, corrupt.Error()}},
		{"categorized manifest", &manifest.ValidationError{Code: manifest.ManifestInvalid, Field: "generation", Reason: "negative"},
			FatalErrorStatus{CategoryManifestInvalid, (&manifest.ValidationError{Code: manifest.ManifestInvalid, Field: "generation", Reason: "negative"}).Error()}},
		{"storage path error", storageError{&fs.PathError{Op: "sync", Path: manifestPath, Err: errors.New("input/output error")}},
			FatalErrorStatus{codeStorageIO, "lsm/MANIFEST.json: sync failed"}},
		{"storage link error", storageError{&os.LinkError{Op: "rename", Old: filepath.Join(dir, "lsm", "tmp", "x.tmp"), New: manifestPath, Err: fs.ErrExist}},
			FatalErrorStatus{codeStorageIO, "lsm/tmp/x.tmp -> lsm/MANIFEST.json: rename failed"}},
		{"path outside DataDir", storageError{&fs.PathError{Op: "open", Path: filepath.Join(filepath.Dir(dir), "elsewhere", "f"), Err: fs.ErrNotExist}},
			FatalErrorStatus{codeStorageIO, "f: open failed"}},
		{"raw path error", &fs.PathError{Op: "remove", Path: filepath.Join(dir, "lsm", "wal", "w"), Err: fs.ErrPermission},
			FatalErrorStatus{codeStorageIO, "lsm/wal/w: remove failed"}},
		{"raw link error", &os.LinkError{Op: "rename", Old: filepath.Join(dir, "lsm", "tmp", "s.tmp"), New: filepath.Join(dir, "lsm", "sst", "s"), Err: fs.ErrExist},
			FatalErrorStatus{codeStorageIO, "lsm/tmp/s.tmp -> lsm/sst/s: rename failed"}},
		{"raw syscall error", os.NewSyscallError("flock", errors.New("resource temporarily unavailable")),
			FatalErrorStatus{codeStorageIO, "flock failed"}},
		{"wrapped path error", fmt.Errorf("remove covered WAL: %w", &fs.PathError{Op: "remove", Path: filepath.Join(dir, "lsm", "wal", "w"), Err: fs.ErrPermission}),
			FatalErrorStatus{codeStorageIO, "lsm/wal/w: remove failed"}},
		{"wrapped link error", fmt.Errorf("publish segment: %w", &os.LinkError{Op: "rename", Old: filepath.Join(dir, "lsm", "tmp", "s.tmp"), New: filepath.Join(dir, "lsm", "sst", "s"), Err: fs.ErrExist}),
			FatalErrorStatus{codeStorageIO, "lsm/tmp/s.tmp -> lsm/sst/s: rename failed"}},
		{"wrapped syscall error", fmt.Errorf("lock: %w", os.NewSyscallError("flock", errors.New("resource temporarily unavailable"))),
			FatalErrorStatus{codeStorageIO, "flock failed"}},
		{"generation exhausted", ErrManifestGenerationExhausted, FatalErrorStatus{codeInternalError, ErrManifestGenerationExhausted.Error()}},
		{"table ID exhausted", manifest.ErrTableIDExhausted, FatalErrorStatus{codeInternalError, manifest.ErrTableIDExhausted.Error()}},
		{"path in plain text", fmt.Errorf("broken %s", manifestPath), FatalErrorStatus{codeInternalError, "broken ." + strings.TrimPrefix(manifestPath, dir)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := fatalStatus(dir, c.err)
			if got != c.want {
				t.Errorf("fatalStatus = %+v, want %+v", got, c.want)
			}
			if strings.Contains(got.Message, dir) {
				t.Errorf("message holds DataDir: %q", got.Message)
			}
		})
	}
}

// TestFailedSnapshotShape: a FAILED snapshot before recovery keeps every
// array [] and carries lastFatalError with code and message (§24).
func TestFailedSnapshotShape(t *testing.T) {
	e := newTestEngine(t)
	e.transition(EngineModeFailed, &FatalError{Code: CategoryManifestInvalid, Message: "lsm/MANIFEST.json: missing field generation"})
	data, err := json.Marshal(e.Status())
	if err != nil {
		t.Fatal(err)
	}
	s := string(data)
	for _, want := range []string{
		`"lifecycle":"FAILED"`,
		`"engineMode":"FAILED"`,
		`"writeBackpressure":false`,
		`"lastFatalError":{"code":"MANIFEST_INVALID","message":"lsm/MANIFEST.json: missing field generation"}`,
		`"nextSequence":0`,
		`"immutableMemtable":null`,
		`"walSegments":[]`,
		`"sstables":[]`,
		`"inputTableIds":[]`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in\n%s", want, s)
		}
	}
}

// TestCloseTwice: Close releases LOCK and may be called again.
func TestCloseTwice(t *testing.T) {
	e := newTestEngine(t)
	lock, err := os.Create(filepath.Join(t.TempDir(), "LOCK"))
	if err != nil {
		t.Fatal(err)
	}
	e.lockFile = lock
	if err := e.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := lock.Write([]byte{0}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("LOCK still open after Close: %v", err)
	}
}
