// Owner: Fića.
//
// process.go runs the production binary as a child process of the
// scenario runner (spec File 01 §25.2, organization 2):
//
//	dlsm serve --node-id=<id> --data-dir=<dir> --config=<instance config>
//
// Each ChildProcess has its own free ports, written into its own copy of
// cluster.json (standalone.publicPort, standalone.adminPort), so a second
// process over the same data directory (MDL-002 startup guard) fails on
// LOCK and not on a port already in use. Stdout and stderr of every start
// go straight to files in the artifact directory; the child writes them
// itself, so they survive a crash of the child and of the runner.
//
// While a process runs, its data directory is marked busy, and clone or
// byte edits of it are refused (spec File 01 §25.2).

package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// Environment variables the harness always sets or removes explicitly.
const (
	EnvTestMode          = "TEST_MODE"
	EnvMemtableMaxBytes  = "MEMTABLE_MAX_BYTES"
	EnvBootstrapFailures = "DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64"
)

// DefaultNodeID is the standalone node identity (spec §3).
const DefaultNodeID = "standalone"

// ChildConfig describes one instance.
type ChildConfig struct {
	// Name labels the instance in file names and the trace ("node",
	// "second").
	Name    string
	Subcase string
	// Binary is the dlsm executable.
	Binary string
	// DataDir is passed as --data-dir.
	DataDir string
	// ConfigTemplate is the cluster.json the instance config is made from.
	ConfigTemplate string
	// ConfigPath is where the instance config is written.
	ConfigPath string
	// LogDir receives <name>-<start>.stdout.log and .stderr.log.
	LogDir string
	Trace  *Trace
	// OnArtifact, if set, is told about every file written to LogDir.
	OnArtifact func(path string)
	// Gate, if set, is asked under the process lock right before every
	// start; an error refuses the start (a cleaned-up case).
	Gate func() error
}

// ChildProcess is the Runtime for a dlsm child process.
type ChildProcess struct {
	cfg        ChildConfig
	dataDir    string // absolute
	configPath string // absolute
	publicPort int
	adminPort  int
	// releasePorts ends the ports' reservation; Case.Cleanup calls it once
	// the instance has exited for good.
	releasePorts func()

	mu     sync.Mutex
	cmd    *exec.Cmd
	done   chan struct{}
	exit   Exit
	starts int
	killed bool

	// beforeWait, if set, runs in reap before the process is waited for.
	// Tests use it to hold an exited child unreaped while Kill runs.
	beforeWait func()
}

var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// NewChildProcess allocates two free ports and writes the instance config.
func NewChildProcess(cfg ChildConfig) (*ChildProcess, error) {
	if cfg.Name == "" || cfg.Binary == "" || cfg.DataDir == "" || cfg.ConfigPath == "" || cfg.LogDir == "" || cfg.Trace == nil {
		return nil, errors.New("harness: incomplete child process config")
	}
	dataDir, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	configPath, err := filepath.Abs(cfg.ConfigPath)
	if err != nil {
		return nil, err
	}
	public, admin, releasePorts, err := freePorts()
	if err != nil {
		return nil, err
	}
	if err := writeInstanceConfig(cfg.ConfigTemplate, configPath, public, admin); err != nil {
		releasePorts()
		return nil, err
	}
	if cfg.OnArtifact != nil {
		cfg.OnArtifact(cfg.ConfigPath)
	}
	return &ChildProcess{cfg: cfg, dataDir: dataDir, configPath: configPath,
		publicPort: public, adminPort: admin, releasePorts: releasePorts}, nil
}

// PublicBaseURL implements Endpoints.
func (p *ChildProcess) PublicBaseURL() string {
	return "http://127.0.0.1:" + strconv.Itoa(p.publicPort)
}

// AdminBaseURL implements Endpoints.
func (p *ChildProcess) AdminBaseURL() string {
	return "http://127.0.0.1:" + strconv.Itoa(p.adminPort)
}

// DataDir implements Runtime.
func (p *ChildProcess) DataDir() string { return p.dataDir }

// Ports returns the public and admin ports of this instance.
func (p *ChildProcess) Ports() (public, admin int) { return p.publicPort, p.adminPort }

// Starts returns how many times the instance was started.
func (p *ChildProcess) Starts() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.starts
}

// childEnv returns the runner's environment without the controlled
// variables, plus the ones opts asks for, and their trace summary.
func childEnv(base []string, opts StartOptions) ([]string, *ProcessEvent, error) {
	env := make([]string, 0, len(base)+3)
	for _, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		switch name {
		case EnvTestMode, EnvMemtableMaxBytes, EnvBootstrapFailures:
			continue
		}
		env = append(env, kv)
	}
	ev := &ProcessEvent{TestMode: opts.TestMode}
	if opts.TestMode {
		env = append(env, EnvTestMode+"=true")
	}
	if opts.MemtableMaxBytes > 0 {
		env = append(env, EnvMemtableMaxBytes+"="+strconv.FormatInt(opts.MemtableMaxBytes, 10))
		v := opts.MemtableMaxBytes
		ev.MemtableMaxBytes = &v
	}
	switch {
	case opts.BootstrapRaw != nil:
		env = append(env, EnvBootstrapFailures+"="+*opts.BootstrapRaw)
		raw := *opts.BootstrapRaw
		ev.Bootstrap = &raw
	case len(opts.BootstrapRules) > 0:
		value, err := BootstrapValue(opts.BootstrapRules)
		if err != nil {
			return nil, nil, err
		}
		env = append(env, EnvBootstrapFailures+"="+value)
		ev.Bootstrap = &value
	}
	return env, ev, nil
}

// ProcessEvent records a start, kill or exit.
type ProcessEvent struct {
	Name             string  `json:"name"`
	Start            int     `json:"start"`
	PID              int     `json:"pid,omitempty"`
	NodeID           string  `json:"nodeId,omitempty"`
	DataDir          string  `json:"dataDir,omitempty"`
	PublicPort       int     `json:"publicPort,omitempty"`
	AdminPort        int     `json:"adminPort,omitempty"`
	TestMode         bool    `json:"testMode"`
	MemtableMaxBytes *int64  `json:"memtableMaxBytes,omitempty"`
	Bootstrap        *string `json:"bootstrapB64,omitempty"`
	Stdout           string  `json:"stdout,omitempty"`
	Stderr           string  `json:"stderr,omitempty"`
	Exit             *Exit   `json:"exit,omitempty"`
}

// Start implements Runtime. The gate is checked and the process started
// under p.mu, which Kill also takes: a start either completes before a
// cleanup's Kill (and is killed by it) or sees the closed gate.
func (p *ChildProcess) Start(ctx context.Context, opts StartOptions) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil && !isClosed(p.done) {
		return fmt.Errorf("harness: %s is already running", p.cfg.Name)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("harness: start %s: %w", p.cfg.Name, err)
	}
	if p.cfg.Gate != nil {
		if err := p.cfg.Gate(); err != nil {
			return err
		}
	}
	nodeID := opts.NodeID
	if nodeID == "" {
		nodeID = DefaultNodeID
	}
	env, ev, err := childEnv(os.Environ(), opts)
	if err != nil {
		return err
	}
	start := p.starts + 1
	if err := os.MkdirAll(p.cfg.LogDir, 0o755); err != nil {
		return err
	}
	stdoutPath := filepath.Join(p.cfg.LogDir, fmt.Sprintf("%s-%d.stdout.log", p.cfg.Name, start))
	stderrPath := filepath.Join(p.cfg.LogDir, fmt.Sprintf("%s-%d.stderr.log", p.cfg.Name, start))
	stdout, err := os.OpenFile(stdoutPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer stdout.Close()
	stderr, err := os.OpenFile(stderrPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer stderr.Close()

	cmd := exec.Command(p.cfg.Binary, "serve",
		"--node-id="+nodeID, "--data-dir="+p.dataDir, "--config="+p.configPath)
	cmd.Env = env
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	release := markBusy(p.dataDir)
	if err := cmd.Start(); err != nil {
		release()
		return fmt.Errorf("harness: start %s: %w", p.cfg.Name, err)
	}
	p.starts = start
	p.cmd = cmd
	p.killed = false
	done := make(chan struct{})
	p.done = done
	if p.cfg.OnArtifact != nil {
		p.cfg.OnArtifact(stdoutPath)
		p.cfg.OnArtifact(stderrPath)
	}

	ev.Name, ev.Start, ev.PID, ev.NodeID = p.cfg.Name, start, cmd.Process.Pid, nodeID
	ev.DataDir, ev.PublicPort, ev.AdminPort = p.dataDir, p.publicPort, p.adminPort
	ev.Stdout, ev.Stderr = stdoutPath, stderrPath
	p.cfg.Trace.add(Event{Kind: EventProcessStart, Subcase: p.cfg.Subcase, Process: ev})

	go p.reap(cmd, start, done, release)
	return nil
}

// reap waits for the process, records its exit and frees the directory.
func (p *ChildProcess) reap(cmd *exec.Cmd, start int, done chan struct{}, release func()) {
	if p.beforeWait != nil {
		p.beforeWait()
	}
	_ = cmd.Wait() // the exit status is read from ProcessState
	exit := Exit{Start: start, PID: cmd.Process.Pid, Code: -1}
	bySIGKILL := false
	if ps := cmd.ProcessState; ps != nil {
		exit.Code = ps.ExitCode()
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			exit.Signal = ws.Signal().String()
			bySIGKILL = ws.Signal() == syscall.SIGKILL
		}
	}
	p.mu.Lock()
	// Kill of a child that already exited but was not yet reaped returns
	// nil (the signal goes to the zombie), so p.killed alone does not prove
	// the harness ended the process: only an exit by SIGKILL does.
	exit.Killed = p.killed && bySIGKILL
	exit.KillAfterExit = p.killed && !bySIGKILL
	exit.Kind = ExitKindOf(exit)
	p.exit = exit
	p.mu.Unlock()
	release()
	e := exit
	p.cfg.Trace.add(Event{Kind: EventProcessExit, Subcase: p.cfg.Subcase,
		Process: &ProcessEvent{Name: p.cfg.Name, Start: start, PID: exit.PID, Exit: &e}})
	close(done)
}

// Kill implements Runtime: SIGKILL, never an orderly stop.
func (p *ChildProcess) Kill() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil || isClosed(p.done) {
		return nil
	}
	err := p.cmd.Process.Kill()
	if errors.Is(err, os.ErrProcessDone) {
		// The process ended on its own (e.g. a CRASH failpoint) and was
		// already waited for: no signal was sent, so the exit must not
		// claim the harness killed it. If it ended but was not yet reaped,
		// Kill returns nil; reap then sees no SIGKILL exit and records
		// killSentAfterExit instead of killedByHarness.
		return nil
	}
	if err != nil {
		return fmt.Errorf("harness: kill %s: %w", p.cfg.Name, err)
	}
	p.killed = true
	p.cfg.Trace.add(Event{Kind: EventProcessKill, Subcase: p.cfg.Subcase,
		Process: &ProcessEvent{Name: p.cfg.Name, Start: p.starts, PID: p.cmd.Process.Pid}})
	return nil
}

// WaitExit implements Runtime.
func (p *ChildProcess) WaitExit(ctx context.Context) (Exit, error) {
	p.mu.Lock()
	done := p.done
	p.mu.Unlock()
	if done == nil {
		return Exit{}, ErrNotStarted
	}
	select {
	case <-done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.exit, nil
	case <-ctx.Done():
		return Exit{}, fmt.Errorf("harness: waiting for %s to exit: %w", p.cfg.Name, ctx.Err())
	}
}

// LastExit returns the exit of the most recent process that ended.
func (p *ChildProcess) LastExit() Exit {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exit
}

// Done implements Runtime.
func (p *ChildProcess) Done() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done == nil {
		return closedChan
	}
	return p.done
}

// Running implements Runtime.
func (p *ChildProcess) Running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done != nil && !isClosed(p.done)
}

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// writeInstanceConfig copies template to dst with standalone.publicPort
// and standalone.adminPort replaced. Every other value is semantically the
// same (json.RawMessage); the copy is re-encoded, so key order, indentation
// and line breaks may differ from the template.
func writeInstanceConfig(template, dst string, public, admin int) error {
	data, err := os.ReadFile(template)
	if err != nil {
		return fmt.Errorf("harness: read config template: %w", err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return fmt.Errorf("harness: config template: %w", err)
	}
	var standalone map[string]json.RawMessage
	if err := json.Unmarshal(top["standalone"], &standalone); err != nil || standalone == nil {
		return fmt.Errorf("harness: config template has no standalone object")
	}
	standalone["publicPort"] = json.RawMessage(strconv.Itoa(public))
	standalone["adminPort"] = json.RawMessage(strconv.Itoa(admin))
	if top["standalone"], err = json.Marshal(standalone); err != nil {
		return err
	}
	out, err := json.MarshalIndent(top, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dst, append(out, '\n'), 0o644)
}
