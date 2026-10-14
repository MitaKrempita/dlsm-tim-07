// Owner: Fića.
//
// case.go owns the resources of one scenario run:
//
//	<work root>/<run id>/<case id>/<subcase>/data   data directory per subcase
//	<artifacts root>/<case id>/trace.json           operation trace
//	<artifacts root>/<case id>/<subcase>/...        instance config, stdout
//	                                                and stderr per start,
//	                                                saved artifacts
//	<artifacts root>/<case id>/data-snapshot[.json] data of a failed case
//
// The runner sets the artifacts root to reports/artifacts/<seed>/<run id>,
// so a later run never overwrites what an earlier report names.
//
// The work root is the mounted volume (never a container layer or /tmp:
// spec §3 grades sync on the mounted file system). Every scenario and
// subcase starts from its own empty directory (spec §29, "Zajednička
// pravila"; CLAUDE.md §10-K8). Cleanup is idempotent, bounded and removes
// only this run's case directory: it deletes all failpoints (which also
// releases pauses), kills the processes, copies the data of a failed case
// into its artifacts, writes the trace and removes the work directory
// (spec File 01 §25.2, §25.5; CLAUDE.md §10-K9). Artifacts stay for the
// report.

package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// Defaults for the student-tests image.
const (
	DefaultDlsmBinary     = "/usr/local/bin/dlsm"
	DefaultConfigTemplate = "/etc/dlsm/cluster.json"
	DefaultArtifactsRoot  = "reports/artifacts"
	// DefaultCleanupTimeout bounds Cleanup when ctx has no deadline.
	DefaultCleanupTimeout = 30 * time.Second
	// maxCaseIDLength keeps every generated request ID within 64 bytes.
	maxCaseIDLength = 32
)

// CaseConfig is the input of one scenario run.
type CaseConfig struct {
	CaseID string
	Seed   uint64
	// RunID is unique per runner invocation; resources are created under
	// WorkRoot/RunID so cleanup can never touch anything else.
	RunID          string
	WorkRoot       string
	ArtifactsRoot  string
	DlsmBinary     string
	ConfigTemplate string
	// MaxSnapshotBytes bounds the copy of a failed case's data
	// (snapshot.go); 0 means DefaultMaxSnapshotBytes.
	MaxSnapshotBytes int64
}

// Case is one scenario run.
type Case struct {
	cfg         CaseConfig
	Trace       *Trace
	IDs         *RequestIDs
	runDir      string
	workDir     string
	artifactDir string

	mu        sync.Mutex
	subcases  map[string]*Subcase
	nodes     []*ChildProcess
	artifacts []string
	// closed is set when Cleanup begins; after it the case starts no
	// process and creates no node or subcase.
	closed  bool
	removed bool
	failed  bool // MarkFailed: save the data before removing it
	saved   bool // the data was saved (or saving was attempted)
	keep    bool // saving failed: the work directory is not removed
}

// ErrCaseClosed is returned by Start, NewNode and Subcase after Cleanup.
var ErrCaseClosed = errors.New("harness: case was cleaned up")

// Subcase is one isolated part of a scenario with its own directories.
type Subcase struct {
	c           *Case
	Name        string
	Dir         string // work directory of the subcase
	DataDir     string // empty data directory for its first instance
	ArtifactDir string

	nodeNames map[string]bool // guarded by c.mu
}

// NewCase validates cfg and creates the case's work directory, which must
// not exist yet.
func NewCase(cfg CaseConfig) (*Case, error) {
	if cfg.CaseID == "" || len(cfg.CaseID) > maxCaseIDLength || !ValidRequestID(cfg.CaseID) {
		return nil, fmt.Errorf("harness: invalid case id %q", cfg.CaseID)
	}
	if !validName(cfg.RunID) {
		return nil, fmt.Errorf("harness: invalid run id %q", cfg.RunID)
	}
	if cfg.WorkRoot == "" {
		return nil, errors.New("harness: work root is required")
	}
	if cfg.ArtifactsRoot == "" {
		cfg.ArtifactsRoot = DefaultArtifactsRoot
	}
	if cfg.DlsmBinary == "" {
		cfg.DlsmBinary = DefaultDlsmBinary
	}
	if cfg.ConfigTemplate == "" {
		cfg.ConfigTemplate = DefaultConfigTemplate
	}
	ids, err := NewRequestIDs(cfg.CaseID, cfg.Seed)
	if err != nil {
		return nil, err
	}
	root, err := filepath.Abs(cfg.WorkRoot)
	if err != nil {
		return nil, err
	}
	runDir := filepath.Join(root, cfg.RunID)
	workDir := filepath.Join(runDir, cfg.CaseID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("harness: case work directory: %w", err)
	}
	artifactDir := filepath.Join(cfg.ArtifactsRoot, cfg.CaseID)
	if err := os.MkdirAll(artifactDir, 0o755); err != nil {
		return nil, err
	}
	return &Case{
		cfg:         cfg,
		Trace:       NewTrace(cfg.CaseID, cfg.Seed, cfg.RunID),
		IDs:         ids,
		runDir:      runDir,
		workDir:     workDir,
		artifactDir: artifactDir,
		subcases:    map[string]*Subcase{},
	}, nil
}

// validName allows names that are safe as one path element.
func validName(s string) bool {
	return ValidRequestID(s) && s != "." && s != ".."
}

// ID returns the scenario ID.
func (c *Case) ID() string { return c.cfg.CaseID }

// Seed returns the run seed.
func (c *Case) Seed() uint64 { return c.cfg.Seed }

// WorkDir returns the case's work directory.
func (c *Case) WorkDir() string { return c.workDir }

// ArtifactDir returns <artifacts root>/<case id>.
func (c *Case) ArtifactDir() string { return c.artifactDir }

// TracePath returns where the trace is written.
func (c *Case) TracePath() string { return filepath.Join(c.artifactDir, "trace.json") }

// Subcase creates the directories of a new subcase with an empty data
// directory. A name can be used once per case.
func (c *Case) Subcase(name string) (*Subcase, error) {
	if !validName(name) {
		return nil, fmt.Errorf("harness: invalid subcase name %q", name)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrCaseClosed
	}
	if _, ok := c.subcases[name]; ok {
		return nil, fmt.Errorf("harness: subcase %q exists", name)
	}
	s := &Subcase{
		c:           c,
		Name:        name,
		Dir:         filepath.Join(c.workDir, name),
		ArtifactDir: filepath.Join(c.artifactDir, name),
	}
	s.DataDir = filepath.Join(s.Dir, "data")
	if err := os.Mkdir(s.Dir, 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(s.DataDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(s.ArtifactDir, 0o755); err != nil {
		return nil, err
	}
	c.subcases[name] = s
	return s, nil
}

func (c *Case) addArtifact(path string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !slices.Contains(c.artifacts, path) {
		c.artifacts = append(c.artifacts, path)
	}
}

// ArtifactPaths returns the trace path followed by every other artifact,
// sorted, for the report's artifactPaths.
func (c *Case) ArtifactPaths() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	paths := slices.Clone(c.artifacts)
	slices.Sort(paths)
	return append([]string{c.TracePath()}, paths...)
}

// SaveArtifact writes data to <artifact dir>/<rel> (e.g. inspector output
// of a failed case) and lists it in ArtifactPaths.
func (c *Case) SaveArtifact(rel string, data []byte) (string, error) {
	if !filepath.IsLocal(rel) {
		return "", fmt.Errorf("harness: artifact path %q", rel)
	}
	path := filepath.Join(c.artifactDir, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return "", err
	}
	c.addArtifact(path)
	return path, nil
}

// WriteTrace writes trace.json now; Cleanup writes it again at the end.
func (c *Case) WriteTrace() (string, error) {
	return c.TracePath(), c.Trace.WriteFile(c.TracePath())
}

// NewNode creates an instance named name in subcase s over dataDir ("" is
// s.DataDir). A second instance over the same directory gets its own ports
// and config (MDL-002 startup guard). A name can be used once per subcase:
// its config and logs live in the subcase's artifact directory, so a
// second node of the same name would overwrite them.
func (c *Case) NewNode(s *Subcase, name, dataDir string) (*ChildProcess, error) {
	if !validName(name) {
		return nil, fmt.Errorf("harness: invalid node name %q", name)
	}
	c.mu.Lock()
	if s.nodeNames[name] {
		c.mu.Unlock()
		return nil, fmt.Errorf("harness: node %q exists in subcase %q", name, s.Name)
	}
	if s.nodeNames == nil {
		s.nodeNames = map[string]bool{}
	}
	s.nodeNames[name] = true // reserved before any file is written
	c.mu.Unlock()
	if dataDir == "" {
		dataDir = s.DataDir
	}
	if err := c.gate(); err != nil {
		return nil, err
	}
	p, err := NewChildProcess(ChildConfig{
		Name:           name,
		Subcase:        s.Name,
		Binary:         c.cfg.DlsmBinary,
		DataDir:        dataDir,
		ConfigTemplate: c.cfg.ConfigTemplate,
		ConfigPath:     filepath.Join(s.ArtifactDir, name+".cluster.json"),
		LogDir:         s.ArtifactDir,
		Trace:          c.Trace,
		OnArtifact:     c.addArtifact,
		Gate:           c.gate,
	})
	if err != nil {
		c.mu.Lock()
		delete(s.nodeNames, name)
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		// Never started, so nothing to stop; Cleanup will not see p, so
		// its ports are released here.
		p.releasePorts()
		return nil, ErrCaseClosed
	}
	c.nodes = append(c.nodes, p)
	return p, nil
}

// gate refuses new nodes and starts once Cleanup has begun.
func (c *Case) gate() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrCaseClosed
	}
	return nil
}

// NewClient returns a client for ep that records into the case trace
// under subcase s and shares the case's request ID sequence.
func (c *Case) NewClient(s *Subcase, ep Endpoints) *Client {
	return NewClient(ep, c.Trace, c.IDs, s.Name)
}

// Note adds a marker to the trace.
func (s *Subcase) Note(text string) { s.c.Trace.Note(s.Name, text) }

// CloneDataFrom copies the stopped data directory of src into this
// subcase's data directory, which must still be empty.
func (s *Subcase) CloneDataFrom(src *Subcase) error {
	entries, err := os.ReadDir(s.DataDir)
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		return fmt.Errorf("harness: data directory of %s is not empty", s.Name)
	}
	if err := checkIdle(src.DataDir); err != nil {
		return err
	}
	if err := os.Remove(s.DataDir); err != nil {
		return err
	}
	ev, err := CloneDir(src.DataDir, s.DataDir)
	s.c.Trace.add(Event{Kind: EventDirClone, Subcase: s.Name, Clone: &ev})
	return err
}

// PatchByte changes one byte in this subcase's stopped data directory and
// records the edit in the trace.
func (s *Subcase) PatchByte(rel string, offset int64, newByte byte) (FileEdit, error) {
	return s.record(PatchByte(s.DataDir, rel, offset, newByte))
}

// FlipByte XORs one byte with mask and records the edit.
func (s *Subcase) FlipByte(rel string, offset int64, mask byte) (FileEdit, error) {
	return s.record(FlipByte(s.DataDir, rel, offset, mask))
}

// TruncateFile shortens a file and records the edit.
func (s *Subcase) TruncateFile(rel string, newLength int64) (FileEdit, error) {
	return s.record(TruncateFile(s.DataDir, rel, newLength))
}

// RemoveFile deletes a file and records the edit.
func (s *Subcase) RemoveFile(rel string) (FileEdit, error) {
	return s.record(RemoveFile(s.DataDir, rel))
}

// MakeDir creates one directory (its parent must exist) in this subcase's
// stopped data directory and records the edit, e.g. the "directories
// only, no node.json" start of MDL-002 (spec §14.2).
func (s *Subcase) MakeDir(rel string) (FileEdit, error) {
	return s.record(MakeDir(s.DataDir, rel))
}

func (s *Subcase) record(edit FileEdit, err error) (FileEdit, error) {
	if err != nil {
		return edit, err
	}
	e := edit
	s.c.Trace.add(Event{Kind: EventFileEdit, Subcase: s.Name, File: &e})
	return edit, nil
}

// Cleanup releases and deletes all failpoints of running instances, kills
// them, waits for their exit, saves the data of a failed case
// (snapshot.go), writes the trace and removes the case work directory. It
// runs after success and failure, may be called again, and keeps the work
// directory if a process could not be stopped or the data could not be
// saved. From its start the case is closed: no node, subcase or process
// start succeeds, so a scenario still running after its deadline cannot
// leave a process behind (CLAUDE.md §10-K9).
func (c *Case) Cleanup(ctx context.Context) error {
	ctx, cancel := withDefaultTimeout(ctx, DefaultCleanupTimeout)
	defer cancel()

	c.mu.Lock()
	c.closed = true
	nodes := slices.Clone(c.nodes)
	c.mu.Unlock()

	var errs []error
	for _, n := range nodes {
		if !n.Running() {
			continue
		}
		cl := NewClient(n, c.Trace, c.IDs, "cleanup")
		callCtx, callCancel := context.WithTimeout(ctx, pollCallTimeout)
		_, _ = cl.DeleteAllFailpoints(callCtx) // best effort: the kill follows
		callCancel()
	}
	stopped := true
	for _, n := range nodes {
		if err := n.Kill(); err != nil {
			errs = append(errs, err)
		}
		if _, err := n.WaitExit(ctx); err != nil && !errors.Is(err, ErrNotStarted) {
			errs = append(errs, err)
			stopped = false
			continue
		}
		n.releasePorts() // reserved until now, also while the node was stopped
	}
	// A failed case (or one whose cleanup already failed and so will be
	// reported FAILED) keeps a copy of its data for review; only once
	// every process has exited, so the copy is of a stopped directory.
	c.mu.Lock()
	save := stopped && !c.removed && !c.saved && (c.failed || len(errs) > 0)
	if save {
		c.saved = true
	}
	c.mu.Unlock()
	if save {
		if err := c.saveWorkDir(); err != nil {
			errs = append(errs, fmt.Errorf("harness: save data of failed case: %w", err))
			c.mu.Lock()
			c.keep = true
			c.mu.Unlock()
		}
	}
	if _, err := c.WriteTrace(); err != nil {
		errs = append(errs, err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if stopped && !c.removed && !c.keep {
		if err := os.RemoveAll(c.workDir); err != nil {
			errs = append(errs, err)
		} else {
			c.removed = true
			_ = os.Remove(c.runDir) // only succeeds once the run directory is empty
		}
	}
	return errors.Join(errs...)
}
