package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

// InspectResult is one run of "dlsm inspect": the arguments, the raw exit
// code (-1 when the process did not exit by itself) and both streams. It is
// also the content of the saved artifact.
type InspectResult struct {
	Arguments []string `json:"arguments"`
	ExitCode  int      `json:"exitCode"`
	Stdout    string   `json:"stdout"`
	Stderr    string   `json:"stderr"`
}

// Inspect runs the configured production binary over an idle subcase.
func (c *Case) Inspect(ctx context.Context, s *Subcase, kind, target string) (InspectResult, error) {
	r := InspectResult{ExitCode: -1}
	if s == nil || s.c != c {
		return r, errors.New("harness: inspector subcase belongs to another case")
	}
	if kind != "manifest" && kind != "wal" && kind != "sstable" || (kind == "sstable") != (target != "") {
		return r, errors.New("harness: invalid inspector kind or target")
	}
	if err := c.gate(); err != nil {
		return r, err
	}
	if err := checkIdle(s.DataDir); err != nil {
		return r, err
	}
	ctx, cancel := withDefaultTimeout(ctx, 20*time.Second)
	defer cancel()
	r.Arguments = []string{"inspect", kind, "--data-dir=" + s.DataDir}
	if target != "" {
		r.Arguments = append(r.Arguments, target)
	}
	cmd := exec.CommandContext(ctx, c.cfg.DlsmBinary, r.Arguments...)
	cmd.WaitDelay = time.Second
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	r.Stdout, r.Stderr = out.String(), errOut.String()
	if cmd.ProcessState != nil {
		r.ExitCode = cmd.ProcessState.ExitCode()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		err = nil
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	f, saveErr := os.CreateTemp(s.ArtifactDir, "inspect-"+kind+"-*.json")
	if saveErr == nil {
		name := f.Name()
		saveErr = f.Close()
		if saveErr == nil {
			var data []byte
			data, saveErr = json.MarshalIndent(r, "", "  ")
			if saveErr == nil {
				saveErr = os.WriteFile(name, data, 0o644)
			}
		}
		c.addArtifact(name)
		c.Trace.Note(s.Name, fmt.Sprintf("inspect %s: exit %d, artifact %s", kind, r.ExitCode, filepath.Base(name)))
	}
	return r, errors.Join(err, saveErr)
}
