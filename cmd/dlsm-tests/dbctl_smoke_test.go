package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// runDbctlSmoke runs "sh dbctl smoke --no-build --seed <seed>" with a stub
// docker first on PATH. The stub records that it ran and fails, so no real
// Docker is touched. It returns the exit status and whether docker ran.
func runDbctlSmoke(t *testing.T, seed string) (int, bool) {
	t.Helper()
	dbctl, err := filepath.Abs(filepath.Join("..", "..", "dbctl"))
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	marker := filepath.Join(bin, "docker-called")
	stub := "#!/bin/sh\necho \"$*\" >> '" + marker + "'\nexit 1\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", dbctl, "smoke", "--no-build", "--seed", seed)
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	status := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("dbctl smoke --seed %s: %v\n%s", seed, err, out)
		}
		status = exitErr.ExitCode()
	}
	_, statErr := os.Stat(marker)
	return status, statErr == nil
}

// A seed that strconv.ParseUint(s, 10, 64) rejects is wrong usage: exit 2
// before any docker command, so no container starts.
func TestDbctlSmokeRejectsSeedOutsideUint64(t *testing.T) {
	for _, seed := range []string{
		"18446744073709551616",
		"18446744083709551615",
		"99999999999999999999",
		"100000000000000000000",
		"",
		"12a",
		"-1",
	} {
		status, dockerRan := runDbctlSmoke(t, seed)
		if status != 2 || dockerRan {
			t.Errorf("seed %q: exit %d, docker ran %v; want exit 2 and no docker call", seed, status, dockerRan)
		}
	}
}

// Seeds inside uint64, the boundary and leading zeros included, pass the
// check and reach docker (the stub then fails the run with exit 1).
func TestDbctlSmokeAcceptsUint64Seed(t *testing.T) {
	for _, seed := range []string{
		"0",
		"12345",
		"18446744073709551615",
		"018446744073709551615",
		"18446744069999999999",
	} {
		status, dockerRan := runDbctlSmoke(t, seed)
		if status == 2 || !dockerRan {
			t.Errorf("seed %q: exit %d, docker ran %v; want the seed accepted and docker called", seed, status, dockerRan)
		}
	}
}
