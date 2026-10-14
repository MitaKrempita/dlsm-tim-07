// Owner: Fića.

package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestInspectExitCodes(t *testing.T) {
	calls := 0
	ret := 0
	fake := func(InspectRequest) int {
		calls++
		return ret
	}
	full := map[string]InspectFunc{inspectManifest: fake, inspectWAL: fake, inspectSSTable: fake}

	cases := []struct {
		name     string
		args     []string
		registry map[string]InspectFunc
		ret      int
		want     int
		called   bool
	}{
		{"no kind", nil, full, 0, 2, false},
		{"unknown kind", []string{"index"}, full, 0, 2, false},
		{"unknown flag", []string{"wal", "--nope"}, full, 0, 2, false},
		{"empty data dir", []string{"wal", "--data-dir="}, full, 0, 2, false},
		{"manifest with argument", []string{"manifest", "x"}, full, 0, 2, false},
		{"wal with argument", []string{"wal", "x"}, full, 0, 2, false},
		{"sstable without target", []string{"sstable"}, full, 0, 2, false},
		{"sstable with two targets", []string{"sstable", "1", "2"}, full, 0, 2, false},
		{"sstable empty target", []string{"sstable", ""}, full, 0, 2, false},
		{"flag after target", []string{"sstable", "1", "--data-dir=/d"}, full, 0, 2, false},
		{"not implemented manifest", []string{"manifest"}, map[string]InspectFunc{}, 0, 3, false},
		{"not implemented wal", []string{"wal"}, map[string]InspectFunc{}, 0, 3, false},
		{"not implemented sstable", []string{"sstable", "7"}, map[string]InspectFunc{}, 0, 3, false},
		{"valid", []string{"wal"}, full, 0, 0, true},
		{"corrupt", []string{"manifest"}, full, 1, 1, true},
		{"bad target", []string{"sstable", "x"}, full, 2, 2, true},
		{"out of contract", []string{"wal"}, full, 3, 1, true},
		{"negative", []string{"wal"}, full, -1, 1, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls, ret = 0, tc.ret
			var stdout, stderr bytes.Buffer
			code := runInspect(tc.args, &stdout, &stderr, tc.registry)
			if code != tc.want {
				t.Fatalf("exit = %d, want %d; stderr %q", code, tc.want, stderr.String())
			}
			if (calls == 1) != tc.called || calls > 1 {
				t.Fatalf("inspector called %d times, want called=%v", calls, tc.called)
			}
			if code != 0 && !tc.called && stderr.Len() == 0 {
				t.Fatal("no diagnostic on stderr")
			}
		})
	}
}

func TestInspectPassesDataDirAndTarget(t *testing.T) {
	var got InspectRequest
	fake := func(req InspectRequest) int {
		got = req
		req.Stdout.Write([]byte("out\n"))
		return 0
	}
	reg := map[string]InspectFunc{inspectSSTable: fake, inspectWAL: fake}
	var stdout, stderr bytes.Buffer

	if code := runInspect([]string{"wal"}, &stdout, &stderr, reg); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if got.DataDir != "/var/lib/dlsm" || got.Target != "" {
		t.Fatalf("request %+v, want the default data dir and no target", got)
	}
	if stdout.String() != "out\n" {
		t.Fatalf("stdout %q, want the inspector's output", stdout.String())
	}

	if code := runInspect([]string{"sstable", "--data-dir=/tmp/x", "sst-00000000000000000007.sst"}, &stdout, &stderr, reg); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if got.DataDir != "/tmp/x" || got.Target != "sst-00000000000000000007.sst" {
		t.Fatalf("request %+v", got)
	}
}

func TestRunDispatchesInspect(t *testing.T) {
	// No inspector is registered in this build yet; when one is, this
	// still holds for the kinds without one.
	for _, kind := range []string{inspectManifest, inspectWAL} {
		if inspectors[kind] != nil {
			continue
		}
		var stdout, stderr bytes.Buffer
		if code := run([]string{"inspect", kind}, &stdout, &stderr); code != 3 {
			t.Fatalf("inspect %s: exit %d, want 3", kind, code)
		}
		if !strings.Contains(stderr.String(), "not implemented") {
			t.Fatalf("stderr %q", stderr.String())
		}
	}
}

func TestRegisterInspectorRefusesMistakes(t *testing.T) {
	mustPanic := func(name string, f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: no panic", name)
			}
		}()
		f()
	}
	saved := inspectors
	inspectors = map[string]InspectFunc{}
	defer func() { inspectors = saved }()

	ok := func(InspectRequest) int { return 0 }
	mustPanic("unknown kind", func() { registerInspector("index", ok) })
	mustPanic("nil", func() { registerInspector(inspectWAL, nil) })
	registerInspector(inspectWAL, ok)
	mustPanic("twice", func() { registerInspector(inspectWAL, ok) })
	if inspectors[inspectWAL] == nil {
		t.Fatal("not registered")
	}
}
