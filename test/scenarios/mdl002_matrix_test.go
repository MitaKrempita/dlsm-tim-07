package scenarios

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"dlsm/test/harness"
)

func newGenFor(p mdlPlan) *harness.Gen { return harness.NewGen(p.opSeed) }

// hookOwner is docs/tim/fica.md, "Failpoint okvir".
func hookOwner(hook string) string {
	switch {
	case strings.HasPrefix(hook, "wal."), strings.HasPrefix(hook, "memtable."), strings.HasPrefix(hook, "rotation."):
		return "Paja"
	case strings.HasPrefix(hook, "sstable."), strings.HasPrefix(hook, "scan."):
		return "Dimi"
	case strings.HasPrefix(hook, "manifest."), strings.HasPrefix(hook, "flush."), strings.HasPrefix(hook, "compaction."):
		return "Mita"
	case strings.HasPrefix(hook, "recovery."):
		return "Boki"
	}
	return ""
}

// agreementOf reports whether a row is either still a proposal to its
// owner or agreed by that owner, and never by someone else.
func agreementOf(r matrixRow) bool {
	pending := map[string]string{"Paja": "Paje", "Dimi": "Dimija", "Mita": "Mite", "Boki": "Bokija"}[r.Owner]
	return r.Agreement == "predlog, čeka saglasnost "+pending || r.Agreement == "saglasan "+r.Owner
}

func TestAgreementAcceptsOwnerConsent(t *testing.T) {
	for _, c := range []struct {
		owner, agreement string
		want             bool
	}{
		{"Boki", agreeBoki, true},
		{"Boki", "saglasan Boki", true},
		{"Boki", "saglasan Paja", false},
		{"Paja", agreeBoki, false},
		{"Mita", "", false},
	} {
		if got := agreementOf(matrixRow{Owner: c.owner, Agreement: c.agreement}); got != c.want {
			t.Errorf("owner %s agreement %q: %v, want %v", c.owner, c.agreement, got, c.want)
		}
	}
}

func TestMatrixHasARowPerMandatoryHook(t *testing.T) {
	crash := slices.Sorted(maps.Keys(crashRows))
	want := crashHooks()
	slices.Sort(want)
	if len(want) != 21 || !slices.Equal(crash, want) {
		t.Fatalf("CRASH rows %v, catalog %v", crash, want)
	}
	io := slices.Sorted(maps.Keys(ioRows))
	wantIO := ioErrorHooks()
	slices.Sort(wantIO)
	if len(wantIO) != 8 || !slices.Equal(io, wantIO) {
		t.Fatalf("IO_ERROR rows %v, catalog %v", io, wantIO)
	}
}

func TestMatrixRowsAreComplete(t *testing.T) {
	check := func(r matrixRow) {
		t.Helper()
		if r.Hook == "" || r.Logical == "" || r.Physical == "" || r.Reach == "" || len(r.ops) == 0 {
			t.Errorf("%s: incomplete row", r.ID())
		}
		if r.Owner != hookOwner(r.Hook) || !agreementOf(r) {
			t.Errorf("%s: owner %q agreement %q", r.ID(), r.Owner, r.Agreement)
		}
		for _, list := range [][]string{r.crash, r.recovery, r.repeat} {
			for _, name := range list {
				if _, ok := checkFuncs[name]; !ok {
					t.Errorf("%s: unknown check %q", r.ID(), name)
				}
			}
		}
		if len(r.recovery) == 0 {
			t.Errorf("%s: no recovery checks", r.ID())
		}
		for _, name := range commonRecoveryChecks {
			if !slices.Contains(r.recovery, name) {
				t.Errorf("%s: lacks common recovery check %s", r.ID(), name)
			}
		}
	}
	for _, r := range crashRows {
		check(r)
		if r.Action != harness.ActionCrash {
			t.Errorf("%s: action %s", r.Hook, r.Action)
		}
		if isRecoveryHook(r.Hook) {
			if len(r.repeat) == 0 || !slices.Contains(r.repeat, chkRecoveryNeverReady) || r.ops[0] != opRestart {
				t.Errorf("%s: recovery row needs repeat checks with never-ready", r.Hook)
			}
		} else if len(r.crash) == 0 || !slices.Contains(r.crash, chkInputsRetained) {
			t.Errorf("%s: crash checks must prove nothing protecting the old state was deleted", r.Hook)
		}
	}
	for _, r := range ioRows {
		check(r)
		if r.Action != harness.ActionIOError {
			t.Errorf("%s: action %s", r.Hook, r.Action)
		}
	}
}

func TestEveryCheckIsUsed(t *testing.T) {
	used := map[string]bool{}
	for _, rows := range []map[string]matrixRow{crashRows, ioRows} {
		for _, r := range rows {
			for _, list := range [][]string{r.crash, r.recovery, r.repeat} {
				for _, n := range list {
					used[n] = true
				}
			}
		}
	}
	// wal-append-only and wal-bytes also prove the torn tail of a recovery
	// step (mdl002.go); every check is reachable from some row.
	for name := range checkFuncs {
		if !used[name] {
			t.Errorf("check %s is not used by any row", name)
		}
	}
}

func TestMutationHookFatesFollowK3(t *testing.T) {
	// CLAUDE.md §10-K3 and spec §9.3: the hooks that decide a mutation.
	want := map[string]string{
		"wal.before-append":                    fateAbsent,
		"wal.after-record-prefix":              fateAbsent,
		"wal.after-append.before-sync":         fateAmbiguous,
		"wal.after-sync.before-memtable":       fateApplied,
		"memtable.after-apply.before-response": fateApplied,
	}
	for hook, fate := range want {
		if mutationHookFate[hook] != fate {
			t.Errorf("%s: %s, want %s", hook, mutationHookFate[hook], fate)
		}
	}
	for hook := range crashRows {
		_, decides := mutationHookFate[hook]
		mutating := slices.Contains(crashRows[hook].ops, opMutation) || slices.Contains(crashRows[hook].ops, opRotation)
		if decides != mutating {
			t.Errorf("%s: decides a mutation %v, reached by a mutation %v", hook, decides, mutating)
		}
	}
}

func TestTargetBytesPerHook(t *testing.T) {
	m := mutation{Kind: "PUT", Key: "k1", Value: []byte{1, 2, 3}}
	frame := walFrameLength(m)
	if frame != 30+2+3 {
		t.Fatalf("frame %d", frame)
	}
	if walFrameLength(mutation{Kind: "DELETE", Key: "abc"}) != 33 {
		t.Fatal("DELETE frame has value length 0")
	}
	for hook, want := range map[string]int64{
		"wal.before-append":                         0,
		"wal.after-record-prefix":                   7,
		"wal.after-append.before-sync":              frame,
		"wal.after-sync.before-memtable":            frame,
		"memtable.after-apply.before-response":      frame,
		"rotation.after-new-wal-sync.before-switch": 0,
	} {
		if got := targetBytes(hook, &m, 7); got != want {
			t.Errorf("%s: %d, want %d", hook, got, want)
		}
	}
}
