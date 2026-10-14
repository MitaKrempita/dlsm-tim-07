package scenarios

import (
	"errors"
	"strings"
	"testing"

	"dlsm/test/harness"
)

// TestClassifyMutationK3 is the table of CLAUDE.md §10-K3 and spec §9.3,
// §28.3.
func TestClassifyMutationK3(t *testing.T) {
	resp := func(status int, code string) clientObs {
		return clientObs{Outcome: harness.OutcomeResponse, HTTPStatus: status, Code: code}
	}
	lost := func(o harness.Outcome, hook string) clientObs { return clientObs{Outcome: o, Hook: hook} }
	withHook := func(o clientObs, hook string) clientObs { o.Hook = hook; return o }
	for _, tc := range []struct {
		name string
		obs  clientObs
		fate string
	}{
		{"200", resp(200, ""), fateApplied},
		{"400 rejected", resp(400, "INVALID_REQUEST"), fateAbsent},
		{"503 not ready", resp(503, "NODE_NOT_READY"), fateAbsent},
		{"504 server deadline before the sequence", resp(504, "DEADLINE_EXCEEDED"), fateAbsent},
		{"not sent", clientObs{Outcome: harness.OutcomeNotSent}, fateAbsent},
		{"500 without hook evidence", resp(500, "STORAGE_IO"), fateAmbiguous},
		{"no response", lost(harness.OutcomeNoResponse, ""), fateAmbiguous},
		{"client timeout", lost(harness.OutcomeTimeout, ""), fateAmbiguous},
		{"CRASH before append", lost(harness.OutcomeNoResponse, "wal.before-append"), fateAbsent},
		{"CRASH after prefix", lost(harness.OutcomeNoResponse, "wal.after-record-prefix"), fateAbsent},
		{"CRASH after append, before sync", lost(harness.OutcomeNoResponse, "wal.after-append.before-sync"), fateAmbiguous},
		{"CRASH after sync", lost(harness.OutcomeNoResponse, "wal.after-sync.before-memtable"), fateApplied},
		{"CRASH after apply", lost(harness.OutcomeNoResponse, "memtable.after-apply.before-response"), fateApplied},
		{"CRASH in rotation", lost(harness.OutcomeNoResponse, "rotation.after-switch.before-flush"), fateAbsent},
		{"IO_ERROR before append (500)", withHook(resp(500, "STORAGE_IO"), "wal.before-append"), fateAbsent},
		{"IO_ERROR on prefix rest (500)", withHook(resp(500, "STORAGE_IO"), "wal.after-record-prefix"), fateAbsent},
		{"IO_ERROR on sync (500)", withHook(resp(500, "STORAGE_IO"), "wal.after-append.before-sync"), fateAmbiguous},
	} {
		fate, reason, err := classifyMutation(tc.obs)
		if err != nil || fate != tc.fate || reason == "" {
			t.Errorf("%s: fate %q reason %q err %v, want %s", tc.name, fate, reason, err, tc.fate)
		}
	}
	for _, tc := range []struct {
		name string
		obs  clientObs
	}{
		{"200 after a crash before the force", withHook(resp(200, ""), "wal.after-append.before-sync")},
		{"404 is no mutation outcome", resp(404, "NOT_FOUND")},
		{"scan hook decides no mutation", lost(harness.OutcomeNoResponse, "scan.after-snapshot.before-merge")},
		{"503 after a proven sync", withHook(resp(503, "NODE_NOT_READY"), "wal.after-sync.before-memtable")},
	} {
		if fate, _, err := classifyMutation(tc.obs); err == nil {
			t.Errorf("%s: accepted as %s", tc.name, fate)
		}
	}
}

func put(k string, v ...byte) mutation {
	if v == nil {
		v = []byte{}
	}
	return mutation{Kind: "PUT", Key: k, Value: v}
}

func del(k string) mutation { return mutation{Kind: "DELETE", Key: k} }

func TestCandidatesUpdateAndResolve(t *testing.T) {
	c := newCandidates()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(c.update(put("a", 1), fateApplied))
	must(c.update(put("b"), fateApplied)) // empty value: present
	must(c.update(put("c", 9), fateAbsent))
	if len(c.states) != 1 || len(c.states[0]) != 2 {
		t.Fatalf("states %v", c.states)
	}
	if _, ok := c.states[0]["c"]; ok {
		t.Fatal("absent mutation applied")
	}

	// One ambiguous mutation: two complete candidates, never a partial one.
	must(c.update(put("a", 2, 2), fateAmbiguous))
	if len(c.states) != 2 {
		t.Fatalf("%d candidates after an ambiguous PUT", len(c.states))
	}
	// A confirmed operation enters every candidate.
	must(c.update(del("b"), fateApplied))
	for i, s := range c.states {
		if _, ok := s["b"]; ok {
			t.Fatalf("candidate %d misses the confirmed DELETE", i)
		}
	}
	// A second ambiguous mutation would need a third candidate.
	if err := c.update(put("d", 4), fateAmbiguous); err == nil || !strings.Contains(err.Error(), "najviše jedna mutacija") {
		t.Fatalf("third candidate accepted: %v", err)
	}

	// Exact reads keep the matching candidate.
	observed := kvState{"a": {2, 2}}
	d, err := c.resolve(observed)
	if err != nil || d != observed.digest() || len(c.states) != 1 {
		t.Fatalf("resolve: %v %v", d, err)
	}
	// Then a state matching nothing is a failure that names the key.
	if _, err := c.resolve(kvState{"a": {1}}); err == nil || !strings.Contains(err.Error(), `"a"`) {
		t.Fatalf("mismatch accepted: %v", err)
	}
}

func TestAmbiguousNoOpStaysOneCandidate(t *testing.T) {
	c := newCandidates()
	if err := c.update(del("x"), fateAmbiguous); err != nil {
		t.Fatal(err)
	}
	if len(c.states) != 1 {
		t.Fatalf("DELETE of an absent key made %d candidates", len(c.states))
	}
	// After that, another ambiguous mutation may still branch once.
	if err := c.update(put("x", 1), fateAmbiguous); err != nil || len(c.states) != 2 {
		t.Fatalf("%d candidates, %v", len(c.states), err)
	}
}

func TestDigestSeparatesEmptyFromAbsent(t *testing.T) {
	empty := kvState{"k": {}}
	absent := kvState{}
	if empty.digest() == absent.digest() {
		t.Fatal("empty value and absence have one digest")
	}
	if (kvState{"ab": {1}}).digest() == (kvState{"a": {'b', 1}}).digest() {
		t.Fatal("digest is ambiguous over key and value boundaries")
	}
	s := kvState{"k": {1}}
	cl := s.clone()
	cl["k"][0] = 2
	if s["k"][0] != 1 {
		t.Fatal("clone shares value bytes")
	}
	if c := (kvState{"e": {}}).clone(); c["e"] == nil {
		t.Fatal("clone turned an empty value into nil")
	}
}

func TestCoverageHolesAndTable(t *testing.T) {
	c := newCoverage(50)
	// 21 hooks + 3 repeated recovery + 2 prefix cuts + 8 + 5 + 6 + cycles.
	if n := len(c.holes()); n != 21+3+2+8+5+6+1 {
		t.Fatalf("%d holes in an empty table", n)
	}
	for _, h := range crashHooks() {
		c.crash(h, 0, 1)
		if isRecoveryHook(h) {
			c.crash(h, 0, 2)
		}
	}
	c.prefixCut(prefixCutHeader, 1)
	c.prefixCut(prefixCutBody, 2)
	for _, h := range ioErrorHooks() {
		c.ioError(h, 3)
	}
	for _, k := range corruptionKinds {
		c.corruption(k, 4)
	}
	for _, k := range guardKinds[:len(guardKinds)-1] {
		c.guard(k, 5)
	}
	holes := c.holes()
	// 24 crash cycles so far and one guard missing.
	if len(holes) != 2 || !strings.Contains(strings.Join(holes, " "), guardKinds[len(guardKinds)-1]) {
		t.Fatalf("holes %v", holes)
	}
	err := holesError(holes)
	var f *Failure
	if !errors.As(err, &f) || f.Phase != "coverage" || !strings.Contains(f.Diagnostic, "nikad preskakanje") {
		t.Fatalf("holes error %v", err)
	}
	parts := map[string]bool{}
	for _, it := range c.table() {
		parts[it.Part] = true
	}
	if len(parts) != 4 {
		t.Fatalf("table parts %v", parts)
	}
	c.hit(partCrash, "extra", 9)
	if len(c.holes()) != 2 {
		t.Fatal("an unrequired item became a hole")
	}
}
