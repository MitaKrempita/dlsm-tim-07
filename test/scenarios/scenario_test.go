package scenarios

import (
	"bufio"
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// specHeadings reads "#### `CP1-…` — title" from the CP1 specification.
func specHeadings(t *testing.T) (ids []string, titles map[string]string) {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "..", "docs", "spec", "Checkpoint_1.md"))
	if err != nil {
		t.Fatalf("open spec: %v", err)
	}
	defer f.Close()
	re := regexp.MustCompile("^#### `(CP1-[A-Z]{3}-[0-9]{3})` — (.+)$")
	titles = map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if m := re.FindStringSubmatch(sc.Text()); m != nil {
			ids = append(ids, m[1])
			titles[m[1]] = m[2]
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return ids, titles
}

func TestRegistryMatchesSpec(t *testing.T) {
	specIDs, titles := specHeadings(t)
	if len(specIDs) != 33 {
		t.Fatalf("spec has %d scenario headings, want 33", len(specIDs))
	}
	all := All()
	if len(all) != len(specIDs) {
		t.Fatalf("registry has %d scenarios, spec %d", len(all), len(specIDs))
	}
	for i, s := range all {
		if s.ID != specIDs[i] {
			t.Errorf("position %d: registry %s, spec %s", i, s.ID, specIDs[i])
		}
		if s.Title != titles[s.ID] {
			t.Errorf("%s: title %q, spec %q", s.ID, s.Title, titles[s.ID])
		}
	}
	if err := Validate(all); err != nil {
		t.Fatal(err)
	}
}

func TestOwnersFollowClaudeMD(t *testing.T) {
	want := map[string]string{
		"CP1-API-001": "Boki", "CP1-API-002": "Boki", "CP1-API-003": "Dimi", "CP1-API-004": "Boki", "CP1-API-005": "Boki",
		"CP1-WAL-007": "Boki", "CP1-WAL-008": "Boki", "CP1-MDL-001": "Boki", "CP1-MDL-002": "Fića", "CP1-FLS-007": "Paja",
	}
	for _, s := range All() {
		owner, ok := want[s.ID]
		if !ok {
			switch s.ID[4:7] {
			case "WAL":
				owner = "Paja"
			case "FLS", "CMP":
				owner = "Mita"
			case "SST":
				owner = "Dimi"
			}
		}
		if s.Owner != owner {
			t.Errorf("%s: owner %q, want %q", s.ID, s.Owner, owner)
		}
	}
}

func TestAllReturnsFreshSlice(t *testing.T) {
	a := All()
	a[0].ID = "changed"
	if All()[0].ID != "CP1-API-001" {
		t.Fatal("All shares its backing array")
	}
}

func TestBudgets(t *testing.T) {
	for _, s := range All() {
		want := DefaultBudget
		if s.ID == "CP1-MDL-001" || s.ID == "CP1-MDL-002" {
			want = CampaignBudget
		}
		if got := s.EffectiveBudget(); got != want {
			t.Errorf("%s: budget %v, want %v", s.ID, got, want)
		}
	}
}

func TestNotImplemented(t *testing.T) {
	err := NotImplemented(context.Background(), nil)
	if !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("got %v", err)
	}
}

func TestValidateRejectsBadRegistry(t *testing.T) {
	list := []Scenario{
		{ID: "A", Title: "t", Owner: "o", Run: NotImplemented},
		{ID: "A", Title: "t", Owner: "o", Run: NotImplemented},
		{ID: "B", Title: "t", Owner: "o"},
		{ID: "C", Title: "t", Owner: "o", Run: NotImplemented,
			Params: []ParamSpec{{Name: "n", Kind: IntParam, Default: "9", Min: 0, Max: 5}}},
	}
	err := Validate(list)
	if err == nil {
		t.Fatal("bad registry accepted")
	}
	for _, want := range []string{"A: registered twice", "B: missing", "C: default"} {
		if !regexp.MustCompile(regexp.QuoteMeta(want)).MatchString(err.Error()) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

func TestEnvProgress(t *testing.T) {
	env := NewEnv(nil, 7, Params{})
	if p := env.Progress(); p.Phase != PhaseRun || p.OperationIndex != nil || len(p.IDs) != 0 {
		t.Fatalf("fresh progress %+v", p)
	}
	env.Phase("recovery")
	env.OraclePassed("model after restart")
	env.RecordID("manifestGeneration", "2")
	env.RecordID("manifestGeneration", "3")
	env.RecordOperation(41)
	if err := env.RecordModel(map[string][]string{"candidates": {"a", "b"}}); err != nil {
		t.Fatal(err)
	}
	p := env.Progress()
	if p.Phase != "recovery" || p.LastPassedOracle != "model after restart" {
		t.Fatalf("progress %+v", p)
	}
	if p.IDs["manifestGeneration"] != "3" || p.OperationIndex == nil || *p.OperationIndex != 41 {
		t.Fatalf("progress %+v", p)
	}
	if string(p.Model) != `{"candidates":["a","b"]}` {
		t.Fatalf("model %s", p.Model)
	}
	p.IDs["x"] = "y"
	if _, ok := env.Progress().IDs["x"]; ok {
		t.Fatal("Progress shares its map")
	}
	if err := env.RecordModel(func() {}); err == nil {
		t.Fatal("unencodable model accepted")
	}
}

func TestFailure(t *testing.T) {
	err := Fail("oracle", "key %q: got %d bytes", "k", 3)
	var f *Failure
	if !errors.As(err, &f) || f.Phase != "oracle" || f.Diagnostic != `key "k": got 3 bytes` {
		t.Fatalf("got %#v", err)
	}
}
