package main

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"dlsm/test/scenarios"
)

func TestClusterListAndSelection(t *testing.T) {
	opts := testOptions(t)
	code, out, errOut := runT(t, scenarios.All(), opts, "checkpoint-2", "--list")
	if code != 0 {
		t.Fatal(errOut)
	}
	var want []string
	for _, group := range []struct {
		name  string
		count int
	}{{"META", 4}, {"RTE", 6}, {"REP", 10}, {"SCN", 6}, {"OBS", 2}, {"MDL", 2}} {
		for i := 1; i <= group.count; i++ {
			want = append(want, fmt.Sprintf("CP2-%s-%03d", group.name, i))
		}
	}
	if !slices.Equal(strings.Fields(out), want) {
		t.Fatalf("unexpected list: %s", out)
	}
	opts.WorkRoot = filepath.Join(t.TempDir(), "no-volume")
	code, _, _ = runT(t, scenarios.All(), opts, "checkpoint-2", "--seed", "23", "--case", "CP2-REP-004")
	report := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-2-23.json"))
	if code != 1 || report.Suite != "checkpoint-2" || report.Summary.Failed != 1 || len(report.Cases) != 1 {
		t.Fatalf("selection: %+v", report)
	}
	c := report.Cases[0]
	if c.ID != "CP2-REP-004" || c.Cluster == nil || c.Phase != PhaseSetup || c.Configuration.Reproduce != "./dbctl test checkpoint-2 --case CP2-REP-004 --seed 23" {
		t.Fatalf("case: %+v", c)
	}
}

func TestClusterNoRuntimeFailsBeforeWriting(t *testing.T) {
	t.Setenv("DLSM_TESTS_CLUSTER_CASE", "")
	opts := testOptions(t)
	code, _, diagnostic := runT(t, scenarios.All(), opts, "checkpoint-2", "--seed", "42", "--case", "CP2-RTE-005", "--case", "CP2-RTE-005", "--param", "authority-error=STALE_EPOCH")
	report := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-2-42.json"))
	if code != 1 || len(report.Cases) != 1 || report.Summary.Failed != 1 {
		t.Fatalf("%d %s %+v", code, diagnostic, report)
	}
	result := report.Cases[0]
	if result.Phase != PhaseSetup || !strings.Contains(result.Diagnostic, "isolated Compose") || result.Parameters["authority-error"] != "STALE_EPOCH" ||
		len(result.ArtifactPaths) == 0 || !fileExists(result.ArtifactPaths[0]) {
		t.Fatalf("%+v", result)
	}
}

func TestClusterEvidenceSnapshot(t *testing.T) {
	env := scenarios.NewEnv(nil, 42, scenarios.Params{})
	input := scenarios.ClusterEvidence{Partitions: []uint32{0}, Indices: []scenarios.ReplicaIndices{{Applied: 2}},
		CounterDeltas: map[string]map[string]int64{"storage-1": {"routesLocal": 1}},
		OperationIDs:  []string{"p0-e1-s2"}, Coverage: map[string]int{"PUT": 2}, ResetEpochs: map[string]int64{"storage-1": 3}}
	env.RecordCluster(input)
	for _, mutate := range []*scenarios.ClusterEvidence{&input, env.Progress().Cluster} {
		mutate.Partitions[0] = 1
		mutate.Indices[0].Applied = 30
		mutate.CounterDeltas["storage-1"]["routesLocal"] = 42
		mutate.OperationIDs[0] = "wrong"
		mutate.Coverage["PUT"] = 12
		mutate.ResetEpochs["storage-1"] = 99
	}
	got := env.Progress().Cluster
	if got.Partitions[0] != 0 || got.Indices[0].Applied != 2 || got.CounterDeltas["storage-1"]["routesLocal"] != 1 ||
		got.OperationIDs[0] != "p0-e1-s2" || got.Coverage["PUT"] != 2 || got.ResetEpochs["storage-1"] != 3 {
		t.Fatalf("aliased evidence: %+v", got)
	}
}

func TestClusterCampaignReportsMissingEvidence(t *testing.T) {
	t.Setenv("DLSM_TESTS_CLUSTER_CASE", "")
	opts := testOptions(t)
	code, _, _ := runT(t, scenarios.All(), opts, "checkpoint-2", "--seed", "12345", "--case", "CP2-MDL-002")
	report := readReport(t, filepath.Join(opts.ReportsDir, "checkpoint-2-12345.json"))
	c := report.Cases[0]
	if code != 1 || c.Status != "FAILED" || c.Phase != PhaseSetup || c.BudgetMs != 480000 || len(c.Cluster.Coverage) != 27 {
		t.Fatalf("%+v", c)
	}
	for check, count := range c.Cluster.Coverage {
		if count != 0 {
			t.Fatalf("unobserved proof counted for %s", check)
		}
	}
}
