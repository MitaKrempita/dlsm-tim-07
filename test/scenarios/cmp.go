// Owner of the registry entries: Fića. Owner of the scenarios: Mita,
// CLAUDE.md §4.
//
// cmp.go lists spec §29.5. Replace NotImplemented with the scenario body
// and declare its parameters (spec §30) here.

package scenarios

func cmpScenarios() []Scenario {
	return []Scenario{
		{ID: "CP1-CMP-001", Title: "sažimanje preklopljenih verzija", Owner: "Mita", Params: maintenanceParams, Run: runCMP001},
		{ID: "CP1-CMP-002", Title: "zadržavanje tombstone zapisa tokom compaction-a", Owner: "Mita", Params: maintenanceParams, Run: runCMP002},
		{ID: "CP1-CMP-003", Title: "pad posle finalizacije izlaza, pre manifesta", Owner: "Mita", Params: maintenanceParams, Run: runCMP003},
		{ID: "CP1-CMP-004", Title: "pad posle manifesta, pre brisanja ulaza", Owner: "Mita", Params: maintenanceParams, Run: runCMP004},
		{ID: "CP1-CMP-005", Title: "trka flush-a i izbora ulaza za compaction", Owner: "Mita", Params: maintenanceParams, Run: runCMP005},
	}
}
