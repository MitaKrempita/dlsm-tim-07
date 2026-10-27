// Owner of the registry entries: Fića. Owners of the scenarios: Mita
// (FLS-001…006) and Paja (FLS-007), CLAUDE.md §4.
//
// fls.go lists spec §29.3. Replace NotImplemented with the scenario body
// and declare its parameters (spec §30) here.

package scenarios

func flsScenarios() []Scenario {
	return []Scenario{
		{ID: "CP1-FLS-001", Title: "ručni flush, no-op flush i restart", Owner: "Mita", Params: maintenanceParams, Run: runFLS001},
		{ID: "CP1-FLS-002", Title: "pad pre force-a ili konačnog preimenovanja SSTable", Owner: "Mita", Params: maintenanceParams, Run: runFLS002},
		{ID: "CP1-FLS-003", Title: "pad posle finalizacije SSTable, pre manifesta", Owner: "Mita", Params: maintenanceParams, Run: runFLS003},
		{ID: "CP1-FLS-004", Title: "pad posle objavljivanja manifesta, pre brisanja WAL-a", Owner: "Mita", Params: maintenanceParams, Run: runFLS004},
		{ID: "CP1-FLS-005", Title: "I/O greška pre preimenovanja manifesta", Owner: "Mita", Params: maintenanceParams, Run: runFLS005},
		{ID: "CP1-FLS-006", Title: "otkaz posle preimenovanja manifesta, pre sinhronizacije direktorijuma", Owner: "Mita", Params: maintenanceParams, Run: runFLS006},
		{ID: "CP1-FLS-007", Title: "vidljiv backpressure dok je flush pauziran", Owner: "Paja", Params: fls007Params, Run: runFLS007},
	}
}
