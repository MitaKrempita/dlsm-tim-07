// Owner of the registry entries: Fića. Owners of the scenarios: Boki
// (API-001, 002, 004, 005) and Dimi (API-003), CLAUDE.md §4.
//
// api.go lists spec §29.1. Replace NotImplemented with the scenario body
// and declare its parameters (spec §30) here.

package scenarios

func apiScenarios() []Scenario {
	return []Scenario{
		{ID: "CP1-API-001", Title: "upis, čitanje, prepisivanje i prazna vrednost", Owner: "Boki", Params: api001Params, Run: runAPI001},
		{ID: "CP1-API-002", Title: "brisanje postojećih i nepostojećih ključeva", Owner: "Boki", Params: api002Params, Run: runAPI002},
		{ID: "CP1-API-003", Title: "ograničeno uređeno skeniranje", Owner: "Dimi", Params: api003Params, Run: runAPI003},
		{ID: "CP1-API-004", Title: "konkurentne mutacije istog ključa", Owner: "Boki", Params: api004Params, Run: runAPI004},
		{ID: "CP1-API-005", Title: "skeniranje konkurentno sa mutacijama", Owner: "Boki", Params: api005Params, Run: runAPI005},
	}
}
