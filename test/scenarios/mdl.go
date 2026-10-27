// Owner of the registry entries: Fića. Owners of the scenarios: Boki
// (MDL-001) and Fića (MDL-002), CLAUDE.md §4.
//
// mdl.go lists spec §29.6. Both campaigns may use the budget of the whole
// CP1 suite (spec File 01 §26.1, CLAUDE.md §10-K14). Their defaults are
// the spec minimums; a smaller value is the short repetition for the
// defense and does not replace the submitted full campaign.

package scenarios

func mdlScenarios() []Scenario {
	return []Scenario{
		{
			ID: "CP1-MDL-001", Title: "test modela mašine stanja sa zadatim seed-om", Owner: "Boki",
			Budget: CampaignBudget,
			Params: mdl001Params, // mdl001.go
			Run:    runMDL001,
		},
		{
			ID: "CP1-MDL-002", Title: "kampanja padova/failpoint-a sa zadatim seed-om", Owner: "Fića",
			Budget: CampaignBudget,
			Params: mdlParams, // mdl002.go
			Run:    runMDL002,
		},
	}
}
