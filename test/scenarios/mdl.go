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
			// Proposal, awaiting Boki's agreement (DESIGN.md).
			Params: []ParamSpec{
				{Name: "operations", Kind: IntParam, Default: "10000", Min: 1, Max: 1_000_000,
					Help: "broj sekvencijalnih klijentskih operacija (§29.6 MDL-001: najmanje 10 000; §30 broj operacija)"},
			},
			Run: NotImplemented,
		},
		{
			ID: "CP1-MDL-002", Title: "kampanja padova/failpoint-a sa zadatim seed-om", Owner: "Fića",
			Budget: CampaignBudget,
			Params: []ParamSpec{
				{Name: "cycles", Kind: IntParam, Default: "50", Min: 1, Max: 10_000,
					Help: "broj ciklusa pada i restarta (§29.6 MDL-002: najmanje 50; §30 broj ciklusa)"},
			},
			Run: NotImplemented,
		},
	}
}
