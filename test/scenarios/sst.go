// Owner of the registry entries: Fića. Owner of the scenarios: Dimi,
// CLAUDE.md §4.
//
// sst.go lists spec §29.4; the bodies and parameters are in sst_cases.go.

package scenarios

func sstScenarios() []Scenario {
	return []Scenario{
		{ID: "CP1-SST-001", Title: "čitanje prvog, srednjeg, poslednjeg i odsutnih ključeva", Owner: "Dimi", Params: sst001Params, Run: runSST001},
		{ID: "CP1-SST-002", Title: "lažno negativni i lažno pozitivni rezultati Bloom filtera", Owner: "Dimi", Params: sst002Params, Run: runSST002},
		{ID: "CP1-SST-003", Title: "ograničena pretraga retkim indeksom u velikoj tabeli", Owner: "Dimi", Params: sst003Params, Run: runSST003},
		{ID: "CP1-SST-004", Title: "pozicioniranje opsega blizu kraja velike tabele", Owner: "Dimi", Params: sst004Params, Run: runSST004},
		{ID: "CP1-SST-005", Title: "spajanje aktivne i nepromenljive MemTable i više SSTable", Owner: "Dimi", Params: sst005Params, Run: runSST005},
		{ID: "CP1-SST-006", Title: "oštećenje objavljenih metapodataka skladišta ili referencirane SSTable", Owner: "Dimi", Params: sst006Params, Run: runSST006},
	}
}
