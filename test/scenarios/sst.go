// Owner of the registry entries: Fića. Owner of the scenarios: Dimi,
// CLAUDE.md §4.
//
// sst.go lists spec §29.4. Replace NotImplemented with the scenario body
// and declare its parameters (spec §30) here.

package scenarios

func sstScenarios() []Scenario {
	return []Scenario{
		{ID: "CP1-SST-001", Title: "čitanje prvog, srednjeg, poslednjeg i odsutnih ključeva", Owner: "Dimi", Run: NotImplemented},
		{ID: "CP1-SST-002", Title: "lažno negativni i lažno pozitivni rezultati Bloom filtera", Owner: "Dimi", Run: NotImplemented},
		{ID: "CP1-SST-003", Title: "ograničena pretraga retkim indeksom u velikoj tabeli", Owner: "Dimi", Run: NotImplemented},
		{ID: "CP1-SST-004", Title: "pozicioniranje opsega blizu kraja velike tabele", Owner: "Dimi", Run: NotImplemented},
		{ID: "CP1-SST-005", Title: "spajanje aktivne i nepromenljive MemTable i više SSTable", Owner: "Dimi", Run: NotImplemented},
		{ID: "CP1-SST-006", Title: "oštećenje objavljenih metapodataka skladišta ili referencirane SSTable", Owner: "Dimi", Run: NotImplemented},
	}
}
