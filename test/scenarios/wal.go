// Owner of the registry entries: Fića. Owners of the scenarios: Paja
// (WAL-001…006) and Boki (WAL-007, WAL-008), CLAUDE.md §4.
//
// wal.go lists spec §29.2. Replace NotImplemented with the scenario body
// and declare its parameters (spec §30) here.

package scenarios

func walScenarios() []Scenario {
	return []Scenario{
		{ID: "CP1-WAL-001", Title: "prekid posle potvrđenih mutacija", Owner: "Paja", Params: wal001Params, Run: runWAL001},
		{ID: "CP1-WAL-002", Title: "nepotpun završni okvir na više mesta preseka", Owner: "Paja", Params: wal002Params, Run: runWAL002},
		{ID: "CP1-WAL-003", Title: "oštećenje kompletnog okvira", Owner: "Paja", Params: wal003Params, Run: runWAL003},
		{ID: "CP1-WAL-004", Title: "ubrizgane greške dopisivanja i force-a", Owner: "Paja", Params: wal004Params, Run: runWAL004},
		{ID: "CP1-WAL-005", Title: "pad posle force-a, pre objavljivanja u MemTable", Owner: "Paja", Params: wal005Params, Run: runWAL005},
		{ID: "CP1-WAL-006", Title: "pad posle kompletnog dopisivanja, pre force-a", Owner: "Paja", Params: wal006Params, Run: runWAL006},
		{ID: "CP1-WAL-007", Title: "replay više WAL segmenata redom", Owner: "Boki", Params: wal007Params, Run: runWAL007},
		{ID: "CP1-WAL-008", Title: "ponavljani padovi tokom oporavka", Owner: "Boki", Params: wal008Params, Run: runWAL008},
	}
}
