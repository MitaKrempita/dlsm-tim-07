package cp2

import (
	"time"

	"dlsm/test/scenarios"
)

const SuiteBudget = 8 * time.Minute

// All follows CP2 §32. An unimplemented mandatory case fails explicitly.
func All() []scenarios.Scenario {
	return []scenarios.Scenario{
		{ID: "CP2-META-001", Title: "Tačan početni bootstrap i mapa", Owner: "Mita", Run: scenarios.NotImplemented},
		{ID: "CP2-META-002", Title: "Linearizabilno čitanje preko lidera i follower-a", Owner: "Mita", Run: scenarios.NotImplemented},
		{ID: "CP2-META-003", Title: "Idempotentnost bootstrap-a i odbijanje nepodudaranja", Owner: "Mita", Run: scenarios.NotImplemented},
		{ID: "CP2-META-004", Title: "Uredno ponovno pokretanje metadata grupe", Owner: "Mita", Run: scenarios.NotImplemented},
		{ID: "CP2-RTE-001", Title: "Vektori za hash i raspoređivanje", Owner: "Mita", Run: scenarios.NotImplemented},
		{ID: "CP2-RTE-002", Title: "PUT preko svakog ulaznog čvora", Owner: "Fića", Run: isolated(runRTE002)},
		{ID: "CP2-RTE-003", Title: "GET i DELETE preko čvorova koji nisu primarna replika", Owner: "Fića", Run: isolated(runRTE003)},
		{ID: "CP2-RTE-004", Title: "Odbijanje nevalidnih ili zastarelih omotača nadležnosti", Owner: "Fića", Run: isolated(runRTE004)},
		{ID: "CP2-RTE-005", Title: "Ograničeno prosleđivanje i sprečavanje petlji", Owner: "Fića", Run: isolated(runRTE005), Params: []scenarios.ParamSpec{
			{Name: "authority-error", Kind: scenarios.StringParam, Default: "NOT_PRIMARY", Choices: []string{"NOT_PRIMARY", "STALE_EPOCH"}},
			{Name: "timeout-ms", Kind: scenarios.IntParam, Default: "5000", Min: 100, Max: 10000},
		}},
		{ID: "CP2-RTE-006", Title: "Dodeljeni engine-i particija i spremnost", Owner: "Mita", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-001", Title: "Jedan PUT kroz ceo protokol", Owner: "Boki", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-002", Title: "Istorija prepisivanja i brisanja", Owner: "Boki", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-003", Title: "Zakasnela treća replika i nedostupan kvorum", Owner: "Boki", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-004", Title: "Nevidljivost pripremljenog stanja i barijera čitanja potvrđenog stanja", Owner: "Boki", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-005", Title: "Duplirana isporuka PREPARE i COMMIT poruka", Owner: "Paja", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-006", Title: "Konfliktni duplikat operacije", Owner: "Paja", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-007", Title: "Konkurentne mutacije u jednoj particiji", Owner: "Boki", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-008", Title: "Pauzirana particija ne blokira drugu", Owner: "Boki", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-009", Title: "Uredno ponovno pokretanje posle potpune konvergencije", Owner: "Paja", Run: scenarios.NotImplemented},
		{ID: "CP2-REP-010", Title: "Idempotentna lokalna primena potvrđene operacije", Owner: "Paja", Run: scenarios.NotImplemented},
		{ID: "CP2-SCN-001", Title: "Slanje na svih 16 particija i globalno spajanje", Owner: "Dimi", Run: isolated(runSCN001), Params: []scenarios.ParamSpec{
			{Name: "entry", Kind: scenarios.IntParam, Default: "1", Min: 0, Max: 4},
			{Name: "keys-per-partition", Kind: scenarios.IntParam, Default: "3", Min: 3, Max: 10},
			{Name: "empty-partition", Kind: scenarios.IntParam, Default: "16", Min: 0, Max: 16},
			{Name: "delays", Kind: scenarios.IntParam, Default: "2", Min: 1, Max: 4},
		}},
		{ID: "CP2-SCN-002", Title: "Globalna primena limita posle spajanja", Owner: "Dimi", Run: isolated(runSCN002), Params: []scenarios.ParamSpec{
			{Name: "entry", Kind: scenarios.IntParam, Default: "2", Min: 0, Max: 4},
			{Name: "limit", Kind: scenarios.IntParam, Default: "7", Min: 1, Max: 1000},
			{Name: "small-group", Kind: scenarios.IntParam, Default: "4", Min: 1, Max: 12},
		}},
		{ID: "CP2-SCN-003", Title: "Verzije, tombstone zapisi i prazne vrednosti", Owner: "Dimi", Run: isolated(runSCN003), Params: []scenarios.ParamSpec{
			{Name: "entry", Kind: scenarios.IntParam, Default: "3", Min: 0, Max: 4},
			{Name: "partitions", Kind: scenarios.IntParam, Default: "8", Min: 8, Max: 16},
		}},
		{ID: "CP2-SCN-004", Title: "Ekvivalentan scan preko svakog ulaznog čvora", Owner: "Dimi", Run: isolated(runSCN004), Params: []scenarios.ParamSpec{
			{Name: "keys-per-partition", Kind: scenarios.IntParam, Default: "3", Min: 1, Max: 10},
			{Name: "delays", Kind: scenarios.IntParam, Default: "3", Min: 0, Max: 12},
		}},
		{ID: "CP2-SCN-005", Title: "Neuspeh celog skeniranja pri nedostajućem ili nevalidnom podrezultatu", Owner: "Dimi", Run: isolated(runSCN005), Params: []scenarios.ParamSpec{
			{Name: "entry", Kind: scenarios.IntParam, Default: "4", Min: 0, Max: 4},
			{Name: "timeout-ms", Kind: scenarios.IntParam, Default: "1000", Min: 1000, Max: 10000},
		}},
		{ID: "CP2-SCN-006", Title: "Kontrolisane konkurentne mutacije i lokalni snapshot-i", Owner: "Dimi", Run: isolated(runSCN006), Params: []scenarios.ParamSpec{
			{Name: "entry", Kind: scenarios.IntParam, Default: "0", Min: 0, Max: 4},
			{Name: "hold-ms", Kind: scenarios.IntParam, Default: "20000", Min: 5000, Max: 60000},
		}},
		{ID: "CP2-OBS-001", Title: "Status, brojači i trag se slažu", Owner: "Fića", Run: isolated(runOBS001)},
		{ID: "CP2-OBS-002", Title: "Klasifikacije offline inspektora replikacije", Owner: "Paja", Run: scenarios.NotImplemented},
		{ID: "CP2-MDL-001", Title: "Distribuirani model mašine stanja sa zadatim seed-om", Owner: "Boki", Budget: SuiteBudget, Run: scenarios.NotImplemented},
		{ID: "CP2-MDL-002", Title: "Kampanja kontrolisanih poremećaja protokola ispravnog klastera sa zadatim seed-om", Owner: "Fića", Budget: SuiteBudget, RequiredCoverage: campaignRequirements(), Run: isolated(runMDL002, campaignRequirements()...), Params: []scenarios.ParamSpec{
			{Name: "operations", Kind: scenarios.IntParam, Default: "1000", Min: 1000, Max: 1000000},
			{Name: "pause-record", Kind: scenarios.StringParam, Default: "PREPARE", Choices: []string{"PREPARE", "COMMIT", "APPLIED"}},
			{Name: "backup-offset", Kind: scenarios.IntParam, Default: "1", Min: 1, Max: 2},
			{Name: "io-record", Kind: scenarios.StringParam, Default: "PREPARE", Choices: []string{"PREPARE", "COMMIT", "APPLIED"}},
			{Name: "cycles", Kind: scenarios.IntParam, Default: "100", Min: 100, Max: 1000000},
		}},
	}
}
