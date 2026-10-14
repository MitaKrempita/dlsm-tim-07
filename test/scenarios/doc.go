// Package scenarios is the registry of the 33 Checkpoint 1 acceptance
// scenarios (spec §29) that cmd/dlsm-tests lists and runs.
//
// Owner: Fića (registry, Scenario, Env, parameters). Each scenario body
// belongs to the owner of its test in CLAUDE.md §4.
//
// Where an owner adds a scenario: one file per spec category, in spec
// order, each returning its slice of Scenario values:
//
//	api.go  §29.1  CP1-API-001…005
//	wal.go  §29.2  CP1-WAL-001…008
//	fls.go  §29.3  CP1-FLS-001…007
//	sst.go  §29.4  CP1-SST-001…006
//	cmp.go  §29.5  CP1-CMP-001…005
//	mdl.go  §29.6  CP1-MDL-001…002
//
// To implement a scenario, replace its Run (NotImplemented) with a
// function of the same category file, or of a new file next to it, and
// declare in Params every input the staff may vary for it (spec §30 and
// the "Varijacije nastavnog osoblja" row of the scenario), with its
// default (CLAUDE.md §10-K11). The ID list itself never changes: the test
// in this package compares it with the "#### `CP1-…`" headings of
// docs/spec/Checkpoint_1.md.
//
// A scenario observes the production binary only through test/harness
// (spec File 01 §25.1, CLAUDE.md §10-K15) and never imports the storage
// engine. The runner owns the harness.Case: it creates it, passes it in
// Env, and always runs its Cleanup and writes the trace, after success,
// failure, panic and timeout alike.
package scenarios
