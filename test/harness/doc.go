// Package harness is the test infrastructure every CP1 scenario runs on: it
// starts the production dlsm binary as a child process, talks to it over
// HTTP, waits for observable states with bounded polling, edits and clones
// stopped data directories, and records an operation trace per scenario.
//
// Owner: Fića.
//
// The pieces are kept apart on purpose (docs/tim/fica.md, item 6):
//
//   - Runtime (runtime.go) is the one interface for start, crash and
//     restart of an instance. ChildProcess (process.go) implements it for
//     the student-tests image (spec File 01 §25.2, organization 2); a
//     dbctl-driven Compose implementation can be added for draft CP2 §31.2
//     without touching the client, the waits or the report.
//   - Client (client.go, admin.go) sends every scenario request and checks
//     each public response envelope (spec §29, "Zajednička pravila").
//   - Waits (wait.go) poll a documented condition until a deadline; a fixed
//     sleep is never evidence (spec File 01 §21.1, §25.5).
//   - Case (case.go), files.go and trace.go own the per-scenario directories,
//     offline byte edits and the trace written to
//     <artifacts>/<case id>/trace.json (spec File 01 §25.3).
//
// Nothing here imports the storage engine: a scenario observes the
// production binary only through its HTTP ports, its exit status and the
// files it leaves on disk (spec File 01 §25.1, CLAUDE.md §10-K15).
package harness
