// Package failpoint implements the deterministic failpoint registry, its
// actions and the catalog of the 21 CP1 and 17 CP2 failpoints (CP1 §26,
// CP2 §29, File 01 §21).
//
// Owner: Fića.
//
// A failpoint is a named hook in the production flow. A test arms it with
// a token-addressed rule (Put), the hook's owner calls Hit at the boundary
// the name describes, and the registry decides whether that arrival
// triggers the rule's action: PAUSE blocks only that operation, CRASH
// exits the process, IO_ERROR makes the guarded storage call fail through
// the same branch as a real failure (fsio), RETURN_ERROR interrupts routing
// or scan with INTERNAL_ERROR. Without TEST_MODE, or without
// any armed rule, Hit has no effect and takes no lock.
//
// wal.after-record-prefix needs a byte count, which Hit cannot return.
// The WAL writer therefore asks RecordPrefix once per frame; see
// prefix.go and DESIGN.md.
//
// HTTP routes live in internal/httpapi. This package only provides the
// registry methods, the JSON types and validation errors that map to
// 400 INVALID_REQUEST.
package failpoint
