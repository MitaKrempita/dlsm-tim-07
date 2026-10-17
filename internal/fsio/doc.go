// Package fsio wraps every durable file operation (create, write, sync,
// mkdir, rename, truncate, remove) and is the single place where IO_ERROR
// failpoints are injected. The one exception, opening LOCK at every
// start, is described in fsio.go and DESIGN.md.
//
// Owner: Paja.
package fsio
