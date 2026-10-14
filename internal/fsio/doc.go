// Package fsio wraps every durable file operation (create, write, sync,
// rename, truncate, remove) and is the single place where IO_ERROR
// failpoints are injected. The exceptions (opening LOCK at every start,
// creating the data directories at first initialization) are listed in
// fsio.go and DESIGN.md.
//
// Owner: Paja.
package fsio
