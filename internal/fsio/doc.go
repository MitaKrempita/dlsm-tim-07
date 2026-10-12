// Package fsio wraps every durable file operation (write, sync, rename, truncate, remove) and is the single place where IO_ERROR failpoints are injected.
//
// Owner: Paja.
package fsio
