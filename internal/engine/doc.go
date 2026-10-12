// Package engine implements the local LSM engine: mutation, read, scan, rotation, flush, compaction, and recovery.
//
// Owner: Boki (engine, state, init, recover), Paja (mutate, rotate), Dimi (read, scan), Mita (flush, compact).
package engine
