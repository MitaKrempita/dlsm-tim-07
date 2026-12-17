// Package sstable implements the SSTable builder, reader, sparse index, Bloom filter, and iterator.
//
// Two format versions exist (FORMAT.md, "SSTable" and "Identitet operacije
// u SSTable zapisu"): version 1, the CP1 table a standalone engine writes
// and reads, and version 2, whose every record carries the replication
// identity (record.Replication), for the engine of a partition replica.
// Format (Standalone, Replicated) selects the one version a caller writes
// and reads; the package-level functions are Standalone's.
//
// Owner: Dimi.
package sstable
