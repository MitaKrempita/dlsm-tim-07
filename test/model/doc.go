// Package model is the reference model used by scenario oracles. It must
// not import production record resolution, merge, WAL, MemTable, SSTable,
// or compaction code (spec §28.3, §29.6): not internal/record, engine,
// wal, memtable, sstable, or manifest.
//
// Owner: Boki.
package model
