// Package model is the reference model used by scenario oracles (spec
// §28.3, §29.6 CP1-MDL-001): an ordered map from key to value bytes.
//
// It must not import production record resolution, key comparison, merge,
// WAL, MemTable, SSTable, or compaction code: it depends, directly or
// transitively, on none of dlsm/internal/{record,engine,wal,sstable,
// manifest,memtable} (CLAUDE.md §0.9). Only a shared Base64 helper would
// be allowed. Two tests check this: deps_test.go asks go list -deps for
// the transitive graph, and model_test.go rejects any direct import under
// dlsm/internal/.
//
// Rules the model keeps (spec §28.3):
//   - PUT stores a defensive copy; an empty value stays present;
//   - DELETE removes the key, also when it is absent (the engine keeps a
//     tombstone, the model does not);
//   - GET reports presence as v, ok := m[k], never as v == nil
//     (append([]byte(nil), empty...) is nil; CLAUDE.md §10-B15);
//   - SCAN is [start,end) in unsigned byte order, compared here with
//     bytes.Compare, and the limit counts live keys only;
//   - flush, compaction, restart and counter reset do not touch the model.
//
// Unit tests cover the empty value, DELETE of a missing key, the
// [start,end) bounds, the limit after filtering, and that the digest
// depends only on the state.
//
// Owner: Boki.
package model
