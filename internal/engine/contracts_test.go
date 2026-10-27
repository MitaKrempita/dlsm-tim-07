// Owner: Boki.
//
// contracts_test.go checks at compile time that a type outside the engine,
// using only record and standard types, can satisfy engine.Table, and that
// the real *sstable.Table does (tableio.go repeats the latter in
// production code).

package engine_test

import (
	"dlsm/internal/engine"
	"dlsm/internal/record"
	"dlsm/internal/sstable"
)

var _ engine.Table = (*sstable.Table)(nil)

type outsideTable struct{}

func (outsideTable) TableID() int64                                  { return 0 }
func (outsideTable) File() string                                    { return "" }
func (outsideTable) MinKey() []byte                                  { return nil }
func (outsideTable) MaxKey() []byte                                  { return nil }
func (outsideTable) MinSequence() int64                              { return 0 }
func (outsideTable) MaxSequence() int64                              { return 0 }
func (outsideTable) EntryCount() int64                               { return 0 }
func (outsideTable) SizeBytes() int64                                { return 0 }
func (outsideTable) Get([]byte) (record.Record, bool, error)         { return record.Record{}, false, nil }
func (outsideTable) Scan(start, end []byte) (record.Iterator, error) { return nil, nil }
func (outsideTable) All() (record.Iterator, error)                   { return nil, nil }
func (outsideTable) Close() error                                    { return nil }

var _ engine.Table = outsideTable{}
