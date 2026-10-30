// Owner: Fića.
//
// stats.go holds the counters of spec §24 and their reset boundary
// (§24.1). A *Counters is a value of one engine instance: cmd/dlsm creates
// it and hands the pointer to the engine and to the admin API, so each
// engine (in CP2 one per partition replica) has its own counters and its
// own resetEpoch. There is no package-level counter state (CLAUDE.md §1).
//
// Each counter is an atomic.Int64 (CLAUDE.md §10-H8). Increments take the
// read side of mu, Snapshot and Reset take the write side. That makes a
// reset one atomic boundary: every increment lands entirely in the epoch
// that Reset ends or entirely in the next one, and a snapshot never sees
// half of a multi-counter increment such as BlockRead. mu is never held
// across I/O or a failpoint hook, so a PAUSE elsewhere cannot block the
// status endpoint through it (CLAUDE.md §10-H3).
//
// Counters only count; the owner of each boundary (WAL, SSTable reader,
// flush, compaction, recovery) calls Inc or Add at the exact point §24
// names. Failpoint activation counts live in the failpoint registry and
// are not touched by Reset (§24.1).

package stats

import (
	"sync"
	"sync/atomic"
)

// Counter names one counter of spec §24.
type Counter int

// The counters of spec §24, in the order the spec lists them. String
// returns the JSON name.
const (
	WALAppendAttempts      Counter = iota // before the first write of one mutation frame
	WALAppendsCompleted                   // every frame byte accepted, before the force
	WALForceAttempts                      // immediately before one WAL force
	WALForcesSucceeded                    // after that force returns success
	WALBytesWritten                       // bytes each WAL write returned, also on a failed partial write
	FlushAttempts                         // an immutable generation starts a flush attempt
	FlushPublications                     // its manifest and view are published
	CompactionAttempts                    // a selected set of >= 2 inputs starts building the output
	CompactionPublications                // its replacement view is published
	SSTableDataBlocksRead                 // one per data block loaded from a file (use BlockRead)
	SSTableDataBytesRead                  // physical bytes of that framed block (use BlockRead)
	BloomNegativeSkips                    // a consulted filter says definitely absent
	BloomPositiveProbes                   // a consulted filter says maybe present
	RangeScanBlocksRead                   // a block loaded for SCAN, also in SSTableDataBlocksRead
	OrphanFilesRemoved                    // an orphan file actually removed
	TemporaryFilesRemoved                 // a temporary file actually removed
	WALRecordsReplayed                    // a valid record actually reapplied
	WALTornTailsTruncated                 // a torn WAL tail actually truncated

	numCounters
)

var counterNames = [numCounters]string{
	WALAppendAttempts:      "walAppendAttempts",
	WALAppendsCompleted:    "walAppendsCompleted",
	WALForceAttempts:       "walForceAttempts",
	WALForcesSucceeded:     "walForcesSucceeded",
	WALBytesWritten:        "walBytesWritten",
	FlushAttempts:          "flushAttempts",
	FlushPublications:      "flushPublications",
	CompactionAttempts:     "compactionAttempts",
	CompactionPublications: "compactionPublications",
	SSTableDataBlocksRead:  "sstableDataBlocksRead",
	SSTableDataBytesRead:   "sstableDataBytesRead",
	BloomNegativeSkips:     "bloomNegativeSkips",
	BloomPositiveProbes:    "bloomPositiveProbes",
	RangeScanBlocksRead:    "rangeScanBlocksRead",
	OrphanFilesRemoved:     "orphanFilesRemoved",
	TemporaryFilesRemoved:  "temporaryFilesRemoved",
	WALRecordsReplayed:     "walRecordsReplayed",
	WALTornTailsTruncated:  "walTornTailsTruncated",
}

// String returns the counter's JSON name from spec §24, for logs.
func (k Counter) String() string {
	if k < 0 || k >= numCounters {
		return "unknownCounter"
	}
	return counterNames[k]
}

// Counters is the counter set of one engine instance. The zero value is
// ready to use; it must not be copied after first use (pass the pointer).
type Counters struct {
	// mu: RLock around increments, Lock around Snapshot and Reset.
	mu         sync.RWMutex
	resetEpoch int64 // written and read only under mu.Lock
	v          [numCounters]atomic.Int64
}

// New returns a counter set with every counter 0 and resetEpoch 0.
func New() *Counters {
	return &Counters{}
}

// Inc adds one event to counter k.
func (c *Counters) Inc(k Counter) {
	c.Add(k, 1)
}

// Add adds n events (or bytes) to counter k. n <= 0 adds nothing: §24
// counts only positive byte counts, so a write that accepted no bytes
// leaves walBytesWritten unchanged, and counters never go down.
func (c *Counters) Add(k Counter, n int64) {
	if n <= 0 {
		return
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	c.v[k].Add(n)
}

// BlockRead counts one data block loaded from an SSTable: one
// sstableDataBlocksRead, n sstableDataBytesRead and, when the read is for
// SCAN, one rangeScanBlocksRead (§24: it is included in
// sstableDataBlocksRead). All three change at one boundary, so a snapshot
// never shows rangeScanBlocksRead above sstableDataBlocksRead.
func (c *Counters) BlockRead(n int64, scan bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	c.v[SSTableDataBlocksRead].Add(1)
	if n > 0 {
		c.v[SSTableDataBytesRead].Add(n)
	}
	if scan {
		c.v[RangeScanBlocksRead].Add(1)
	}
}

// Snapshot returns every counter and resetEpoch from one instant: no
// increment and no reset is half visible in it.
func (c *Counters) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshotLocked()
}

// SnapshotWith calls read while no increment and no reset can happen, and
// returns the counters of that instant. The status handler loads the
// engine's published status in read, so the status and its stats come
// from one instant (§24: one internally consistent snapshot). read must
// not take long, do I/O, reach a failpoint hook or touch c (CLAUDE.md
// §10-H3); loading an atomically published snapshot is what it is for.
func (c *Counters) SnapshotWith(read func()) Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	read()
	return c.snapshotLocked()
}

// Reset is the single atomic boundary of §24.1: it sets every counter to
// 0 and increments resetEpoch. It returns the new resetEpoch and the
// final values of the epoch it ended. It does not touch failpoint
// activation counts, file IDs, the manifest generation, the mutation
// sequence or the data (§24.1); none of them live here.
func (c *Counters) Reset() (newEpoch int64, ended Snapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ended = c.snapshotLocked()
	for k := range c.v {
		c.v[k].Store(0)
	}
	c.resetEpoch++
	return c.resetEpoch, ended
}

// snapshotLocked reads the counters; the caller holds mu.Lock.
func (c *Counters) snapshotLocked() Snapshot {
	return Snapshot{
		ResetEpoch:             c.resetEpoch,
		WALAppendAttempts:      c.v[WALAppendAttempts].Load(),
		WALAppendsCompleted:    c.v[WALAppendsCompleted].Load(),
		WALForceAttempts:       c.v[WALForceAttempts].Load(),
		WALForcesSucceeded:     c.v[WALForcesSucceeded].Load(),
		WALBytesWritten:        c.v[WALBytesWritten].Load(),
		FlushAttempts:          c.v[FlushAttempts].Load(),
		FlushPublications:      c.v[FlushPublications].Load(),
		CompactionAttempts:     c.v[CompactionAttempts].Load(),
		CompactionPublications: c.v[CompactionPublications].Load(),
		SSTableDataBlocksRead:  c.v[SSTableDataBlocksRead].Load(),
		SSTableDataBytesRead:   c.v[SSTableDataBytesRead].Load(),
		BloomNegativeSkips:     c.v[BloomNegativeSkips].Load(),
		BloomPositiveProbes:    c.v[BloomPositiveProbes].Load(),
		RangeScanBlocksRead:    c.v[RangeScanBlocksRead].Load(),
		OrphanFilesRemoved:     c.v[OrphanFilesRemoved].Load(),
		TemporaryFilesRemoved:  c.v[TemporaryFilesRemoved].Load(),
		WALRecordsReplayed:     c.v[WALRecordsReplayed].Load(),
		WALTornTailsTruncated:  c.v[WALTornTailsTruncated].Load(),
	}
}

// Snapshot is the "stats" object of GET /admin/v1/storage/status (§24).
// Field order and JSON names follow the spec; no field is omitempty.
type Snapshot struct {
	ResetEpoch             int64 `json:"resetEpoch"`
	WALAppendAttempts      int64 `json:"walAppendAttempts"`
	WALAppendsCompleted    int64 `json:"walAppendsCompleted"`
	WALForceAttempts       int64 `json:"walForceAttempts"`
	WALForcesSucceeded     int64 `json:"walForcesSucceeded"`
	WALBytesWritten        int64 `json:"walBytesWritten"`
	FlushAttempts          int64 `json:"flushAttempts"`
	FlushPublications      int64 `json:"flushPublications"`
	CompactionAttempts     int64 `json:"compactionAttempts"`
	CompactionPublications int64 `json:"compactionPublications"`
	SSTableDataBlocksRead  int64 `json:"sstableDataBlocksRead"`
	SSTableDataBytesRead   int64 `json:"sstableDataBytesRead"`
	BloomNegativeSkips     int64 `json:"bloomNegativeSkips"`
	BloomPositiveProbes    int64 `json:"bloomPositiveProbes"`
	RangeScanBlocksRead    int64 `json:"rangeScanBlocksRead"`
	OrphanFilesRemoved     int64 `json:"orphanFilesRemoved"`
	TemporaryFilesRemoved  int64 `json:"temporaryFilesRemoved"`
	WALRecordsReplayed     int64 `json:"walRecordsReplayed"`
	WALTornTailsTruncated  int64 `json:"walTornTailsTruncated"`
}

// ResetResponse is the success body of POST
// /admin/v1/storage/stats/reset (§24.1). It is an admin response, so it
// carries no partitionId or epoch (CLAUDE.md §6).
type ResetResponse struct {
	ProtocolVersion int    `json:"protocolVersion"`
	Status          string `json:"status"`
	ResetEpoch      int64  `json:"resetEpoch"`
}

// NewResetResponse returns the §24.1 body for the epoch Reset returned.
func NewResetResponse(resetEpoch int64) ResetResponse {
	return ResetResponse{ProtocolVersion: 1, Status: "OK", ResetEpoch: resetEpoch}
}
