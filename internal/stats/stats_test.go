// Owner: Fića.

package stats

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

// specOrder is the "stats" object of spec §24, in the order the spec
// prints it, with resetEpoch first.
var specOrder = []string{
	"resetEpoch",
	"walAppendAttempts",
	"walAppendsCompleted",
	"walForceAttempts",
	"walForcesSucceeded",
	"walBytesWritten",
	"flushAttempts",
	"flushPublications",
	"compactionAttempts",
	"compactionPublications",
	"sstableDataBlocksRead",
	"sstableDataBytesRead",
	"bloomNegativeSkips",
	"bloomPositiveProbes",
	"rangeScanBlocksRead",
	"orphanFilesRemoved",
	"temporaryFilesRemoved",
	"walRecordsReplayed",
	"walTornTailsTruncated",
}

func TestSnapshotJSONMatchesSpec(t *testing.T) {
	c := New()
	b, err := json.Marshal(c.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	want.WriteByte('{')
	for i, name := range specOrder {
		if i > 0 {
			want.WriteByte(',')
		}
		want.WriteString(`"` + name + `":0`)
	}
	want.WriteByte('}')
	if string(b) != want.String() {
		t.Fatalf("snapshot JSON\n got %s\nwant %s", b, want.String())
	}
}

// TestEachCounterHasItsOwnField adds a distinct amount to every counter
// and checks that each one lands in the JSON field named by String.
func TestEachCounterHasItsOwnField(t *testing.T) {
	c := New()
	for k := Counter(0); k < numCounters; k++ {
		c.Add(k, int64(k)+1)
	}
	b, err := json.Marshal(c.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]int64
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(specOrder) {
		t.Fatalf("snapshot has %d fields, spec §24 has %d", len(got), len(specOrder))
	}
	for k := Counter(0); k < numCounters; k++ {
		if got[k.String()] != int64(k)+1 {
			t.Errorf("%s = %d, want %d", k, got[k.String()], int64(k)+1)
		}
	}
	if got["resetEpoch"] != 0 {
		t.Errorf("resetEpoch = %d, want 0", got["resetEpoch"])
	}
}

func TestAddIgnoresNonPositive(t *testing.T) {
	c := New()
	c.Add(WALBytesWritten, 0) // a failed write that accepted no bytes
	c.Add(WALBytesWritten, -5)
	if v := c.Snapshot().WALBytesWritten; v != 0 {
		t.Fatalf("walBytesWritten = %d, want 0", v)
	}
	c.Add(WALBytesWritten, 7)
	c.Inc(WALAppendAttempts)
	s := c.Snapshot()
	if s.WALBytesWritten != 7 || s.WALAppendAttempts != 1 {
		t.Fatalf("got walBytesWritten=%d walAppendAttempts=%d, want 7 and 1",
			s.WALBytesWritten, s.WALAppendAttempts)
	}
}

func TestBlockRead(t *testing.T) {
	c := New()
	c.BlockRead(4096, false) // GET
	c.BlockRead(5000, true)  // SCAN
	s := c.Snapshot()
	if s.SSTableDataBlocksRead != 2 || s.SSTableDataBytesRead != 9096 || s.RangeScanBlocksRead != 1 {
		t.Fatalf("got blocks=%d bytes=%d scanBlocks=%d, want 2, 9096, 1",
			s.SSTableDataBlocksRead, s.SSTableDataBytesRead, s.RangeScanBlocksRead)
	}
}

func TestResetZeroesAndBumpsEpochInOneSnapshot(t *testing.T) {
	c := New()
	for k := Counter(0); k < numCounters; k++ {
		c.Add(k, 3)
	}
	epoch, ended := c.Reset()
	if epoch != 1 {
		t.Fatalf("Reset returned epoch %d, want 1", epoch)
	}
	if ended.ResetEpoch != 0 || ended.WALAppendAttempts != 3 || ended.WALTornTailsTruncated != 3 {
		t.Fatalf("ended snapshot %+v, want epoch 0 and every counter 3", ended)
	}
	s := c.Snapshot()
	if s != (Snapshot{ResetEpoch: 1}) {
		t.Fatalf("snapshot after reset %+v, want all zero with resetEpoch 1", s)
	}
	if epoch, _ := c.Reset(); epoch != 2 {
		t.Fatalf("second Reset returned epoch %d, want 2", epoch)
	}
}

func TestResetResponseJSON(t *testing.T) {
	b, err := json.Marshal(NewResetResponse(3))
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"protocolVersion":1,"status":"OK","resetEpoch":3}`
	if string(b) != want {
		t.Fatalf("got %s, want %s", b, want)
	}
}

// TestResetUnderConcurrentIncrements checks the reset boundary with the
// race detector: every increment is counted exactly once, either in the
// epoch a Reset ended or in the final snapshot, and no snapshot ever sees
// half of a BlockRead.
func TestResetUnderConcurrentIncrements(t *testing.T) {
	const workers = 8
	const perWorker = 2000

	c := New()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				c.Inc(WALAppendAttempts)
				c.Add(WALBytesWritten, 3)
				c.BlockRead(10, true)
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	var sum Snapshot
	var resets int64
	check := func(s Snapshot) {
		t.Helper()
		if s.RangeScanBlocksRead != s.SSTableDataBlocksRead || s.SSTableDataBytesRead != 10*s.SSTableDataBlocksRead {
			t.Fatalf("snapshot split a BlockRead: %+v", s)
		}
	}
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		epoch, ended := c.Reset()
		resets++
		if epoch != resets || ended.ResetEpoch != resets-1 {
			t.Fatalf("reset %d: epoch %d, ended epoch %d", resets, epoch, ended.ResetEpoch)
		}
		check(ended)
		check(c.Snapshot())
		sum.WALAppendAttempts += ended.WALAppendAttempts
		sum.WALBytesWritten += ended.WALBytesWritten
		sum.SSTableDataBlocksRead += ended.SSTableDataBlocksRead
	}
	final := c.Snapshot()
	check(final)
	if final.ResetEpoch != resets {
		t.Fatalf("final resetEpoch %d, want %d", final.ResetEpoch, resets)
	}
	total := int64(workers * perWorker)
	if got := sum.WALAppendAttempts + final.WALAppendAttempts; got != total {
		t.Errorf("walAppendAttempts counted %d times, want %d", got, total)
	}
	if got := sum.WALBytesWritten + final.WALBytesWritten; got != 3*total {
		t.Errorf("walBytesWritten summed to %d, want %d", got, 3*total)
	}
	if got := sum.SSTableDataBlocksRead + final.SSTableDataBlocksRead; got != total {
		t.Errorf("sstableDataBlocksRead counted %d times, want %d", got, total)
	}
}
