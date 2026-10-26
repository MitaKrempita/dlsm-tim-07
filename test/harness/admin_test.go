package harness

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// The maintenance object carries the two additional fields of Mita's
// status (DESIGN.md, "Objavljivanje pri flush-u i compaction-u"); the
// harness must decode them, since CMP scenarios wait on them.
func TestStorageStatusDecodesMaintenanceExtras(t *testing.T) {
	const body = `{"protocolVersion":1,"nodeId":"standalone","lifecycle":"READY","engineMode":"SERVING",` +
		`"maintenance":{"operation":"COMPACTION","phase":"WRITE_OUTPUT","targetSequence":null,` +
		`"inputTableIds":[2,11],"autoCompactionQueued":true,"lastError":"sync failed"}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	ids, err := NewRequestIDs("CP1-TST-STATUS", 1)
	if err != nil {
		t.Fatal(err)
	}
	cl := NewClient(endpoints{srv.URL}, NewTrace("CP1-TST-STATUS", 1, "r"), ids, "main")
	st, _, err := cl.StorageStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m := st.Maintenance
	if m == nil || m.Operation != "COMPACTION" || m.Phase != "WRITE_OUTPUT" || !m.AutoCompactionQueued ||
		m.LastError != "sync failed" || len(m.InputTableIDs) != 2 || m.InputTableIDs[0] != 2 {
		t.Fatalf("maintenance %+v", m)
	}
}
