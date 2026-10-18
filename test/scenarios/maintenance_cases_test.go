package scenarios

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"dlsm/test/harness"
)

func maintenanceResponse(body string) *harness.Result {
	return &harness.Result{Outcome: harness.OutcomeResponse, HTTPStatus: 200, Body: []byte(body)}
}

func TestMaintenanceResponsesRejectMissingAndContradictoryFields(t *testing.T) {
	flush := `{"protocolVersion":1,"status":"OK","operation":"FLUSH","result":"PUBLISHED","targetSequence":4,"publishedTableIds":[2],"manifestGeneration":1,"flushedThroughSequence":4}`
	if _, err := decodeFlush(maintenanceResponse(flush)); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		strings.Replace(flush, `"targetSequence":4,`, "", 1),
		strings.Replace(flush, `"publishedTableIds":[2]`, `"publishedTableIds":null`, 1),
		strings.Replace(flush, `"flushedThroughSequence":4`, `"flushedThroughSequence":3`, 1),
		strings.Replace(flush, `"PUBLISHED"`, `"NO_OP"`, 1),
	} {
		if _, err := decodeFlush(maintenanceResponse(body)); err == nil {
			t.Fatalf("accepted %s", body)
		}
	}
	compact := `{"protocolVersion":1,"status":"OK","operation":"COMPACTION","result":"NO_OP","inputTableIds":[],"outputTableId":null,"manifestGeneration":2}`
	if _, err := decodeCompact(maintenanceResponse(compact)); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		strings.Replace(compact, `"outputTableId":null,`, "", 1),
		strings.Replace(compact, `"inputTableIds":[]`, `"inputTableIds":null`, 1),
		strings.Replace(compact, `"inputTableIds":[]`, `"inputTableIds":[1,2]`, 1),
		strings.Replace(compact, `"NO_OP"`, `"PUBLISHED"`, 1),
	} {
		if _, err := decodeCompact(maintenanceResponse(body)); err == nil {
			t.Fatalf("accepted %s", body)
		}
	}
}

func TestMaintenanceSSTOracleRejectsDroppedTombstoneAndBloomFalseNegative(t *testing.T) {
	want := map[string]maintenanceRecord{"alpha": {Key: "alpha", Sequence: 7, Kind: "DELETE"}, "beta": {Key: "beta", Sequence: 8, Kind: "PUT", Value: []byte{}}}
	var out maintenanceSST
	out.FormatVersion, out.TableID = 1, 5
	out.Records = []maintenanceRecord{want["alpha"], want["beta"]}
	out.Bloom.M, out.Bloom.K = 64, 7
	out.Bloom.BitOrder, out.Bloom.Hash = "LSB0", "SHA256-BE64-ODD"
	out.Bloom.Bits = base64.StdEncoding.EncodeToString([]byte{255, 255, 255, 255, 255, 255, 255, 255})
	check := func() error {
		data, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		return checkMaintenanceSST(data, 5, want)
	}
	if err := check(); err != nil {
		t.Fatal(err)
	}
	out.Records = out.Records[1:]
	if err := check(); err == nil {
		t.Fatal("dropped tombstone accepted")
	}
	out.Records = []maintenanceRecord{want["alpha"], want["beta"]}
	out.Bloom.Bits = base64.StdEncoding.EncodeToString(make([]byte, 8))
	if err := check(); err == nil {
		t.Fatal("Bloom false negative accepted")
	}
}
