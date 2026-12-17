package dscan

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"dlsm/internal/protocol"
)

// envelope stavlja sadržaj u omotač kakav daje primarna (identitet iz
// zahteva, kod OK); ostatak omotača (nodeId, messageId) ovde nije bitan.
func envelope(res *Result) protocol.Response {
	return protocol.Response{PartitionID: res.PartitionID, Epoch: res.Epoch, MetadataRevision: res.MetadataRevision,
		Code: protocol.CodeOK, Status: protocol.CodeOK, ScanResult: res.Wire()}
}

func TestWireRoundTrip(t *testing.T) {
	res := example()
	d, err := SubscanDigest(res)
	if err != nil {
		t.Fatal(err)
	}
	res.Digest = d
	w := res.Wire()
	if w.Count != 3 || !w.Complete || w.ResultDigest != exampleDigest || string(w.Items[2].Value) != "\x00\xff" || w.Items[1].Value == nil || len(w.Items[1].Value) != 0 {
		t.Fatalf("wire: %+v", w)
	}
	raw, err := json.Marshal(envelope(res))
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"partitionId":13`, `"epoch":1`, `"metadataRevision":1`, `"capturedCommitIndex":7`,
		`"capturedAppliedIndex":7`, `"start":"alpha"`, `"end":"omega"`, `"limit":100`, `"count":3`, `"complete":true`,
		`"items":[{"key":"alpha","value":"QQ=="},{"key":"beta","value":""},{"key":"gamma","value":"AP8="}]`,
		`"resultDigest":"` + exampleDigest + `"`} {
		if !strings.Contains(string(raw), field) {
			t.Errorf("JSON lacks %s: %s", field, raw)
		}
	}
	var back protocol.Response
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	got, err := Decode(back)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, res) {
		t.Fatalf("decoded\n got %+v\nwant %+v", got, res)
	}
	// Dekodirane stavke su kopije, ne dele bafer sa omotačem.
	back.Items[0].Value[0] = 'Z'
	if string(got.Items[0].Value) != "A" {
		t.Fatal("decoded value shares the wire buffer")
	}
}

func TestWireEmptyItemsIsArray(t *testing.T) {
	res := &Result{PartitionID: 13, Epoch: 1, MetadataRevision: 1, Start: []byte("a"), End: []byte("b"), Limit: 1, Complete: true}
	res.Digest, _ = SubscanDigest(res)
	raw, _ := json.Marshal(envelope(res))
	if !strings.Contains(string(raw), `"items":[]`) || !strings.Contains(string(raw), `"count":0`) {
		t.Fatalf("JSON: %s", raw)
	}
	var back protocol.Response
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(back); err != nil {
		t.Fatal(err)
	}
}

func TestDecodeRejects(t *testing.T) {
	good := func() protocol.Response {
		res := example()
		res.Digest, _ = SubscanDigest(res)
		return envelope(res)
	}
	cases := map[string]func(r *protocol.Response){
		"no scan result":  func(r *protocol.Response) { r.ScanResult = nil },
		"incomplete":      func(r *protocol.Response) { r.Complete = false },
		"count low":       func(r *protocol.Response) { r.Count = 2 },
		"count high":      func(r *protocol.Response) { r.Count = 4 },
		"nil value":       func(r *protocol.Response) { r.Items[0].Value = nil },
		"value too long":  func(r *protocol.Response) { r.Items[0].Value = make([]byte, 262145); resign(r) },
		"bad key":         func(r *protocol.Response) { r.Items[0].Key = "al pha"; resign(r) },
		"key below start": func(r *protocol.Response) { r.Items[0].Key = "aaaa"; resign(r) },
		"key at end":      func(r *protocol.Response) { r.Items[2].Key = "omega"; resign(r) },
		"unsorted":        func(r *protocol.Response) { r.Items[0], r.Items[1] = r.Items[1], r.Items[0]; resign(r) },
		"duplicate": func(r *protocol.Response) {
			r.Items[1].Key = "alpha"
			r.Items[1].Value = protocol.Value("A")
			resign(r)
		},
		"digest wrong":      func(r *protocol.Response) { r.ResultDigest = strings.Repeat("0", 64) },
		"digest malformed":  func(r *protocol.Response) { r.ResultDigest = strings.ToUpper(r.ResultDigest) },
		"digest stale":      func(r *protocol.Response) { r.Items[0].Value = protocol.Value("B") }, // vrednost B, stari digest
		"epoch 0":           func(r *protocol.Response) { r.Epoch = 0; resign(r) },
		"indexes differ":    func(r *protocol.Response) { r.CapturedAppliedIndex = 6; resign(r) },
		"limit over":        func(r *protocol.Response) { r.Limit = 1001; resign(r) },
		"items over limit":  func(r *protocol.Response) { r.Limit = 2; resign(r) },
		"count/items empty": func(r *protocol.Response) { r.Items = nil; r.Count = 0 },
	}
	for name, m := range cases {
		r := good()
		m(&r)
		if _, err := Decode(r); !errors.Is(err, ErrInvalidPayload) {
			t.Errorf("%s: err = %v, want ErrInvalidPayload", name, err)
		}
	}
}

// decodeUnchecked uzima bajtove bez provera, samo za pripremu loših
// slučajeva u testu.
func decodeUnchecked(r protocol.Response) *Result {
	p := r.ScanResult
	res := &Result{PartitionID: r.PartitionID, Epoch: r.Epoch, MetadataRevision: r.MetadataRevision,
		CapturedCommitIndex: p.CapturedCommitIndex, CapturedAppliedIndex: p.CapturedAppliedIndex,
		Start: []byte(p.Start), End: []byte(p.End), Limit: p.Limit, Complete: p.Complete}
	for _, it := range p.Items {
		res.Items = append(res.Items, Item{Key: []byte(it.Key), Value: []byte(it.Value)})
	}
	return res
}

// resign ponovo izračunava sintaksno ispravan digest nad izmenjenim
// sadržajem, da odbijanje dođe od ciljane provere, ne od digest-a (CP2
// §32.4, SCN-005). Sadržaj bez kanonskog oblika zadržava stari digest.
func resign(r *protocol.Response) {
	if d, err := SubscanDigest(decodeUnchecked(*r)); err == nil {
		r.ResultDigest = d.String()
	}
}
