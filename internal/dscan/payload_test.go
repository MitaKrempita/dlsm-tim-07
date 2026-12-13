package dscan

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestPayloadRoundTrip(t *testing.T) {
	res := example()
	d, err := SubscanDigest(res)
	if err != nil {
		t.Fatal(err)
	}
	res.Digest = d
	p := res.Encode()
	if p.Count != 3 || !p.Complete || p.ResultDigest != exampleDigest || p.Items[2].Value != "AP8=" || p.Items[1].Value != "" {
		t.Fatalf("payload: %+v", p)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"partitionId":13`, `"epoch":1`, `"metadataRevision":1`, `"capturedCommitIndex":7`,
		`"capturedAppliedIndex":7`, `"start":"alpha"`, `"end":"omega"`, `"limit":100`, `"count":3`, `"complete":true`,
		`"items":[{"key":"alpha","value":"QQ=="}`, `"resultDigest":"` + exampleDigest + `"`} {
		if !strings.Contains(string(raw), field) {
			t.Errorf("JSON lacks %s: %s", field, raw)
		}
	}
	var back Payload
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
}

func TestPayloadEmptyItemsIsArray(t *testing.T) {
	res := &Result{PartitionID: 13, Epoch: 1, MetadataRevision: 1, Start: []byte("a"), End: []byte("b"), Limit: 1, Complete: true}
	res.Digest, _ = SubscanDigest(res)
	raw, _ := json.Marshal(res.Encode())
	if !strings.Contains(string(raw), `"items":[]`) || !strings.Contains(string(raw), `"count":0`) {
		t.Fatalf("JSON: %s", raw)
	}
	if _, err := Decode(res.Encode()); err != nil {
		t.Fatal(err)
	}
}

func TestDecodeRejects(t *testing.T) {
	good := func() Payload {
		res := example()
		res.Digest, _ = SubscanDigest(res)
		return res.Encode()
	}
	redigest := func(p *Payload) {
		// Ponovo izračunaj sintaksno ispravan digest nad izmenjenim stavkama,
		// da odbijanje dođe od dublje provere, ne od digest-a (CP2 §32.4,
		// SCN-005).
		res, err := decodeUnchecked(*p)
		if err != nil {
			return
		}
		d, err := SubscanDigest(res)
		if err == nil {
			p.ResultDigest = d.String()
		}
	}
	cases := map[string]func(p *Payload){
		"incomplete":        func(p *Payload) { p.Complete = false },
		"count low":         func(p *Payload) { p.Count = 2 },
		"count high":        func(p *Payload) { p.Count = 4 },
		"bad base64":        func(p *Payload) { p.Items[0].Value = "Q" },
		"base64 newline":    func(p *Payload) { p.Items[0].Value = "QQ=\n=" },
		"base64 lax":        func(p *Payload) { p.Items[0].Value = "QR==" }, // nekanonski ostatak
		"bad key":           func(p *Payload) { p.Items[0].Key = "al pha"; redigest(p) },
		"key below start":   func(p *Payload) { p.Items[0].Key = "aaaa"; redigest(p) },
		"key at end":        func(p *Payload) { p.Items[2].Key = "omega"; redigest(p) },
		"unsorted":          func(p *Payload) { p.Items[0], p.Items[1] = p.Items[1], p.Items[0]; redigest(p) },
		"duplicate":         func(p *Payload) { p.Items[1].Key = "alpha"; p.Items[1].Value = "QQ=="; redigest(p) },
		"digest wrong":      func(p *Payload) { p.ResultDigest = strings.Repeat("0", 64) },
		"digest malformed":  func(p *Payload) { p.ResultDigest = strings.ToUpper(p.ResultDigest) },
		"digest stale":      func(p *Payload) { p.Items[0].Value = "Qg==" }, // vrednost B, stari digest
		"epoch 0":           func(p *Payload) { p.Epoch = 0; redigest(p) },
		"indexes differ":    func(p *Payload) { p.CapturedAppliedIndex = 6; redigest(p) },
		"limit over":        func(p *Payload) { p.Limit = 1001; redigest(p) },
		"items over limit":  func(p *Payload) { p.Limit = 2; redigest(p) },
		"count/items empty": func(p *Payload) { p.Items = nil; p.Count = 1 },
	}
	for name, m := range cases {
		p := good()
		m(&p)
		if _, err := Decode(p); !errors.Is(err, ErrInvalidPayload) {
			t.Errorf("%s: err = %v, want ErrInvalidPayload", name, err)
		}
	}
}

// decodeUnchecked dekodira bajtove bez provera, samo za pripremu loših
// slučajeva u testu.
func decodeUnchecked(p Payload) (*Result, error) {
	res := &Result{PartitionID: p.PartitionID, Epoch: p.Epoch, MetadataRevision: p.MetadataRevision,
		CapturedCommitIndex: p.CapturedCommitIndex, CapturedAppliedIndex: p.CapturedAppliedIndex,
		Start: []byte(p.Start), End: []byte(p.End), Limit: p.Limit, Complete: p.Complete}
	for _, it := range p.Items {
		v, err := decodeB64(it.Value)
		if err != nil {
			return nil, err
		}
		res.Items = append(res.Items, Item{Key: []byte(it.Key), Value: v})
	}
	return res, nil
}

func decodeB64(s string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(s)
}
