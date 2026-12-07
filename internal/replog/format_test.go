package replog

import (
	"bytes"
	"encoding/hex"
	"testing"

	"dlsm/internal/protocol"
	"dlsm/internal/record"
)

// Očekivani bajtovi izračunati su nezavisno (Python: struct, hashlib i
// ručni CRC32C proveren na "123456789" → e3069283), ne ovim kodom. Isti
// primeri su u FORMAT.md, „Replikacioni dnevnik“.
const (
	headerHex = "4c534d5245504c31000100000000000d0000000000000001" +
		"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f" +
		"0973746f726167652d34f8436dd6"
	prepareHex = "00000057ffffffa8000101000000000d0000000000000001000000000000002a" +
		"10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d" +
		"0100050000000105616c706861417265712d3151ea3f1c"
	commitHex = "00000044ffffffbb000102000000000d0000000000000001000000000000002a" +
		"10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d4ee593bf"
	appliedHex = "0000004cffffffb3000103000000000d0000000000000001000000000000002a" +
		"10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d" +
		"0000000000000075b8f825a9"
)

var opID = protocol.OperationID{PartitionID: 13, Epoch: 1, PartitionSequence: 42}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func alphaDigest(t *testing.T) protocol.Digest {
	t.Helper()
	d, err := protocol.MutationDigest(opID, record.KindPut, []byte("alpha"), []byte("A"))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func exampleHeader() Header {
	h := Header{PartitionID: 13, CreationEpoch: 1, NodeID: "storage-4"}
	for i := range h.ConfigurationDigest {
		h.ConfigurationDigest[i] = byte(i)
	}
	return h
}

func exampleRecords(t *testing.T) map[string]Record {
	d := alphaDigest(t)
	return map[string]Record{
		prepareHex: {Type: TypePrepare, OperationID: opID, Digest: d, Kind: record.KindPut,
			Key: []byte("alpha"), Value: []byte("A"), RequestID: "req-1"},
		commitHex:  {Type: TypeCommit, OperationID: opID, Digest: d},
		appliedHex: {Type: TypeApplied, OperationID: opID, Digest: d, LocalEngineSequence: 117},
	}
}

func TestHeaderVector(t *testing.T) {
	got, err := EncodeHeader(exampleHeader())
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(got) != headerHex {
		t.Fatalf("header\n got %x\nwant %s", got, headerHex)
	}
	size, d := headerSize(got[:HeaderPrefixSize])
	if d.category != "" || size != len(got) {
		t.Fatalf("headerSize = %d, %+v", size, d)
	}
	h, d := decodeHeader(got)
	if d.category != "" || h != exampleHeader() {
		t.Fatalf("decodeHeader = %+v, %+v", h, d)
	}
}

func TestRecordVectorsAndRoundTrip(t *testing.T) {
	for want, r := range exampleRecords(t) {
		got, err := EncodeRecord(r)
		if err != nil {
			t.Fatalf("%s: %v", r.Type, err)
		}
		if hex.EncodeToString(got) != want {
			t.Fatalf("%s\n got %x\nwant %s", r.Type, got, want)
		}
		total, d := checkLengthPrefix(got)
		if d.category != "" || int(total) != len(got) {
			t.Fatalf("%s: length prefix %d, %+v", r.Type, total, d)
		}
		back, d := decodeRecord(got)
		if d.category != "" {
			t.Fatalf("%s: decode %+v", r.Type, d)
		}
		if back.Type != r.Type || back.OperationID != r.OperationID || back.Digest != r.Digest ||
			back.Kind != r.Kind || !bytes.Equal(back.Key, r.Key) || !bytes.Equal(back.Value, r.Value) ||
			back.RequestID != r.RequestID || back.LocalEngineSequence != r.LocalEngineSequence {
			t.Fatalf("%s: round trip\n got %+v\nwant %+v", r.Type, back, r)
		}
	}
}

// Prazan PUT i DELETE: oba sa v = 0, razlikuje ih samo kind; binarna
// vrednost i najveći zapis prolaze bajt-za-bajt.
func TestPrepareEdgeValues(t *testing.T) {
	maxKey := bytes.Repeat([]byte("k"), record.MaxKeyLen)
	bigVal := bytes.Repeat([]byte{0x00, 0xff}, record.MaxValueLen/2)
	maxReq := string(bytes.Repeat([]byte("r"), MaxIDLen))
	cases := []struct {
		kind  record.Kind
		key   []byte
		value []byte
		req   string
	}{
		{record.KindPut, []byte("alpha"), []byte{}, "r"},
		{record.KindDelete, []byte(".."), nil, "r"},
		{record.KindPut, maxKey, bigVal, maxReq},
	}
	for i, c := range cases {
		d, err := protocol.MutationDigest(opID, c.kind, c.key, c.value)
		if err != nil {
			t.Fatal(err)
		}
		b, err := EncodeRecord(Record{Type: TypePrepare, OperationID: opID, Digest: d,
			Kind: c.kind, Key: c.key, Value: c.value, RequestID: c.req})
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if _, dd := checkLengthPrefix(b); dd.category != "" {
			t.Fatalf("case %d: %+v", i, dd)
		}
		back, dd := decodeRecord(b)
		if dd.category != "" || back.Kind != c.kind || !bytes.Equal(back.Value, c.value) {
			t.Fatalf("case %d: %+v %+v", i, back, dd)
		}
	}
	if MaxFrameLen != 262412 {
		t.Fatalf("MaxFrameLen = %d", MaxFrameLen)
	}
}

// recrc ponovo računa CRC okvira, da test izmeni polje iza važećeg CRC-a.
func recrc(b []byte) []byte {
	crcAt := len(b) - 4
	c := checksum(b[bodyOffset:crcAt])
	b[crcAt], b[crcAt+1], b[crcAt+2], b[crcAt+3] = byte(c>>24), byte(c>>16), byte(c>>8), byte(c)
	return b
}

// Svako polje okvira, oštećeno, daje tačnu kategoriju prve provere koja
// padne (redosled iz decodeRecord i FORMAT.md).
func TestRecordCorruption(t *testing.T) {
	prep := mustHex(t, prepareHex)
	app := mustHex(t, appliedHex)
	cases := []struct {
		name  string
		base  []byte
		edit  func(b []byte) []byte
		guard bool // očekuje se pad na zaštićenoj dužini
		want  string
	}{
		{"length", prep, func(b []byte) []byte { b[3]++; return b }, true, CategoryLengthGuard},
		{"complement", prep, func(b []byte) []byte { b[7] ^= 1; return b }, true, CategoryLengthGuard},
		{"length too small", prep, func(b []byte) []byte {
			copy(b[0:8], []byte{0, 0, 0, 67, 0xff, 0xff, 0xff, 0xbc})
			return b
		}, true, CategoryLengthGuard},
		{"version", prep, func(b []byte) []byte { b[9] = 2; return b }, false, CategoryFrame},
		{"type", prep, func(b []byte) []byte { b[10] = 9; return b }, false, CategoryFrame},
		{"type commit on prepare length", prep, func(b []byte) []byte { b[10] = 2; return b }, false, CategoryFrame},
		{"reserved", prep, func(b []byte) []byte { b[11] = 1; return b }, false, CategoryFrame},
		{"partition 16", prep, func(b []byte) []byte { b[15] = 16; return b }, false, CategoryFrame},
		{"epoch 0", prep, func(b []byte) []byte { b[23] = 0; return b }, false, CategoryFrame},
		{"sequence 0", prep, func(b []byte) []byte { b[31] = 0; return b }, false, CategoryFrame},
		{"sequence changed", prep, func(b []byte) []byte { b[31] = 43; return b }, false, CategoryChecksum},
		{"digest byte", prep, func(b []byte) []byte { b[40] ^= 1; return b }, false, CategoryChecksum},
		{"digest byte with valid crc", prep, func(b []byte) []byte { b[40] ^= 1; return recrc(b) }, false, CategoryFrame},
		{"kind", prep, func(b []byte) []byte { b[64] = 3; return b }, false, CategoryFrame},
		{"kind delete with value", prep, func(b []byte) []byte { b[64] = 2; return b }, false, CategoryFrame},
		{"key length", prep, func(b []byte) []byte { b[66] = 6; return b }, false, CategoryFrame},
		{"value length", prep, func(b []byte) []byte { b[70] = 2; return b }, false, CategoryFrame},
		{"request id length 0", prep, func(b []byte) []byte { b[71] = 0; return b }, false, CategoryFrame},
		{"key byte", prep, func(b []byte) []byte { b[72] = '/'; return b }, false, CategoryFrame},
		{"key byte valid char", prep, func(b []byte) []byte { b[72] = 'b'; return b }, false, CategoryChecksum},
		{"value byte", prep, func(b []byte) []byte { b[77] = 'B'; return b }, false, CategoryChecksum},
		{"value byte with valid crc", prep, func(b []byte) []byte { b[77] = 'B'; return recrc(b) }, false, CategoryFrame},
		{"request id byte", prep, func(b []byte) []byte { b[78] = ' '; return b }, false, CategoryFrame},
		{"crc", prep, func(b []byte) []byte { b[len(b)-1] ^= 1; return b }, false, CategoryChecksum},
		{"applied sequence 0", app, func(b []byte) []byte { clear(b[64:72]); return b }, false, CategoryFrame},
		{"applied sequence sign bit", app, func(b []byte) []byte { b[64] = 0x80; return b }, false, CategoryFrame},
		{"applied sequence changed", app, func(b []byte) []byte { b[71] = 1; return b }, false, CategoryChecksum},
	}
	for _, c := range cases {
		b := c.edit(bytes.Clone(c.base))
		_, d := checkLengthPrefix(b)
		if c.guard {
			if d.category != c.want {
				t.Fatalf("%s: guard %+v, want %s", c.name, d, c.want)
			}
			continue
		}
		if d.category != "" {
			t.Fatalf("%s: unexpected guard %+v", c.name, d)
		}
		if _, d = decodeRecord(b); d.category != c.want {
			t.Fatalf("%s: %+v, want %s", c.name, d, c.want)
		}
	}
}

func TestHeaderCorruption(t *testing.T) {
	base := mustHex(t, headerHex)
	// rehdr ponovo računa CRC zaglavlja.
	rehdr := func(b []byte) []byte {
		crcAt := len(b) - 4
		c := checksum(b[:crcAt])
		b[crcAt], b[crcAt+1], b[crcAt+2], b[crcAt+3] = byte(c>>24), byte(c>>16), byte(c>>8), byte(c)
		return b
	}
	cases := []struct {
		name string
		edit func(b []byte) []byte
		want string
	}{
		{"short", func(b []byte) []byte { return b[:len(b)-1] }, CategoryHeader},
		{"node id length 0", func(b []byte) []byte { b[nodeIDLenOffset] = 0; return b }, CategoryHeader},
		{"node id length 65", func(b []byte) []byte { b[nodeIDLenOffset] = 65; return b }, CategoryHeader},
		{"any byte, bad crc", func(b []byte) []byte { b[30] ^= 1; return b }, CategoryChecksum},
		{"magic", func(b []byte) []byte { b[0] = 'X'; return rehdr(b) }, CategoryHeader},
		{"version", func(b []byte) []byte { b[9] = 2; return rehdr(b) }, CategoryHeader},
		{"reserved", func(b []byte) []byte { b[11] = 1; return rehdr(b) }, CategoryHeader},
		{"partition 16", func(b []byte) []byte { b[15] = 16; return rehdr(b) }, CategoryHeader},
		{"epoch 0", func(b []byte) []byte { b[23] = 0; return rehdr(b) }, CategoryHeader},
		{"node id char", func(b []byte) []byte { b[HeaderPrefixSize] = ' '; return rehdr(b) }, CategoryHeader},
	}
	for _, c := range cases {
		if _, d := decodeHeader(c.edit(bytes.Clone(base))); d.category != c.want {
			t.Fatalf("%s: %+v, want %s", c.name, d, c.want)
		}
	}
}

func TestEncodeRejects(t *testing.T) {
	d := alphaDigest(t)
	ok := Record{Type: TypePrepare, OperationID: opID, Digest: d, Kind: record.KindPut,
		Key: []byte("alpha"), Value: []byte("A"), RequestID: "req-1"}
	bad := map[string]func(r Record) Record{
		"unknown type":     func(r Record) Record { r.Type = 4; return r },
		"bad operation id": func(r Record) Record { r.OperationID.Epoch = 0; return r },
		"digest mismatch":  func(r Record) Record { r.Digest[0] ^= 1; return r },
		"no request id":    func(r Record) Record { r.RequestID = ""; return r },
		"request id 65":    func(r Record) Record { r.RequestID = string(bytes.Repeat([]byte("r"), 65)); return r },
		"prepare with seq": func(r Record) Record { r.LocalEngineSequence = 1; return r },
		"commit with key":  func(r Record) Record { r.Type = TypeCommit; return r },
		"applied without seq": func(r Record) Record {
			return Record{Type: TypeApplied, OperationID: opID, Digest: d}
		},
		"commit with seq": func(r Record) Record {
			return Record{Type: TypeCommit, OperationID: opID, Digest: d, LocalEngineSequence: 1}
		},
	}
	for name, f := range bad {
		if _, err := EncodeRecord(f(ok)); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
	hbad := []Header{
		{PartitionID: 16, CreationEpoch: 1, NodeID: "s"},
		{PartitionID: 0, CreationEpoch: 0, NodeID: "s"},
		{PartitionID: 0, CreationEpoch: 1, NodeID: ""},
		{PartitionID: 0, CreationEpoch: 1, NodeID: "storage 4"},
	}
	for _, h := range hbad {
		if _, err := EncodeHeader(h); err == nil {
			t.Fatalf("header %+v accepted", h)
		}
	}
}
