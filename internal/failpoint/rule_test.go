package failpoint_test

import (
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"dlsm/internal/failpoint"
)

var ioErrorNames = []string{
	"wal.before-append",
	"wal.after-record-prefix",
	"wal.after-append.before-sync",
	"sstable.after-write.before-sync",
	"sstable.after-sync.before-rename",
	"sstable.after-rename.before-directory-sync",
	"manifest.after-temp-sync.before-rename",
	"manifest.after-rename.before-directory-sync",
}

var allNames = []string{
	"wal.before-append", "wal.after-record-prefix", "wal.after-append.before-sync",
	"wal.after-sync.before-memtable", "memtable.after-apply.before-response",
	"rotation.after-new-wal-sync.before-switch", "rotation.after-switch.before-flush",
	"scan.after-snapshot.before-merge",
	"sstable.after-write.before-sync", "sstable.after-sync.before-rename",
	"sstable.after-rename.before-directory-sync",
	"manifest.after-temp-sync.before-rename", "manifest.after-rename.before-directory-sync",
	"flush.after-sstable-finalize.before-manifest", "flush.after-manifest-publish.before-wal-delete",
	"compaction.after-selection.before-output", "compaction.after-output-finalize.before-manifest",
	"compaction.after-manifest-publish.before-input-delete",
	"recovery.after-manifest-load", "recovery.after-wal-tail-truncate", "recovery.after-wal-replay.before-ready",
}

func TestCatalog(t *testing.T) {
	c := failpoint.Catalog()
	if c.ProtocolVersion != 1 || len(c.Failpoints) != 21 {
		t.Fatalf("catalog has %d names", len(c.Failpoints))
	}
	for i, e := range c.Failpoints {
		if e.Name != allNames[i] {
			t.Fatalf("entry %d is %s, want %s", i, e.Name, allNames[i])
		}
		want := []failpoint.Action{failpoint.ActionPause, failpoint.ActionCrash}
		if slices.Contains(ioErrorNames, e.Name) {
			want = append(want, failpoint.ActionIOError)
		}
		if !slices.Equal(e.Actions, want) {
			t.Fatalf("%s actions %v, want %v", e.Name, e.Actions, want)
		}
		if failpoint.Supports(e.Name, failpoint.ActionReturnError) {
			t.Fatalf("%s supports RETURN_ERROR", e.Name)
		}
	}
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var back struct {
		ProtocolVersion int `json:"protocolVersion"`
		Failpoints      []struct {
			Name    string   `json:"name"`
			Actions []string `json:"actions"`
		} `json:"failpoints"`
	}
	if err := json.Unmarshal(b, &back); err != nil || len(back.Failpoints) != 21 ||
		!slices.Equal(back.Failpoints[0].Actions, []string{"PAUSE", "CRASH", "IO_ERROR"}) {
		t.Fatalf("catalog json %s", b)
	}
}

func TestParseRuleDefaults(t *testing.T) {
	r, err := failpoint.ParseRule([]byte(`{"name":"wal.before-append","action":"PAUSE","unknownField":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if r.AfterHits != 0 || r.MaxTriggers != 1 || r.PauseTimeoutMs != 30000 || r.ErrorCode != "INJECTED_IO_ERROR" ||
		r.Filters.RequestID != nil || r.Filters.PartitionID != nil || r.Parameters.PrefixBytes != nil {
		t.Fatalf("defaults %+v", r)
	}
	// The full File 01 §21.1 example.
	r, err = failpoint.ParseRule([]byte(`{"name":"wal.after-append.before-sync","action":"PAUSE","afterHits":0,
		"maxTriggers":1,"filters":{"requestId":"put-001","partitionId":7},"errorCode":"INJECTED_IO_ERROR",
		"pauseTimeoutMs":30000}`))
	if err != nil || *r.Filters.RequestID != "put-001" || *r.Filters.PartitionID != 7 {
		t.Fatalf("%+v %v", r, err)
	}
	// Null means omitted.
	r, err = failpoint.ParseRule([]byte(`{"name":"wal.before-append","action":"CRASH","filters":null,
		"maxTriggers":null,"parameters":null}`))
	if err != nil || r.MaxTriggers != 1 {
		t.Fatalf("%+v %v", r, err)
	}
	// Field names are case-sensitive: "AfterHits", "MaxTriggers",
	// "Filters" and "Parameters" are unknown fields and are ignored.
	r, err = failpoint.ParseRule([]byte(`{"name":"wal.before-append","action":"CRASH","AfterHits":3,
		"MaxTriggers":5,"Filters":{"requestId":"x"},"PauseTimeoutMs":0}`))
	if err != nil || r.AfterHits != 0 || r.MaxTriggers != 1 || r.Filters.RequestID != nil || r.PauseTimeoutMs != 30000 {
		t.Fatalf("case-insensitive field match: %+v %v", r, err)
	}
	// "PrefixBytes" in parameters is an unknown key, so the prefix is missing.
	if _, err := failpoint.ParseRule([]byte(`{"name":"wal.after-record-prefix","action":"CRASH",
		"parameters":{"PrefixBytes":4}}`)); !failpoint.IsValidation(err) {
		t.Fatalf("PrefixBytes accepted: %v", err)
	}
	// The largest prefix is the largest WAL frame minus one: a version 2
	// record of a replica engine is 262354 bytes (CP2 §12.1).
	if r, err := failpoint.ParseRule([]byte(`{"name":"wal.after-record-prefix","action":"CRASH",
		"parameters":{"prefixBytes":262353}}`)); err != nil || r.Parameters.PrefixBytes == nil || *r.Parameters.PrefixBytes != 262353 {
		t.Fatalf("largest version 2 prefix: %+v %v", r, err)
	}
	// A long pause is accepted (FLS-007).
	if _, err := failpoint.ParseRule([]byte(`{"name":"rotation.after-switch.before-flush","action":"PAUSE","pauseTimeoutMs":600000}`)); err != nil {
		t.Fatal(err)
	}
}

func TestParseRuleRejects(t *testing.T) {
	cases := map[string]string{
		"not json":              `{`,
		"trailing content":      `{"name":"wal.before-append","action":"PAUSE"} {}`,
		"array body":            `[]`,
		"null body":             `null`,
		"missing name":          `{"action":"PAUSE"}`,
		"missing action":        `{"name":"wal.before-append"}`,
		"null name":             `{"name":null,"action":"PAUSE"}`,
		"unknown name":          `{"name":"wal.nope","action":"PAUSE"}`,
		"unknown action":        `{"name":"wal.before-append","action":"SLEEP"}`,
		"lowercase action":      `{"name":"wal.before-append","action":"pause"}`,
		"RETURN_ERROR":          `{"name":"wal.before-append","action":"RETURN_ERROR"}`,
		"IO_ERROR at non-◆":     `{"name":"wal.after-sync.before-memtable","action":"IO_ERROR"}`,
		"IO_ERROR at recovery":  `{"name":"recovery.after-manifest-load","action":"IO_ERROR"}`,
		"negative afterHits":    `{"name":"wal.before-append","action":"PAUSE","afterHits":-1}`,
		"fractional afterHits":  `{"name":"wal.before-append","action":"PAUSE","afterHits":1.5}`,
		"string afterHits":      `{"name":"wal.before-append","action":"PAUSE","afterHits":"1"}`,
		"zero maxTriggers":      `{"name":"wal.before-append","action":"PAUSE","maxTriggers":0}`,
		"zero pauseTimeoutMs":   `{"name":"wal.before-append","action":"PAUSE","pauseTimeoutMs":0}`,
		"huge pauseTimeoutMs":   `{"name":"wal.before-append","action":"PAUSE","pauseTimeoutMs":99999999999}`,
		"empty errorCode":       `{"name":"wal.before-append","action":"IO_ERROR","errorCode":""}`,
		"unknown filter key":    `{"name":"wal.before-append","action":"PAUSE","filters":{"nodeId":"n1"}}`,
		"filters not object":    `{"name":"wal.before-append","action":"PAUSE","filters":[]}`,
		"negative partition":    `{"name":"wal.before-append","action":"PAUSE","filters":{"partitionId":-1}}`,
		"string partition":      `{"name":"wal.before-append","action":"PAUSE","filters":{"partitionId":"0"}}`,
		"invalid requestId":     `{"name":"wal.before-append","action":"PAUSE","filters":{"requestId":"a b"}}`,
		"prefix missing":        `{"name":"wal.after-record-prefix","action":"CRASH"}`,
		"prefix zero":           `{"name":"wal.after-record-prefix","action":"CRASH","parameters":{"prefixBytes":0}}`,
		"prefix above max":      `{"name":"wal.after-record-prefix","action":"CRASH","parameters":{"prefixBytes":262354}}`,
		"parameters not object": `{"name":"wal.after-record-prefix","action":"CRASH","parameters":5}`,
		// Field names are case-sensitive: "Name" is an unknown field.
		"Name without name":     `{"Name":"wal.before-append","action":"PAUSE"}`,
		"ACTION without action": `{"name":"wal.before-append","ACTION":"PAUSE"}`,
		"duplicate name":        `{"name":"wal.before-append","name":"wal.before-append","action":"PAUSE"}`,
		"duplicate afterHits":   `{"name":"wal.before-append","action":"PAUSE","afterHits":1,"afterHits":2}`,
		"duplicate unknown key": `{"name":"wal.before-append","action":"PAUSE","x":1,"x":2}`,
		"escaped duplicate":     `{"name":"wal.before-append","na\u006de":"wal.before-append","action":"PAUSE"}`,
		"duplicate filter key":  `{"name":"wal.before-append","action":"PAUSE","filters":{"requestId":"a","requestId":"b"}}`,
		"filter key case":       `{"name":"wal.before-append","action":"PAUSE","filters":{"RequestId":"a"}}`,
		"duplicate prefixBytes": `{"name":"wal.after-record-prefix","action":"CRASH","parameters":{"prefixBytes":1,"prefixBytes":2}}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := failpoint.ParseRule([]byte(body))
			if err == nil {
				t.Fatalf("accepted %s", body)
			}
			if !failpoint.IsValidation(err) {
				t.Fatalf("not a validation error: %v", err)
			}
		})
	}
}

func TestValidRequestID(t *testing.T) {
	for _, s := range []string{"a", ".", "..", "CP1-WAL-005.12345.0", "x:y_z-1", strings.Repeat("a", 64)} {
		if !failpoint.ValidRequestID(s) {
			t.Errorf("ValidRequestID(%q) = false, want true", s)
		}
	}
	for _, s := range []string{"", strings.Repeat("a", 65), "a b", "a/b", "a\nb", "č", "a+b"} {
		if failpoint.ValidRequestID(s) {
			t.Errorf("ValidRequestID(%q) = true, want false", s)
		}
	}
}

func TestPutRejectsInvalidToken(t *testing.T) {
	r := newReg(t)
	rule := mustRule(t, `{"name":"wal.before-append","action":"PAUSE"}`)
	for _, tok := range []string{"", ".", "..", "catalog", "a/b", "a b", string(make([]byte, 65))} {
		if _, err := r.Put(tok, rule); !failpoint.IsValidation(err) {
			t.Fatalf("token %q: %v", tok, err)
		}
	}
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func TestParseBootstrap(t *testing.T) {
	// Unset or empty: no rules, with or without TEST_MODE.
	for _, tm := range []bool{false, true} {
		rules, err := failpoint.ParseBootstrap("", tm)
		if err != nil || rules != nil {
			t.Fatalf("empty value, testMode=%v: %v %v", tm, rules, err)
		}
	}
	spec := `[{"token":"recovery-crash-1","name":"recovery.after-manifest-load","action":"CRASH",
		"afterHits":0,"maxTriggers":1,"filters":{}}]`
	rules, err := failpoint.ParseBootstrap(b64(spec), true)
	if err != nil || len(rules) != 1 || rules[0].Token != "recovery-crash-1" ||
		rules[0].Rule.Name != "recovery.after-manifest-load" || rules[0].Rule.Action != failpoint.ActionCrash {
		t.Fatalf("%+v %v", rules, err)
	}
	if rules, err := failpoint.ParseBootstrap(b64(`[]`), true); err != nil || len(rules) != 0 {
		t.Fatalf("empty array: %v %v", rules, err)
	}

	bad := map[string]string{
		"no TEST_MODE":     "",
		"bad base64":       "!!!",
		"unpadded":         "W10",
		"line break":       b64(`[]`)[:2] + "\n" + b64(`[]`)[2:],
		"not utf-8":        base64.StdEncoding.EncodeToString([]byte{'[', '"', 0xff, '"', ']'}),
		"not json":         b64(`[`),
		"not array":        b64(`{"token":"t","name":"wal.before-append","action":"PAUSE"}`),
		"null":             b64(`null`),
		"missing token":    b64(`[{"name":"wal.before-append","action":"PAUSE"}]`),
		"invalid token":    b64(`[{"token":"a/b","name":"wal.before-append","action":"PAUSE"}]`),
		"catalog token":    b64(`[{"token":"catalog","name":"recovery.after-manifest-load","action":"PAUSE"}]`),
		"duplicate token":  b64(`[{"token":"t","name":"wal.before-append","action":"PAUSE"},{"token":"t","name":"wal.before-append","action":"CRASH"}]`),
		"unknown name":     b64(`[{"token":"t","name":"recovery.nope","action":"CRASH"}]`),
		"unsupported act":  b64(`[{"token":"t","name":"recovery.after-manifest-load","action":"IO_ERROR"}]`),
		"element not obj":  b64(`[1]`),
		"unknown filter":   b64(`[{"token":"t","name":"recovery.after-manifest-load","action":"CRASH","filters":{"x":1}}]`),
		"prefix w/o bytes": b64(`[{"token":"t","name":"wal.after-record-prefix","action":"CRASH"}]`),
		"Token w/o token":  b64(`[{"Token":"t","name":"wal.before-append","action":"PAUSE"}]`),
		"duplicate key":    b64(`[{"token":"t","token":"u","name":"wal.before-append","action":"PAUSE"}]`),
	}
	for name, v := range bad {
		t.Run(name, func(t *testing.T) {
			testMode := name != "no TEST_MODE"
			if name == "no TEST_MODE" {
				v = b64(spec)
			}
			if _, err := failpoint.ParseBootstrap(v, testMode); !failpoint.IsValidation(err) {
				t.Fatalf("value %q: %v", v, err)
			}
		})
	}
}

func TestInstallBootstrapRules(t *testing.T) {
	rules, err := failpoint.ParseBootstrap(b64(`[{"token":"boot","name":"recovery.after-wal-replay.before-ready","action":"PAUSE"}]`), true)
	if err != nil {
		t.Fatal(err)
	}
	r := newReg(t)
	if err := r.Install(rules); err != nil {
		t.Fatal(err)
	}
	if st := r.Get("boot"); st.State != failpoint.StateArmed || st.Action != failpoint.ActionPause {
		t.Fatalf("bootstrap rule status %s", st.State)
	}
}
