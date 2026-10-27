package scenarios

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	"dlsm/test/harness"
	"dlsm/test/model"
)

func testKeys(t *testing.T) []string {
	t.Helper()
	g, err := model.NewOpGen(harness.NewGen(5), model.DefaultGenConfig())
	if err != nil {
		t.Fatal(err)
	}
	return g.Keys()
}

// validKey is the public key rule of CLAUDE.md §6, restated for the test.
func validKey(k string) bool {
	if len(k) < 1 || len(k) > harness.MaxKeyLength {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.IndexByte("._~-", c) >= 0) {
			return false
		}
	}
	return true
}

// validValueBody reports whether body is {"value":"<canonical Base64>"}
// of at most harness.MaxValueLength bytes, nothing after the object.
func validValueBody(body []byte) (n int, ok bool) {
	var v struct {
		Value *string `json:"value"`
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	if dec.Decode(&v) != nil || v.Value == nil || dec.More() {
		return 0, false
	}
	if rest := strings.TrimSpace(string(body[dec.InputOffset():])); rest != "" {
		return 0, false
	}
	if strings.ContainsAny(*v.Value, "\r\n") {
		return 0, false
	}
	b, err := base64.StdEncoding.Strict().DecodeString(*v.Value)
	if err != nil {
		return 0, false
	}
	return len(b), len(b) <= harness.MaxValueLength
}

func validTimeoutHeader(req harness.Request) bool {
	v := req.Header.Values("X-Request-Timeout-Ms")
	if len(v) == 0 {
		return true // absent: the default 5000
	}
	n, err := strconv.Atoi(v[0])
	return len(v) == 1 && err == nil && v[0] == strconv.Itoa(n) && n >= 100 && n <= 10000
}

func validIDHeader(req harness.Request) bool {
	return !req.OmitRequestID && harness.ValidRequestID(req.RequestID)
}

func keyOf(t *testing.T, req harness.Request) string {
	t.Helper()
	u, err := url.Parse("http://x" + req.Path)
	if err != nil {
		t.Fatalf("%s: path %q: %v", req.Method, req.Path, err)
	}
	return strings.TrimPrefix(u.Path, "/v1/kv/")
}

// validScanQuery applies PI §18.1 to the scan query.
func validScanQuery(t *testing.T, req harness.Request) bool {
	t.Helper()
	u, err := url.Parse("http://x" + req.Path)
	if err != nil {
		t.Fatalf("scan path %q: %v", req.Path, err)
	}
	q := u.Query()
	if !q.Has("start") || !q.Has("end") || !q.Has("limit") {
		return false
	}
	start, end, limit := q.Get("start"), q.Get("end"), q.Get("limit")
	n, err := strconv.Atoi(limit)
	return validKey(start) && validKey(end) && start < end && err == nil && limit == strconv.Itoa(n) && n >= 1 && n <= 1000
}

// Every request of the phase is invalid for exactly one documented reason
// and expects its prescribed 400 (spec §29.6; CLAUDE.md §6, §10-I6..I10).
func TestMDL001BadRequestsAreInvalid(t *testing.T) {
	keys := testKeys(t)
	reqs := mdl001BadRequests("CP1-MDL-001", 12345, keys)
	groups := map[string]int{}
	tooLarge := 0
	for _, b := range reqs {
		group, _, _ := strings.Cut(b.Name, "/")
		groups[group]++
		req := b.Req
		if req.Port != harness.PublicPort {
			t.Errorf("%s: not on the public port", b.Name)
		}
		switch b.Code {
		case "VALUE_TOO_LARGE":
			tooLarge++
			if req.Method != http.MethodPut || !validKey(keyOf(t, req)) || !validTimeoutHeader(req) || !validIDHeader(req) {
				t.Errorf("%s: VALUE_TOO_LARGE must be a PUT that is valid except for the value", b.Name)
			}
			if n, _ := validValueBody(req.Body); n != harness.MaxValueLength+1 {
				t.Errorf("%s: value is %d B, want %d", b.Name, n, harness.MaxValueLength+1)
			}
		case "INVALID_REQUEST":
		default:
			t.Errorf("%s: code %q", b.Name, b.Code)
		}
		headersOK := validTimeoutHeader(req) && validIDHeader(req)
		switch group {
		case "base64":
			_, ok := validValueBody(req.Body)
			if req.Method != http.MethodPut || ok || !validKey(keyOf(t, req)) || !headersOK {
				t.Errorf("%s: must be a PUT with a valid key and headers and an invalid value", b.Name)
			}
		case "key-long", "key-char":
			k := keyOf(t, req)
			if validKey(k) || !headersOK || group == "key-long" && len(k) != harness.MaxKeyLength+1 {
				t.Errorf("%s: key %q (len %d) must be invalid with valid headers", b.Name, k, len(k))
			}
			if req.Method == http.MethodPut {
				if _, ok := validValueBody(req.Body); !ok {
					t.Errorf("%s: PUT with an invalid key must carry a valid value", b.Name)
				}
			}
		case "value-too-large":
		case "scan-bounds", "scan-limit":
			if req.Method != http.MethodGet || !strings.HasPrefix(req.Path, "/v1/scan?") || validScanQuery(t, req) || !headersOK {
				t.Errorf("%s: must be an invalid scan query with valid headers: %s", b.Name, req.Path)
			}
		case "timeout":
			if validTimeoutHeader(req) || !validIDHeader(req) {
				t.Errorf("%s: timeout header must be the only invalid part", b.Name)
			}
		case "request-id":
			if validIDHeader(req) || !validTimeoutHeader(req) {
				t.Errorf("%s: X-Request-Id must be the only invalid part", b.Name)
			}
		default:
			t.Errorf("%s: unknown group %q", b.Name, group)
		}
		if group == "timeout" || group == "request-id" {
			// Only the header is wrong: the operation itself is valid.
			switch {
			case req.Method == http.MethodPut:
				if _, ok := validValueBody(req.Body); !ok || !validKey(keyOf(t, req)) {
					t.Errorf("%s: PUT must be valid apart from the header", b.Name)
				}
			case strings.HasPrefix(req.Path, "/v1/scan?"):
				if !validScanQuery(t, req) {
					t.Errorf("%s: scan must be valid apart from the header", b.Name)
				}
			default:
				if !validKey(keyOf(t, req)) {
					t.Errorf("%s: key must be valid apart from the header", b.Name)
				}
			}
		}
	}
	if tooLarge != 1 {
		t.Errorf("%d VALUE_TOO_LARGE requests, want exactly 1", tooLarge)
	}
	for _, g := range []string{"base64", "key-long", "key-char", "value-too-large", "scan-bounds", "scan-limit", "timeout", "request-id"} {
		if groups[g] == 0 {
			t.Errorf("no request in group %s", g)
		}
	}
	// Mutations in every group that can carry one: a missed rejection
	// would then write a WAL frame the snapshot sees.
	for _, g := range []string{"key-long", "key-char", "timeout", "request-id"} {
		if !slices.ContainsFunc(reqs, func(b mdl001BadRequest) bool {
			return strings.HasPrefix(b.Name, g+"/") && (b.Req.Method == http.MethodPut || b.Req.Method == http.MethodDelete)
		}) {
			t.Errorf("group %s has no PUT or DELETE", g)
		}
	}
}

// The phase is deterministic, and every valid X-Request-Id is fixed and
// unique (CLAUDE.md §10-K7).
func TestMDL001BadRequestsAreDeterministic(t *testing.T) {
	keys := testKeys(t)
	a := mdl001BadRequests("CP1-MDL-001", 12345, keys)
	b := mdl001BadRequests("CP1-MDL-001", 12345, keys)
	if len(a) != len(b) || len(a) == 0 {
		t.Fatalf("%d and %d requests", len(a), len(b))
	}
	ids := map[string]bool{}
	for i := range a {
		x, y := a[i], b[i]
		if x.Name != y.Name || x.Code != y.Code || x.Req.Method != y.Req.Method || x.Req.Path != y.Req.Path ||
			string(x.Req.Body) != string(y.Req.Body) || x.Req.RequestID != y.Req.RequestID ||
			x.Req.OmitRequestID != y.Req.OmitRequestID || !headerEqual(x.Req.Header, y.Req.Header) {
			t.Fatalf("request %d differs between two calls: %s / %s", i, x.Name, y.Name)
		}
		if harness.ValidRequestID(x.Req.RequestID) {
			if want := "CP1-MDL-001.12345.bad-" + strconv.Itoa(i); x.Req.RequestID != want {
				t.Errorf("%s: id %q, want %q", x.Name, x.Req.RequestID, want)
			}
			if ids[x.Req.RequestID] {
				t.Errorf("id %q repeats", x.Req.RequestID)
			}
			ids[x.Req.RequestID] = true
		}
	}
	names := map[string]bool{}
	for _, x := range a {
		if names[x.Name] {
			t.Errorf("name %q repeats", x.Name)
		}
		names[x.Name] = true
	}
}

func headerEqual(a, b http.Header) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if !slices.Equal(v, b[k]) {
			return false
		}
	}
	return true
}

func snapStatus() *harness.StorageStatus {
	min, max := int64(3), int64(9)
	return &harness.StorageStatus{
		Lifecycle:    harness.LifecycleReady,
		NextSequence: harness.Int64(10),
		ActiveMemtable: &harness.MemtableStatus{MemtableGeneration: 4, WalSegmentID: 5, EntryCount: 6,
			LogicalBytes: 700, MinSequence: &min, MaxSequence: &max},
		WALSegments: []harness.WALSegmentStatus{{SegmentID: 5, Role: "ACTIVE", MinSequence: &min, MaxSequence: &max, SizeBytes: 900}},
		Manifest:    &harness.ManifestStatus{ManifestGeneration: 7, NextTableID: 8, FlushedThroughSequence: 2, SSTableCount: 1},
		SSTables:    []harness.SSTableStatus{{TableID: 6}},
		Maintenance: &harness.MaintenanceStatus{Operation: "NONE", Phase: "IDLE"},
		Stats:       &harness.Stats{WalAppendAttempts: 9, WalAppendsCompleted: 9, WalForceAttempts: 9, WalForcesSucceeded: 9, WalBytesWritten: 876},
	}
}

func TestMDL001SnapshotDiff(t *testing.T) {
	base, err := snapOf(snapStatus())
	if err != nil {
		t.Fatal(err)
	}
	if err := diffSnaps(base, base); err != nil {
		t.Fatalf("same snapshot: %v", err)
	}
	same, _ := snapOf(snapStatus())
	if err := diffSnaps(base, same); err != nil {
		t.Fatalf("equal snapshots from two statuses: %v", err)
	}
	for name, edit := range map[string]func(*harness.StorageStatus){
		"nextSequence":        func(s *harness.StorageStatus) { s.NextSequence = harness.Int64(11) },
		"walBytesWritten":     func(s *harness.StorageStatus) { s.Stats.WalBytesWritten++ },
		"walAppendAttempts":   func(s *harness.StorageStatus) { s.Stats.WalAppendAttempts++ },
		"walForceAttempts":    func(s *harness.StorageStatus) { s.Stats.WalForceAttempts++ },
		"activeMemtable":      func(s *harness.StorageStatus) { s.ActiveMemtable.EntryCount++ },
		"activeMemtable.max":  func(s *harness.StorageStatus) { v := int64(10); s.ActiveMemtable.MaxSequence = &v },
		"activeMemtable.size": func(s *harness.StorageStatus) { s.ActiveMemtable.LogicalBytes++ },
		"immutableMemtable":   func(s *harness.StorageStatus) { s.ImmutableMemtable = &harness.ImmutableMemtableStatus{} },
		"walSegments":         func(s *harness.StorageStatus) { s.WALSegments[0].SizeBytes++ },
		"manifest":            func(s *harness.StorageStatus) { s.Manifest.ManifestGeneration++ },
		"sstableIds":          func(s *harness.StorageStatus) { s.SSTables[0].TableID++ },
		"flushAttempts":       func(s *harness.StorageStatus) { s.Stats.FlushAttempts++ },
	} {
		st := snapStatus()
		edit(st)
		other, err := snapOf(st)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		err = diffSnaps(base, other)
		if err == nil {
			t.Errorf("%s changed, diff is nil", name)
			continue
		}
		field, _, _ := strings.Cut(name, ".")
		if !strings.Contains(err.Error(), field) {
			t.Errorf("%s: diff %q does not name %s", name, err, field)
		}
	}
	for name, edit := range map[string]func(*harness.StorageStatus){
		"no nextSequence": func(s *harness.StorageStatus) { s.NextSequence = nil },
		"no stats":        func(s *harness.StorageStatus) { s.Stats = nil },
		"no memtable":     func(s *harness.StorageStatus) { s.ActiveMemtable = nil },
		"no manifest":     func(s *harness.StorageStatus) { s.Manifest = nil },
	} {
		st := snapStatus()
		edit(st)
		if _, err := snapOf(st); err == nil {
			t.Errorf("%s: snapshot accepted", name)
		}
	}
}

// The report records the headers actually sent: a header of the request
// replaces the scenario's timeout, an omitted X-Request-Id is shown as
// omitted (CLAUDE.md §10-K17).
func TestMDL001BadRequestHeaders(t *testing.T) {
	byName := map[string]mdl001BadRequest{}
	for _, b := range mdl001BadRequests("CP1-MDL-001", 7, testKeys(t)) {
		byName[b.Name] = b
	}
	for name, want := range map[string]map[string]string{
		"timeout/put-below-100":      {"X-Request-Timeout-Ms": "99", "X-Request-Id": "CP1-MDL-001.7.bad-32"},
		"timeout/put-empty":          {"X-Request-Timeout-Ms": "", "X-Request-Id": "CP1-MDL-001.7.bad-35"},
		"base64/not-base64":          {"X-Request-Timeout-Ms": "5000", "X-Request-Id": "CP1-MDL-001.7.bad-0"},
		"request-id/put-missing":     {"X-Request-Timeout-Ms": "5000", "X-Request-Id": headerOmitted},
		"request-id/delete-too-long": {"X-Request-Timeout-Ms": "5000", "X-Request-Id": strings.Repeat("r", harness.MaxRequestIDLength+1)},
	} {
		b, ok := byName[name]
		if !ok {
			t.Fatalf("no bad request %s", name)
		}
		got := sentHeaders(b.Req, 5000)
		if len(got) != len(want) {
			t.Errorf("%s: headers %v, want %v", name, got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: %s = %q, want %q", name, k, got[k], v)
			}
		}
	}
}
