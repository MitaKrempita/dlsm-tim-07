// Owner: Boki.
//
// mdl001_invalid.go is the invalid-request phase of CP1-MDL-001 (spec
// §29.6 "U zasebnoj determinističkoj fazi validacije"): a fixed list of
// requests, each invalid for one reason, each expecting its prescribed
// 400 (CLAUDE.md §6, §10-I6..I10: VALUE_TOO_LARGE only for a value one
// byte over the maximum, INVALID_REQUEST for everything else). Before and
// after every request the scenario takes the storage status as a
// snapshot (sequence, WAL length, MemTable, manifest); a rejected request
// must leave it unchanged (CLAUDE.md §10-B1). The model is never called.

package scenarios

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"dlsm/test/harness"
)

// mdl001BadRequest is one request of the invalid-request phase. Name is
// "<group>/<case>"; the groups are the kinds of spec §29.6.
type mdl001BadRequest struct {
	Name string
	Req  harness.Request
	Code string
}

// mdl001StateSnap is what a rejected request must leave unchanged: the
// next sequence, the WAL counters and segment lengths, the MemTables and
// the manifest (spec §29.6 "Snimiti redni broj, dužinu WAL-a, MemTable
// stanje i manifest").
type mdl001StateSnap struct {
	NextSequence        int64                      `json:"nextSequence"`
	WalAppendAttempts   int64                      `json:"walAppendAttempts"`
	WalAppendsCompleted int64                      `json:"walAppendsCompleted"`
	WalForceAttempts    int64                      `json:"walForceAttempts"`
	WalForcesSucceeded  int64                      `json:"walForcesSucceeded"`
	WalBytesWritten     int64                      `json:"walBytesWritten"`
	FlushAttempts       int64                      `json:"flushAttempts"`
	CompactionAttempts  int64                      `json:"compactionAttempts"`
	ActiveMemtable      harness.MemtableStatus     `json:"activeMemtable"`
	ImmutableMemtable   bool                       `json:"immutableMemtable"`
	WALSegments         []harness.WALSegmentStatus `json:"walSegments"`
	Manifest            harness.ManifestStatus     `json:"manifest"`
	SSTableIDs          []int64                    `json:"sstableIds"`
}

// mdl001BadRequestID is the fixed X-Request-Id of bad request index.
func mdl001BadRequestID(caseID string, seed uint64, index int) string {
	return caseID + "." + harness.FormatSeed(seed) + ".bad-" + strconv.Itoa(index)
}

// mdl001BadRequests returns the phase's requests over the key space keys
// (sorted, at least two). Everything is fixed: the same seed gives the
// same requests and IDs. A request whose only fault is a header is
// otherwise a valid PUT, DELETE, GET or SCAN, so a missed rejection would
// change the state the snapshot compares.
func mdl001BadRequests(caseID string, seed uint64, keys []string) []mdl001BadRequest {
	key, lo, hi := keys[len(keys)/2], keys[0], keys[len(keys)-1]
	value := []byte{0x00, 0xff, 0x7f, 0x80}
	long := strings.Repeat("k", harness.MaxKeyLength+1)
	tooLarge := make([]byte, harness.MaxValueLength+1)
	for i := range tooLarge {
		tooLarge[i] = byte(i * 31)
	}
	put := func(k, body string) harness.Request {
		return harness.Request{Port: harness.PublicPort, Method: http.MethodPut, Path: "/v1/kv/" + k,
			Body: []byte(body), Op: harness.OpPut, Key: k}
	}
	scan := func(query string) harness.Request {
		return harness.Request{Port: harness.PublicPort, Method: http.MethodGet, Path: "/v1/scan?" + query, Op: harness.OpScan}
	}
	timeout := func(req harness.Request, v string) harness.Request {
		req.Header = http.Header{"X-Request-Timeout-Ms": {v}}
		return req
	}
	validScan := "start=" + lo + "&end=" + hi + "&limit=10"
	const inv, big = "INVALID_REQUEST", "VALUE_TOO_LARGE"
	out := []mdl001BadRequest{
		{"base64/not-base64", put(key, `{"value":"!!!!"}`), inv},
		{"base64/no-padding", put(key, `{"value":"QQ"}`), inv},
		{"base64/non-canonical", put(key, `{"value":"QR=="}`), inv},
		{"base64/line-break", put(key, `{"value":"AP9/\ngA=="}`), inv},
		{"base64/url-alphabet", put(key, `{"value":"AP9_gA=="}`), inv},
		{"base64/null", put(key, `{"value":null}`), inv},
		{"base64/missing", put(key, `{}`), inv},
		{"base64/not-a-string", put(key, `{"value":12}`), inv},
		{"base64/not-json", put(key, `value=AP9/gA==`), inv},
		{"base64/trailing", put(key, `{"value":"AP9/gA=="} {}`), inv},
		{"key-long/put", harness.PutRequest(long, value), inv},
		{"key-long/get", harness.GetRequest(long), inv},
		{"key-long/delete", harness.DeleteRequest(long), inv},
		{"key-char/put-star", harness.PutRequest("bad*key", value), inv},
		{"key-char/delete-slash", harness.DeleteRequest("a/b"), inv},
		{"key-char/get-space", harness.GetRequest("a%20b"), inv},
		{"key-char/put-non-ascii", harness.PutRequest("klju%C4%8D", value), inv},
		{"key-char/put-empty", harness.PutRequest("", value), inv},
		{"value-too-large/put", harness.PutRequest(key, tooLarge), big},
		{"scan-bounds/start-missing", scan("end=" + hi + "&limit=10"), inv},
		{"scan-bounds/end-missing", scan("start=" + lo + "&limit=10"), inv},
		{"scan-bounds/start-empty", scan("start=&end=" + hi + "&limit=10"), inv},
		{"scan-bounds/start-equals-end", scan("start=" + lo + "&end=" + lo + "&limit=10"), inv},
		{"scan-bounds/start-after-end", scan("start=" + hi + "&end=" + lo + "&limit=10"), inv},
		{"scan-bounds/start-too-long", scan("start=" + long + "&end=" + hi + "&limit=10"), inv},
		{"scan-bounds/end-bad-char", scan("start=" + lo + "&end=bad%2Akey&limit=10"), inv},
		{"scan-limit/missing", scan("start=" + lo + "&end=" + hi), inv},
		{"scan-limit/zero", scan("start=" + lo + "&end=" + hi + "&limit=0"), inv},
		{"scan-limit/over-1000", scan("start=" + lo + "&end=" + hi + "&limit=1001"), inv},
		{"scan-limit/negative", scan("start=" + lo + "&end=" + hi + "&limit=-1"), inv},
		{"scan-limit/not-integer", scan("start=" + lo + "&end=" + hi + "&limit=1.5"), inv},
		{"scan-limit/text", scan("start=" + lo + "&end=" + hi + "&limit=abc"), inv},
		{"timeout/put-below-100", timeout(harness.PutRequest(key, value), "99"), inv},
		{"timeout/put-over-10000", timeout(harness.PutRequest(key, value), "10001"), inv},
		{"timeout/delete-text", timeout(harness.DeleteRequest(key), "abc"), inv},
		{"timeout/put-empty", timeout(harness.PutRequest(key, value), ""), inv},
		{"timeout/get-negative", timeout(harness.GetRequest(key), "-5"), inv},
		{"timeout/scan-fraction", timeout(scan(validScan), "500.5"), inv},
		{"request-id/put-bad-char", harness.PutRequest(key, value).WithRequestID("bad!id"), inv},
		{"request-id/delete-too-long", harness.DeleteRequest(key).WithRequestID(strings.Repeat("r", harness.MaxRequestIDLength+1)), inv},
		{"request-id/put-missing", harness.PutRequest(key, value), inv},
		{"request-id/scan-space", scan(validScan).WithRequestID("bad id"), inv},
	}
	for i := range out {
		req := &out[i].Req
		switch {
		case out[i].Name == "request-id/put-missing":
			req.OmitRequestID = true
		case req.RequestID == "":
			req.RequestID = mdl001BadRequestID(caseID, seed, i)
		}
	}
	return out
}

// snapOf takes the snapshot of st; every part it needs must be present.
func snapOf(st *harness.StorageStatus) (mdl001StateSnap, error) {
	if st.NextSequence == nil || st.Stats == nil || st.ActiveMemtable == nil || st.Manifest == nil {
		return mdl001StateSnap{}, errors.New("status bez nextSequence, stats, activeMemtable ili manifest")
	}
	s := mdl001StateSnap{
		NextSequence:        *st.NextSequence,
		WalAppendAttempts:   st.Stats.WalAppendAttempts,
		WalAppendsCompleted: st.Stats.WalAppendsCompleted,
		WalForceAttempts:    st.Stats.WalForceAttempts,
		WalForcesSucceeded:  st.Stats.WalForcesSucceeded,
		WalBytesWritten:     st.Stats.WalBytesWritten,
		FlushAttempts:       st.Stats.FlushAttempts,
		CompactionAttempts:  st.Stats.CompactionAttempts,
		ActiveMemtable:      *st.ActiveMemtable,
		ImmutableMemtable:   st.ImmutableMemtable != nil,
		WALSegments:         slices.Clone(st.WALSegments),
		Manifest:            *st.Manifest,
		SSTableIDs:          []int64{},
	}
	for _, t := range st.SSTables {
		s.SSTableIDs = append(s.SSTableIDs, t.TableID)
	}
	return s, nil
}

// diffSnaps names every field of the snapshot that differs.
func diffSnaps(a, b mdl001StateSnap) error {
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	var diffs []string
	for i := 0; i < va.NumField(); i++ {
		if !reflect.DeepEqual(va.Field(i).Interface(), vb.Field(i).Interface()) {
			name, _, _ := strings.Cut(va.Type().Field(i).Tag.Get("json"), ",")
			diffs = append(diffs, fmt.Sprintf("%s %s → %s", name, showSnapField(va.Field(i)), showSnapField(vb.Field(i))))
		}
	}
	if len(diffs) == 0 {
		return nil
	}
	return errors.New(strings.Join(diffs, "; "))
}

func showSnapField(v reflect.Value) string {
	switch x := v.Interface().(type) {
	case harness.MemtableStatus:
		return fmt.Sprintf("{generation %d, wal %d, entries %d, bytes %d, seq %s..%s, rotation %v}", x.MemtableGeneration,
			x.WalSegmentID, x.EntryCount, x.LogicalBytes, showInt64(x.MinSequence), showInt64(x.MaxSequence), x.RotationRequired)
	case []harness.WALSegmentStatus:
		parts := make([]string, len(x))
		for i, s := range x {
			parts[i] = fmt.Sprintf("%d:%s:%dB:%s", s.SegmentID, s.Role, s.SizeBytes, showInt64(s.MaxSequence))
		}
		return "[" + strings.Join(parts, " ") + "]"
	}
	return fmt.Sprintf("%+v", v.Interface())
}

func showInt64(p *int64) string {
	if p == nil {
		return "null"
	}
	return strconv.FormatInt(*p, 10)
}

// --- run ---

// mdl001BadRecord is one rejected request in the report.
type mdl001BadRecord struct {
	Index      int               `json:"index"`
	Name       string            `json:"name"`
	Method     string            `json:"method"`
	Path       string            `json:"path"`
	BodyBytes  int               `json:"bodyBytes"`
	Headers    map[string]string `json:"headers"` // as sent (sentHeaders); the trace shows the scenario's timeout
	RequestID  string            `json:"requestId"`
	WantCode   string            `json:"wantCode"`
	Outcome    string            `json:"outcome"`
	HTTPStatus int               `json:"httpStatus,omitempty"`
	Code       string            `json:"code,omitempty"`
}

// mdl001InvalidPhase is the phase in the report: the snapshot before the
// first and after the last request, and every request.
type mdl001InvalidPhase struct {
	Before   *mdl001StateSnap  `json:"before"`
	After    *mdl001StateSnap  `json:"after"`
	Requests []mdl001BadRecord `json:"requests"`
}

// invalidPhase sends every bad request over an idle node: each must get
// its 400, and neither the status snapshot nor any file may change.
func (r *mdl001Run) invalidPhase() error {
	const phase = "invalid-requests"
	r.env.Phase(phase)
	r.where = "faza neispravnih zahteva"
	st, err := r.waitIdle("pre faze neispravnih zahteva")
	if err != nil {
		return r.fail(phase, nil, "mirovanje pre faze: %v", err)
	}
	prev, err := snapOf(st)
	if err != nil {
		return r.fail(phase, nil, "snimak pre faze: %v", err)
	}
	filesBefore, err := readDirState(r.node.DataDir(), true)
	if err != nil {
		return r.fail(phase, nil, "fajlovi pre faze: %v", err)
	}
	p := &mdl001InvalidPhase{Before: &prev, Requests: []mdl001BadRecord{}}
	r.rep.Invalid = p
	for i, b := range mdl001BadRequests(r.c.ID(), r.env.Seed, r.keys) {
		d := mdl001OpDesc{Index: -1, Kind: "INVALID:" + b.Name}
		res := r.call(d, b.Req)
		r.rep.Counters.InvalidRequests++
		p.Requests = append(p.Requests, mdl001BadRecord{Index: i, Name: b.Name, Method: b.Req.Method, Path: shortPath(b.Req.Path),
			BodyBytes: len(b.Req.Body), Headers: sentHeaders(b.Req, r.cfg.RequestTimeoutMs), RequestID: res.RequestID, WantCode: b.Code, Outcome: string(res.Outcome),
			HTTPStatus: res.HTTPStatus, Code: res.Envelope.Code})
		if err := res.Expect(http.StatusBadRequest, b.Code); err != nil {
			return r.failCall(phase+"/"+b.Name, d, res, err)
		}
		st, err := r.readStatus("posle " + b.Name)
		if err != nil {
			return r.fail(phase+"/"+b.Name, nil, "status posle odbijenog zahteva: %v", err)
		}
		cur, err := snapOf(st)
		if err != nil {
			return r.fail(phase+"/"+b.Name, nil, "snimak posle odbijenog zahteva: %v", err)
		}
		if err := diffSnaps(prev, cur); err != nil {
			return r.fail(phase+"/"+b.Name, nil, "odbijen zahtev %s (%s) promenio stanje: %v", b.Name, res.RequestID, err)
		}
		prev = cur
	}
	p.After = &prev
	filesAfter, err := readDirState(r.node.DataDir(), true)
	if err != nil {
		return r.fail(phase, nil, "fajlovi posle faze: %v", err)
	}
	if err := sameFiles(filesBefore, filesAfter); err != nil {
		return r.fail(phase, nil, "faza neispravnih zahteva promenila fajlove: %v", err)
	}
	r.env.OraclePassed(fmt.Sprintf("MDL-001: %d neispravnih zahteva dobilo propisani 400, redni broj, WAL, MemTable, manifest i fajlovi nepromenjeni",
		len(p.Requests)))
	return nil
}

// shortPath keeps a report path short: a long key becomes its length.
func shortPath(p string) string {
	if len(p) <= 96 {
		return p
	}
	return p[:64] + fmt.Sprintf("…(%d B)", len(p))
}

// headerOmitted stands for an X-Request-Id the request does not send.
const headerOmitted = "(izostavljen)"

// sentHeaders is what the client sends of X-Request-Timeout-Ms and
// X-Request-Id for req called with the scenario's timeoutMs: a header of
// the request replaces the timeout (harness.Client.Call), and the client's
// own trace still shows timeoutMs, so the report keeps the real value.
func sentHeaders(req harness.Request, timeoutMs int) map[string]string {
	h := map[string]string{"X-Request-Timeout-Ms": strconv.Itoa(timeoutMs), "X-Request-Id": req.RequestID}
	if v, ok := req.Header[http.CanonicalHeaderKey("X-Request-Timeout-Ms")]; ok {
		h["X-Request-Timeout-Ms"] = strings.Join(v, ",")
	}
	if req.OmitRequestID {
		h["X-Request-Id"] = headerOmitted
	}
	return h
}
