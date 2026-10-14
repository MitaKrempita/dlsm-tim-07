package harness

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// endpoints points both ports at one test server.
type endpoints struct{ url string }

func (e endpoints) PublicBaseURL() string { return e.url }
func (e endpoints) AdminBaseURL() string  { return e.url }

// kvServer is a raw handler (no ServeMux, CLAUDE.md §10-I1) with an
// in-memory map that answers the public API like the spec describes.
type kvServer struct {
	mu    sync.Mutex
	data  map[string][]byte
	paths []string
	// mutate, if set, may change the response envelope before it is sent.
	mutate func(h http.Header, body string) string
	// status, if set, may change the HTTP status before it is sent.
	status func(int) int
}

func (s *kvServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paths = append(s.paths, r.Method+" "+r.URL.Path)
	id := r.Header.Get("X-Request-Id")
	if !ValidRequestID(id) {
		id = "srv-1"
	}
	reply := func(status int, body string) {
		h := w.Header()
		h.Set("Content-Type", "application/json")
		h.Set("Cache-Control", "no-store")
		if s.mutate != nil {
			body = s.mutate(h, body)
		}
		if s.status != nil {
			status = s.status(status)
		}
		w.WriteHeader(status)
		io.WriteString(w, body)
	}
	ok := fmt.Sprintf(`"requestId":%q,"partitionId":0,"epoch":0`, id)
	notFound := fmt.Sprintf(`{"status":"ERROR","code":"NOT_FOUND","message":"no","retryable":false,%s}`, ok)
	key, isKV := strings.CutPrefix(r.URL.Path, "/v1/kv/")
	switch {
	case isKV && r.Method == http.MethodPut:
		var body struct {
			Value string `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			reply(400, fmt.Sprintf(`{"status":"ERROR","code":"INVALID_REQUEST","message":"x","retryable":false,%s}`, ok))
			return
		}
		v, _ := base64.StdEncoding.DecodeString(body.Value)
		s.data[key] = v
		reply(200, `{"status":"OK",`+ok+`}`)
	case isKV && r.Method == http.MethodGet:
		v, found := s.data[key]
		if !found {
			reply(404, notFound)
			return
		}
		reply(200, fmt.Sprintf(`{"status":"OK","key":%q,"value":%q,%s}`, key, base64.StdEncoding.EncodeToString(v), ok))
	case isKV && r.Method == http.MethodDelete:
		delete(s.data, key)
		reply(200, `{"status":"OK",`+ok+`}`)
	case r.URL.Path == "/v1/scan":
		q := r.URL.Query()
		var items []string
		for _, k := range []string{"a", "b", "c"} {
			if v, found := s.data[k]; found && k >= q.Get("start") && k < q.Get("end") {
				items = append(items, fmt.Sprintf(`{"key":%q,"value":%q}`, k, base64.StdEncoding.EncodeToString(v)))
			}
		}
		reply(200, fmt.Sprintf(`{"status":"OK","items":[%s],"count":%d,"observedPartitions":[{"partitionId":0,"epoch":0}],%s}`,
			strings.Join(items, ","), len(items), ok))
	default:
		reply(400, fmt.Sprintf(`{"status":"ERROR","code":"INVALID_REQUEST","message":"x","retryable":false,%s}`, ok))
	}
}

func newKV(t *testing.T) (*kvServer, *Client, *Trace) {
	t.Helper()
	s := &kvServer{data: map[string][]byte{}}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	tr := NewTrace("CP1-API-001", 12345, "run-test")
	ids, err := NewRequestIDs("CP1-API-001", 12345)
	if err != nil {
		t.Fatal(err)
	}
	return s, NewClient(endpoints{srv.URL}, tr, ids, "main"), tr
}

func TestClientDotKeysReachHandlerUnchanged(t *testing.T) {
	s, cl, _ := newKV(t)
	ctx := context.Background()
	for _, key := range []string{".", ".."} {
		if err := cl.Put(ctx, key, []byte{0xff}).Expect(200, ""); err != nil {
			t.Fatal(err)
		}
		res := cl.Get(ctx, key)
		if err := res.Expect(200, ""); err != nil {
			t.Fatal(err)
		}
		if !res.Found || !bytes.Equal(res.Value, []byte{0xff}) {
			t.Fatalf("GET %q = %v %v", key, res.Found, res.Value)
		}
		if err := cl.Delete(ctx, key).Expect(200, ""); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"PUT /v1/kv/.", "GET /v1/kv/.", "DELETE /v1/kv/.", "PUT /v1/kv/..", "GET /v1/kv/..", "DELETE /v1/kv/.."}
	if strings.Join(s.paths, "|") != strings.Join(want, "|") {
		t.Fatalf("paths = %v", s.paths)
	}
}

func TestClientDeterministicRequestIDsAndValues(t *testing.T) {
	_, cl, tr := newKV(t)
	ctx := context.Background()
	empty := cl.Put(ctx, "a", []byte{})
	if empty.RequestID != "CP1-API-001.12345.0" || empty.Index != 0 {
		t.Fatalf("first id %q index %d", empty.RequestID, empty.Index)
	}
	got := cl.Get(ctx, "a")
	if err := got.Expect(200, ""); err != nil {
		t.Fatal(err)
	}
	if got.RequestID != "CP1-API-001.12345.1" || !got.Found || got.Value == nil || len(got.Value) != 0 {
		t.Fatalf("empty value: id %q found %v value %#v", got.RequestID, got.Found, got.Value)
	}
	if err := cl.Get(ctx, "missing").Expect(404, "NOT_FOUND"); err != nil {
		t.Fatal(err)
	}
	// Admin calls do not consume operation indexes.
	cl.Ready(ctx)
	if res := cl.Get(ctx, "a"); res.RequestID != "CP1-API-001.12345.3" {
		t.Fatalf("id after admin call %q", res.RequestID)
	}
	// A reserved ID keeps its index; a reused ID is not sent.
	id, index := cl.ids.Reserve()
	res := cl.Call(ctx, GetRequest("a").WithRequestID(id))
	if res.Index != index || res.Outcome != OutcomeResponse {
		t.Fatalf("reserved: index %d outcome %s", res.Index, res.Outcome)
	}
	if res := cl.Call(ctx, GetRequest("a").WithRequestID(id)); res.Outcome != OutcomeNotSent {
		t.Fatalf("reused id outcome %s", res.Outcome)
	}
	// Every public call is in the trace with its index.
	indexes := 0
	for _, e := range tr.Events() {
		if e.Kind == EventHTTPInvoke && e.HTTP.Index != nil {
			indexes++
		}
	}
	if indexes != 5 {
		t.Fatalf("traced public invocations with index = %d, want 5", indexes)
	}
}

func TestClientScanDecoding(t *testing.T) {
	_, cl, _ := newKV(t)
	ctx := context.Background()
	cl.Put(ctx, "a", []byte("A"))
	cl.Put(ctx, "b", []byte{0, 1})
	cl.Put(ctx, "c", []byte("C"))
	res := cl.Scan(ctx, "a", "c", 10)
	if err := res.Expect(200, ""); err != nil {
		t.Fatal(err)
	}
	if len(res.Items) != 2 || res.Items[0].Key != "a" || !bytes.Equal(res.Items[1].Value, []byte{0, 1}) {
		t.Fatalf("items = %+v", res.Items)
	}
}

func TestClientEnvelopeChecks(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(h http.Header, body string) string
		want   string
	}{
		{"cache-control", func(h http.Header, b string) string { h.Del("Cache-Control"); return b }, "Cache-Control"},
		{"content-type", func(h http.Header, b string) string { h.Set("Content-Type", "text/plain"); return b }, "Content-Type"},
		{"partition", func(h http.Header, b string) string { return strings.Replace(b, `"partitionId":0,`, "", 1) }, "partitionId"},
		{"epoch", func(h http.Header, b string) string { return strings.Replace(b, `"epoch":0`, `"epoch":3`, 1) }, "epoch"},
		{"request-id", func(h http.Header, b string) string {
			return strings.Replace(b, `"requestId":"CP1`, `"requestId":"XX`, 1)
		}, "requestId"},
		{"value-newline", func(h http.Header, b string) string {
			return strings.Replace(b, `"value":"/w=="`, `"value":"/w\n=="`, 1)
		}, "line break"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, cl, _ := newKV(t)
			s.data["k"] = []byte{0xff}
			s.mutate = tc.mutate
			res := cl.Get(context.Background(), "k")
			if res.CheckErr == nil || !strings.Contains(res.CheckErr.Error(), tc.want) {
				t.Fatalf("CheckErr = %v, want mention of %q", res.CheckErr, tc.want)
			}
			if res.Expect(200, "") == nil {
				t.Fatal("Expect passed a broken envelope")
			}
		})
	}
}

func TestClientWrongCodeForStatus(t *testing.T) {
	s, cl, _ := newKV(t)
	s.mutate = func(h http.Header, b string) string { return strings.Replace(b, "NOT_FOUND", "STORAGE_IO", 1) }
	res := cl.Get(context.Background(), "missing")
	if res.CheckErr == nil {
		t.Fatal("STORAGE_IO with 404 accepted")
	}
}

// The public port never answers 409 in CP1: maintenance is serialized
// (CLAUDE.md §11) and MAINTENANCE_CONFLICT belongs only to the admin
// maintenance calls of §23.
func TestClientPublicConflictRejected(t *testing.T) {
	s, cl, _ := newKV(t)
	s.mutate = func(h http.Header, b string) string {
		return strings.Replace(b, "NOT_FOUND", "MAINTENANCE_CONFLICT", 1)
	}
	s.status = func(status int) int {
		if status == 404 {
			return 409
		}
		return status
	}
	res := cl.Get(context.Background(), "missing")
	if res.HTTPStatus != 409 {
		t.Fatalf("HTTP status %d, want the forged 409", res.HTTPStatus)
	}
	if res.CheckErr == nil || !strings.Contains(res.CheckErr.Error(), "409") {
		t.Fatalf("CheckErr = %v, want rejection of HTTP 409 on the public port", res.CheckErr)
	}
}

func TestClientOmittedAndInvalidRequestID(t *testing.T) {
	s, cl, _ := newKV(t)
	ctx := context.Background()
	req := GetRequest("k")
	req.OmitRequestID = true
	if res := cl.Call(ctx, req); res.Expect(404, "NOT_FOUND") != nil || res.RequestID != "" {
		t.Fatalf("omitted id: %v %q", res.CheckErr, res.RequestID)
	}
	if res := cl.Call(ctx, GetRequest("k").WithRequestID("bad id!")); res.Expect(404, "NOT_FOUND") != nil {
		t.Fatalf("invalid id: %v", res.CheckErr)
	}
	// A server that echoes the invalid value is caught.
	s.mutate = func(h http.Header, b string) string { return strings.Replace(b, `"srv-1"`, `"bad id!"`, 1) }
	if res := cl.Call(ctx, GetRequest("k").WithRequestID("bad id!")); res.CheckErr == nil {
		t.Fatal("echo of an invalid id accepted")
	}
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	ids, _ := NewRequestIDs("CP1-API-001", 1)
	cl := NewClient(endpoints{srv.URL}, NewTrace("CP1-API-001", 1, "r"), ids, "")
	res := cl.Get(context.Background(), "..")
	if res.Outcome != OutcomeResponse || res.HTTPStatus != http.StatusTemporaryRedirect || hits.Load() != 1 {
		t.Fatalf("outcome %s status %d hits %d", res.Outcome, res.HTTPStatus, hits.Load())
	}
	if res.CheckErr == nil {
		t.Fatal("a 307 passed the public checks")
	}
}

func TestClientTimeoutAndNoResponseAreOutcomes(t *testing.T) {
	var hits atomic.Int32
	unblock := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/v1/kv/slow" {
			<-unblock
			return
		}
		hj, _ := w.(http.Hijacker)
		conn, _, _ := hj.Hijack()
		conn.Close()
	}))
	defer srv.Close()
	defer close(unblock)
	ids, _ := NewRequestIDs("CP1-WAL-005", 1)
	cl := NewClient(endpoints{srv.URL}, NewTrace("CP1-WAL-005", 1, "r"), ids, "")

	req := GetRequest("slow")
	req.ClientTimeout = 100 * time.Millisecond
	if res := cl.Call(context.Background(), req); res.Outcome != OutcomeTimeout {
		t.Fatalf("slow: outcome %s (%s)", res.Outcome, res.Err)
	}
	res := cl.Get(context.Background(), "drop")
	if res.Outcome != OutcomeNoResponse {
		t.Fatalf("drop: outcome %s (%s)", res.Outcome, res.Err)
	}
	if hits.Load() != 2 {
		t.Fatalf("server saw %d requests, want 2 (no retry)", hits.Load())
	}
}

func TestClientAsyncRecordsSentBeforeRelease(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		fmt.Fprintf(w, `{"status":"OK","requestId":%q,"partitionId":0,"epoch":0}`, r.Header.Get("X-Request-Id"))
	}))
	defer srv.Close()
	ids, _ := NewRequestIDs("CP1-API-004", 7)
	tr := NewTrace("CP1-API-004", 7, "r")
	cl := NewClient(endpoints{srv.URL}, tr, ids, "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	p := cl.Send(ctx, PutRequest("alpha", []byte("B")))
	if err := p.WaitSent(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.Done():
		t.Fatal("call finished while the server held it")
	default:
	}
	tr.Note("", "release")
	close(release)
	if err := p.Wait().Expect(200, ""); err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, e := range tr.Events() {
		kinds = append(kinds, e.Kind)
	}
	want := []string{EventHTTPInvoke, EventHTTPSent, EventNote, EventHTTPComplete}
	if strings.Join(kinds, ",") != strings.Join(want, ",") {
		t.Fatalf("trace kinds = %v", kinds)
	}
	put := tr.Events()[0].HTTP
	if put.ValueLen == nil || *put.ValueLen != 1 || put.ValueSHA256 == "" || put.RequestID != "CP1-API-004.7.0" {
		t.Fatalf("invoke event = %+v", put)
	}
}

func TestDecodeValueStrict(t *testing.T) {
	for _, bad := range []string{"QQ", "QQ=\n=", "QR==", "Q Q=="} {
		if _, err := DecodeValue(bad); err == nil {
			t.Errorf("DecodeValue(%q) accepted", bad)
		}
	}
	v, err := DecodeValue("")
	if err != nil || v == nil || len(v) != 0 {
		t.Fatalf("empty: %#v %v", v, err)
	}
}
