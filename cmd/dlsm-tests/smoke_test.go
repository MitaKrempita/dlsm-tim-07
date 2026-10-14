package main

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
	"testing"

	"dlsm/test/scenarios"
)

// fakeKV answers PUT and GET of the public API from a map, with the
// envelope rules the harness client checks. It is a raw handler, like the
// real port 8080 (CLAUDE.md §10-I1).
type fakeKV struct {
	mu   sync.Mutex
	data map[string][]byte
	// ids records the X-Request-Id of every request in arrival order.
	ids []string
	// corrupt, if set, changes a stored value before GET returns it.
	corrupt func([]byte) []byte
	// notReady makes every request a 503 NODE_NOT_READY.
	notReady bool
}

func newFakeKV() *fakeKV { return &fakeKV{data: map[string][]byte{}} }

func (s *fakeKV) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := r.Header.Get("X-Request-Id")
	s.ids = append(s.ids, id)
	reply := func(status int, fields string) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		fmt.Fprintf(w, `{%s,"requestId":%q,"partitionId":0,"epoch":0}`, fields, id)
	}
	fail := func(status int, code string, retryable bool) {
		reply(status, fmt.Sprintf(`"status":"ERROR","code":%q,"message":"m","retryable":%t`, code, retryable))
	}
	if s.notReady {
		fail(http.StatusServiceUnavailable, "NODE_NOT_READY", true)
		return
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/v1/kv/")
	if !ok {
		fail(http.StatusBadRequest, "INVALID_REQUEST", false)
		return
	}
	switch r.Method {
	case http.MethodPut:
		var body struct {
			Value *string `json:"value"`
		}
		data, _ := io.ReadAll(r.Body)
		if json.Unmarshal(data, &body) != nil || body.Value == nil {
			fail(http.StatusBadRequest, "INVALID_REQUEST", false)
			return
		}
		v, err := base64.StdEncoding.Strict().DecodeString(*body.Value)
		if err != nil {
			fail(http.StatusBadRequest, "INVALID_REQUEST", false)
			return
		}
		s.data[key] = v
		reply(http.StatusOK, `"status":"OK"`)
	case http.MethodGet:
		v, found := s.data[key]
		if !found {
			fail(http.StatusNotFound, "NOT_FOUND", false)
			return
		}
		if s.corrupt != nil {
			v = s.corrupt(bytes.Clone(v))
		}
		reply(http.StatusOK, fmt.Sprintf(`"status":"OK","key":%q,"value":%q`, key, base64.StdEncoding.EncodeToString(v)))
	default:
		fail(http.StatusBadRequest, "INVALID_REQUEST", false)
	}
}

func runSmokeT(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(context.Background(), append([]string{"smoke"}, args...), &out, &errOut, scenarios.All(), testOptions(t))
	return code, out.String(), errOut.String()
}

func TestSmokePutThenGetPasses(t *testing.T) {
	kv := newFakeKV()
	srv := httptest.NewServer(kv)
	defer srv.Close()

	code, out, errOut := runSmokeT(t, "put", "--public-url", srv.URL, "--seed", "7")
	if code != 0 {
		t.Fatalf("put: exit %d, stderr %s", code, errOut)
	}
	if !strings.HasPrefix(out, "smoke put: OK ") {
		t.Fatalf("put stdout %q", out)
	}
	code, out, errOut = runSmokeT(t, "get", "--public-url", srv.URL+"/", "--seed", "7")
	if code != 0 {
		t.Fatalf("get: exit %d, stderr %s", code, errOut)
	}
	if !strings.HasPrefix(out, "smoke get: OK ") {
		t.Fatalf("get stdout %q", out)
	}
	want := []string{"smoke.7.0", "smoke.7.1"}
	if fmt.Sprint(kv.ids) != fmt.Sprint(want) {
		t.Fatalf("request ids %v, want %v", kv.ids, want)
	}
	plan := newSmokePlan(7)
	if !bytes.Equal(kv.data[plan.Key], plan.Value) {
		t.Fatal("the server did not store the planned value")
	}
}

func TestSmokePlanIsDeterministicAndBinary(t *testing.T) {
	a, b := newSmokePlan(12345), newSmokePlan(12345)
	if a.Key != b.Key || !bytes.Equal(a.Value, b.Value) || a.PutID != b.PutID || a.GetID != b.GetID {
		t.Fatal("same seed, different plan")
	}
	if c := newSmokePlan(12346); c.Key == a.Key && bytes.Equal(c.Value, a.Value) {
		t.Fatal("different seeds, same plan")
	}
	if a.PutID != "smoke.12345.0" || a.GetID != "smoke.12345.1" {
		t.Fatalf("ids %s %s", a.PutID, a.GetID)
	}
	if n := len(a.Value); n < 1024 || n > 4096 {
		t.Fatalf("value length %d", n)
	}
	textual := true
	for _, c := range a.Value {
		if c < 0x20 || c > 0x7e {
			textual = false
		}
	}
	if textual {
		t.Fatal("value has no non-text byte")
	}
}

func TestSmokeGetFailsOnDifferentBytes(t *testing.T) {
	kv := newFakeKV()
	kv.corrupt = func(v []byte) []byte { v[0] ^= 0x01; return v }
	srv := httptest.NewServer(kv)
	defer srv.Close()
	if code, _, errOut := runSmokeT(t, "put", "--public-url", srv.URL); code != 0 {
		t.Fatalf("put: exit %d, stderr %s", code, errOut)
	}
	code, out, errOut := runSmokeT(t, "get", "--public-url", srv.URL)
	if code != 1 || out != "" || !strings.Contains(errOut, "value differs") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errOut)
	}
}

func TestSmokeGetFailsOnMissingKey(t *testing.T) {
	srv := httptest.NewServer(newFakeKV())
	defer srv.Close()
	code, _, errOut := runSmokeT(t, "get", "--public-url", srv.URL)
	if code != 1 || !strings.Contains(errOut, "404") {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
}

func TestSmokeFailsWhenNotReady(t *testing.T) {
	kv := newFakeKV()
	kv.notReady = true
	srv := httptest.NewServer(kv)
	defer srv.Close()
	code, _, errOut := runSmokeT(t, "put", "--public-url", srv.URL)
	if code != 1 || !strings.Contains(errOut, "NODE_NOT_READY") {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
}

func TestSmokeFailsOnBrokenEnvelope(t *testing.T) {
	// A plain-text 200 (no JSON envelope) is not a successful PUT.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	defer srv.Close()
	code, out, errOut := runSmokeT(t, "put", "--public-url", srv.URL)
	if code != 1 || out != "" || !strings.Contains(errOut, "FAILED") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errOut)
	}
}

func TestSmokeNoServerIsNoResponse(t *testing.T) {
	srv := httptest.NewServer(newFakeKV())
	addr := srv.URL
	srv.Close()
	code, _, errOut := runSmokeT(t, "put", "--public-url", addr)
	if code != 1 || !strings.Contains(errOut, "NO_RESPONSE") {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
}

func TestSmokeUsage(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"post", "--public-url", "http://h:1"},
		{"put"},
		{"put", "--public-url", "https://h:1"},
		{"put", "--public-url", "http://h"},
		{"put", "--public-url", "http://h:1/v1"},
		{"put", "--public-url", "http://h:1", "--seed", "-1"},
		{"put", "--public-url", "http://h:1", "extra"},
		{"get", "--bogus"},
	} {
		if code, out, _ := runSmokeT(t, args...); code != 2 || out != "" {
			t.Errorf("%q: exit %d, stdout %q", args, code, out)
		}
	}
	if code, _, _ := runSmokeT(t, "--help"); code != 0 {
		t.Errorf("--help: exit %d", code)
	}
}
