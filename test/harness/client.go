// Owner: Fića.
//
// client.go is the only HTTP client scenarios use (docs/tim/fica.md, item
// 10). Its rules come from spec §29 ("Zajednička pravila") and CLAUDE.md
// §10-K16, K17 and I1:
//
//   - URLs are built by string concatenation, so keys "." and ".." reach
//     the server unchanged; path.Join and url.JoinPath would drop them.
//   - Keep-alive is off and redirects are not followed, so the Go transport
//     never resends a request on its own and a 3xx stays visible.
//   - A call that ends without a complete response is an outcome
//     (TIMEOUT or NO_RESPONSE), not a test error: the scenario classifies it
//     by the last proven boundary (spec §9.3, CLAUDE.md §10-K3).
//   - Every public response is checked: HTTP status against the error code,
//     Content-Type, Cache-Control: no-store, partitionId 0, epoch 0 and the
//     echoed requestId. Values come back as decoded bytes.
//   - Send is asynchronous and records when the request bytes were written,
//     so a scenario can prove a second call was issued while the first one
//     is paused on a failpoint.

package harness

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Port selects the listener of an instance a request goes to.
type Port int

const (
	// PublicPort is the KV API (8080 in the container).
	PublicPort Port = iota
	// AdminPort is health, status, maintenance and failpoints (8082).
	AdminPort
	// PeerPort carries internal cluster envelopes (8081).
	PeerPort
)

func (p Port) String() string {
	if p == PeerPort {
		return "peer"
	}
	if p == AdminPort {
		return "admin"
	}
	return "public"
}

// Endpoints gives the base URLs ("http://host:port") of one instance.
// Runtime implementations satisfy it.
type Endpoints interface {
	PublicBaseURL() string
	AdminBaseURL() string
}

// Outcome is what the client learned about one call.
type Outcome string

const (
	// OutcomeResponse: a complete HTTP response was read.
	OutcomeResponse Outcome = "RESPONSE"
	// OutcomeTimeout: the client deadline expired first.
	OutcomeTimeout Outcome = "TIMEOUT"
	// OutcomeNoResponse: the connection failed or closed without a full
	// response (refused, reset, EOF, process killed).
	OutcomeNoResponse Outcome = "NO_RESPONSE"
	// OutcomeNotSent: the harness refused to send (reused request ID or a
	// request it could not build). The server never saw it.
	OutcomeNotSent Outcome = "NOT_SENT"
)

// Operation labels used in the trace and for response checks.
const (
	OpPut    = "PUT"
	OpGet    = "GET"
	OpDelete = "DELETE"
	OpScan   = "SCAN"
)

// DefaultClientTimeout bounds a call whose Request has no ClientTimeout.
// It is longer than the largest server deadline (10 s, spec File 01 §17.3),
// so a server-side 504 arrives before the client gives up.
const DefaultClientTimeout = 15 * time.Second

// maxResponseBytes bounds a response body read; a full 1000-item scan of
// maximum values is far below it.
const maxResponseBytes = 512 << 20

// Request is one HTTP call. Path is the raw path and query, appended to the
// base URL as is and never cleaned.
type Request struct {
	Port   Port
	Method string
	Path   string
	Body   []byte
	// Op labels the call in the trace; OpGet and OpScan also enable the
	// response body checks for those operations.
	Op string
	// Key is the key a GET expects back; Value is the PUT value, traced as
	// length and SHA-256 only.
	Key   string
	Value []byte
	// RequestID is sent verbatim when set. When empty, a public call gets
	// the next deterministic ID and an admin call sends none. A RequestID
	// that is not valid is an intentional bad header: the check then
	// expects a server-assigned requestId instead of an echo.
	RequestID     string
	OmitRequestID bool
	// TimeoutMs, when non-zero, is sent as X-Request-Timeout-Ms.
	TimeoutMs int
	// Header adds or overrides request headers.
	Header http.Header
	// ClientTimeout bounds the whole call; 0 means DefaultClientTimeout.
	ClientTimeout time.Duration

	quiet bool // polling calls are not traced
}

// WithRequestID returns a copy of r that sends id.
func (r Request) WithRequestID(id string) Request {
	r.RequestID = id
	return r
}

// WithTimeoutMs returns a copy of r that sends X-Request-Timeout-Ms.
func (r Request) WithTimeoutMs(ms int) Request {
	r.TimeoutMs = ms
	return r
}

// Item is one decoded scan item.
type Item struct {
	Key   string
	Value []byte
}

// PartitionEpoch is one entry of observedPartitions.
type PartitionEpoch struct {
	PartitionID int64 `json:"partitionId"`
	Epoch       int64 `json:"epoch"`
}

// Partition zero is a real member of a scan, never a default for an
// omitted identity.
func (p *PartitionEpoch) UnmarshalJSON(raw []byte) error {
	var fields struct {
		PartitionID *int64 `json:"partitionId"`
		Epoch       *int64 `json:"epoch"`
	}
	if json.Unmarshal(raw, &fields) != nil || fields.PartitionID == nil || fields.Epoch == nil {
		return errors.New("invalid observed partition")
	}
	p.PartitionID, p.Epoch = *fields.PartitionID, *fields.Epoch
	return nil
}

type scanItem struct {
	Key   *string `json:"key"`
	Value *string `json:"value"`
}

// Envelope is the decoded common response envelope (spec File 01 §18).
// Pointers distinguish a missing field from its zero value.
type Envelope struct {
	Status             string            `json:"status"`
	Code               string            `json:"code"`
	Message            *string           `json:"message"`
	RequestID          *string           `json:"requestId"`
	Retryable          *bool             `json:"retryable"`
	PartitionID        *int64            `json:"partitionId"`
	Epoch              *int64            `json:"epoch"`
	Key                *string           `json:"key"`
	Value              *string           `json:"value"`
	Items              *[]scanItem       `json:"items"`
	Count              *int              `json:"count"`
	ObservedPartitions *[]PartitionEpoch `json:"observedPartitions"`
	FailedPartitionIDs []uint32          `json:"failedPartitionIds,omitempty"`
}

// Result is everything the client learned about one call.
type Result struct {
	Call      int
	Op        string
	Port      Port
	Index     int    // operation index of a generated or reserved ID, else -1
	RequestID string // the X-Request-Id sent, "" when none

	Outcome    Outcome
	Err        string // transport error when Outcome is not RESPONSE
	HTTPStatus int
	Header     http.Header
	Body       []byte
	Envelope   Envelope

	// Found and Value are set for a successful GET; Value is never nil
	// then, so an empty value is distinguishable from absence.
	Found bool
	Value []byte
	// Items holds a successful SCAN in response order.
	Items []Item

	// CheckErr lists every envelope rule the response broke.
	CheckErr error
	Duration time.Duration
}

// Expect returns nil only for a complete response that passed the
// envelope checks and has the given HTTP status and, when code is not
// empty, the given error code.
func (r *Result) Expect(status int, code string) error {
	if r.Outcome != OutcomeResponse {
		return fmt.Errorf("%s %s: outcome %s: %s", r.Op, r.RequestID, r.Outcome, r.Err)
	}
	if r.CheckErr != nil {
		return fmt.Errorf("%s %s: %w", r.Op, r.RequestID, r.CheckErr)
	}
	if r.HTTPStatus != status {
		return fmt.Errorf("%s %s: HTTP %d %s, want %d %s", r.Op, r.RequestID, r.HTTPStatus, r.Envelope.Code, status, code)
	}
	if code != "" && r.Envelope.Code != code {
		return fmt.Errorf("%s %s: code %q, want %q", r.Op, r.RequestID, r.Envelope.Code, code)
	}
	return nil
}

// Pending is an asynchronous call.
type Pending struct {
	sent     chan struct{}
	sentOnce sync.Once
	done     chan struct{}
	res      *Result
}

// Sent is closed once all request bytes were written to the connection.
func (p *Pending) Sent() <-chan struct{} { return p.sent }

// Done is closed when the call has its Result.
func (p *Pending) Done() <-chan struct{} { return p.done }

// WaitSent blocks until the request was written. It fails if the call
// ended without writing it or ctx ends first.
func (p *Pending) WaitSent(ctx context.Context) error {
	select {
	case <-p.sent:
		return nil
	case <-p.done:
		select {
		case <-p.sent:
			return nil
		default:
		}
		return fmt.Errorf("harness: %s %s ended before it was written: %s %s", p.res.Op, p.res.RequestID, p.res.Outcome, p.res.Err)
	case <-ctx.Done():
		return fmt.Errorf("harness: waiting for the request to be written: %w", ctx.Err())
	}
}

// Wait returns the Result. Every call is bounded by its client timeout, so
// Wait returns.
func (p *Pending) Wait() *Result {
	<-p.done
	return p.res
}

// Client sends the requests of one scenario (sub)case to one instance.
type Client struct {
	ep      Endpoints
	cluster *ClusterEndpoints
	hc      *http.Client
	trace   *Trace
	ids     *RequestIDs
	subcase string
}

// NewClient returns a client for ep that records into trace and takes
// public request IDs from ids.
func NewClient(ep Endpoints, trace *Trace, ids *RequestIDs, subcase string) *Client {
	transport := &http.Transport{
		Proxy:              nil,
		DisableKeepAlives:  true,
		DisableCompression: true,
		DialContext:        (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
	}
	return &Client{
		ep: ep,
		hc: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		trace:   trace,
		ids:     ids,
		subcase: subcase,
	}
}

// Call sends req and waits for its Result.
func (c *Client) Call(ctx context.Context, req Request) *Result {
	return c.Send(ctx, req).Wait()
}

// Send starts req and returns at once. The invoke event is recorded before
// Send returns, so the trace order of invocations is the caller's order.
func (c *Client) Send(ctx context.Context, req Request) *Pending {
	p := &Pending{sent: make(chan struct{}), done: make(chan struct{})}
	res := &Result{Call: c.trace.nextCall(), Op: req.Op, Port: req.Port, Index: -1}
	p.res = res

	notSent := func(err error) *Pending {
		res.Outcome = OutcomeNotSent
		res.Err = err.Error()
		c.traceComplete(req, res)
		close(p.done)
		return p
	}

	switch {
	case req.OmitRequestID:
	case req.RequestID != "":
		res.RequestID = req.RequestID
		// A peer retry preserves the original request ID (CP2 §31.2).
		if req.Port != PeerPort && ValidRequestID(req.RequestID) {
			index, err := c.ids.claim(req.RequestID)
			if err != nil {
				return notSent(err)
			}
			res.Index = index
		}
	case req.Port == PublicPort:
		id, index, err := c.ids.nextID()
		res.RequestID, res.Index = id, index
		if err != nil {
			return notSent(err)
		}
	}

	base := c.ep.PublicBaseURL()
	switch req.Port {
	case AdminPort:
		base = c.ep.AdminBaseURL()
	case PeerPort:
		if c.cluster == nil {
			return notSent(errors.New("harness: peer port requires cluster endpoints"))
		}
		base = c.cluster.PeerURL
	case PublicPort:
		if base == "" {
			return notSent(errors.New("harness: node has no public port"))
		}
	}
	timeout := req.ClientTimeout
	if timeout <= 0 {
		timeout = DefaultClientTimeout
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	callCtx = httptrace.WithClientTrace(callCtx, &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err != nil {
				return
			}
			p.sentOnce.Do(func() {
				if !req.quiet {
					ev := &HTTPEvent{Call: res.Call, RequestID: res.RequestID, Port: req.Port.String(),
						Op: req.Op, Method: req.Method, Path: req.Path}
					c.clusterTrace(ev, req, nil)
					c.trace.add(Event{Kind: EventHTTPSent, Subcase: c.subcase, HTTP: ev})
				}
				close(p.sent)
			})
		},
	})
	var body io.Reader
	if req.Body != nil {
		body = bytes.NewReader(req.Body)
	}
	hreq, err := http.NewRequestWithContext(callCtx, req.Method, base+req.Path, body)
	if err != nil {
		cancel()
		return notSent(err)
	}
	if req.Body != nil {
		hreq.Header.Set("Content-Type", "application/json")
	}
	if res.RequestID != "" {
		hreq.Header.Set("X-Request-Id", res.RequestID)
	}
	if req.TimeoutMs != 0 {
		hreq.Header.Set("X-Request-Timeout-Ms", fmt.Sprint(req.TimeoutMs))
	}
	for name, values := range req.Header {
		hreq.Header[http.CanonicalHeaderKey(name)] = values
	}

	if !req.quiet {
		ev := c.httpEvent(req, res)
		c.trace.add(Event{Kind: EventHTTPInvoke, Subcase: c.subcase, HTTP: ev})
	}

	go func() {
		defer close(p.done)
		defer cancel()
		start := time.Now()
		resp, err := c.hc.Do(hreq)
		if err == nil {
			var data []byte
			data, err = io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
			resp.Body.Close()
			if err == nil {
				res.Outcome = OutcomeResponse
				res.HTTPStatus = resp.StatusCode
				res.Header = resp.Header
				res.Body = data
				switch req.Port {
				case PublicPort:
					res.CheckErr = checkPublic(req, res, c.cluster != nil)
				case PeerPort:
					res.CheckErr = c.checkPeer(req, res)
				default:
					res.CheckErr = checkAdmin(res)
				}
			}
		}
		if err != nil {
			res.Outcome = classify(err)
			res.Err = err.Error()
		}
		res.Duration = time.Since(start)
		c.traceComplete(req, res)
	}()
	return p
}

func classify(err error) Outcome {
	if errors.Is(err, context.DeadlineExceeded) {
		return OutcomeTimeout
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return OutcomeTimeout
	}
	return OutcomeNoResponse
}

func (c *Client) httpEvent(req Request, res *Result) *HTTPEvent {
	ev := &HTTPEvent{
		Call: res.Call, RequestID: res.RequestID, Port: req.Port.String(),
		Op: req.Op, Method: req.Method, Path: req.Path, Key: req.Key, TimeoutMs: req.TimeoutMs,
	}
	if res.Index >= 0 {
		index := res.Index
		ev.Index = &index
	}
	if req.Op == OpPut {
		n := len(req.Value)
		ev.ValueLen = &n
		ev.ValueSHA256 = digest(req.Value)
	}
	c.clusterTrace(ev, req, res)
	return ev
}

func (c *Client) traceComplete(req Request, res *Result) {
	if req.quiet {
		return
	}
	ev := c.httpEvent(req, res)
	ev.ValueLen, ev.ValueSHA256 = nil, ""
	ev.Outcome = string(res.Outcome)
	ev.HTTPStatus = res.HTTPStatus
	ev.Code = res.Envelope.Code
	if res.Envelope.RequestID != nil {
		ev.ResponseID = *res.Envelope.RequestID
	}
	if res.Found {
		n := len(res.Value)
		ev.RespValueLen = &n
		ev.RespValueSHA256 = digest(res.Value)
	}
	if res.Items != nil {
		n := len(res.Items)
		ev.ItemCount = &n
	}
	ev.Error = res.Err
	if res.CheckErr != nil {
		ev.CheckError = res.CheckErr.Error()
	}
	ev.DurationMs = res.Duration.Milliseconds()
	c.trace.add(Event{Kind: EventHTTPComplete, Subcase: c.subcase, HTTP: ev})
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// publicCodes lists the error codes allowed for each public HTTP status
// (spec File 01 §18.7 restricted to CP1, CLAUDE.md §6). 409
// MAINTENANCE_CONFLICT is absent: it belongs only to admin maintenance (§23),
// so a 409 on the public port is an unexpected status.
var publicCodes = map[int][]string{
	400: {"INVALID_REQUEST", "VALUE_TOO_LARGE"},
	404: {"NOT_FOUND"},
	500: {"STORAGE_IO", "INTERNAL_ERROR"},
	503: {"NODE_NOT_READY"},
	504: {"DEADLINE_EXCEEDED"},
}

func isJSON(h http.Header) bool {
	mt, _, err := mime.ParseMediaType(h.Get("Content-Type"))
	return err == nil && mt == "application/json"
}

// checkPublic applies the public response rules of spec §29 and decodes
// GET and SCAN bodies.
func checkPublic(req Request, res *Result, cluster bool) error {
	var problems []string
	bad := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	if !isJSON(res.Header) {
		bad("Content-Type %q, want application/json", res.Header.Get("Content-Type"))
	}
	if cc := res.Header.Values("Cache-Control"); len(cc) != 1 || cc[0] != "no-store" {
		bad("Cache-Control %q, want no-store", cc)
	}
	if err := json.Unmarshal(res.Body, &res.Envelope); err != nil {
		bad("body is not a JSON object: %v", err)
		return errors.New(strings.Join(problems, "; "))
	}
	env := &res.Envelope

	if res.HTTPStatus == http.StatusOK {
		if env.Status != "OK" {
			bad("status %q with HTTP 200, want OK", env.Status)
		}
	} else {
		codes, known := publicCodes[res.HTTPStatus]
		if cluster {
			codes, known = clusterCodes[res.HTTPStatus]
		}
		switch {
		case !known:
			bad("unexpected HTTP status %d", res.HTTPStatus)
		case env.Status != "ERROR":
			bad("status %q with HTTP %d, want ERROR", env.Status, res.HTTPStatus)
		case !slices.Contains(codes, env.Code):
			bad("code %q not allowed with HTTP %d", env.Code, res.HTTPStatus)
		}
		if env.Message == nil {
			bad("error envelope without message")
		}
		if env.Retryable == nil {
			bad("error envelope without retryable")
		}
	}
	if cluster {
		checkClusterEnvelope(req, res, bad)
	} else {
		if env.PartitionID == nil || *env.PartitionID != 0 {
			bad("partitionId %s, want 0", showInt(env.PartitionID))
		}
		if env.Epoch == nil || *env.Epoch != 0 {
			bad("epoch %s, want 0", showInt(env.Epoch))
		}
	}
	switch {
	case env.RequestID == nil || *env.RequestID == "":
		bad("requestId missing")
	case ValidRequestID(res.RequestID):
		if *env.RequestID != res.RequestID {
			bad("requestId %q, sent %q", *env.RequestID, res.RequestID)
		}
	default:
		// Header omitted or intentionally invalid: the server assigns one
		// and must never echo the invalid value (CLAUDE.md §10-I9).
		if *env.RequestID == res.RequestID || !ValidRequestID(*env.RequestID) {
			bad("requestId %q after an omitted or invalid X-Request-Id %q", *env.RequestID, res.RequestID)
		}
	}

	if res.HTTPStatus == http.StatusOK {
		switch req.Op {
		case OpGet:
			checkGet(req, res, bad)
		case OpScan:
			checkScan(res, bad, cluster)
		}
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

func checkGet(req Request, res *Result, bad func(string, ...any)) {
	env := &res.Envelope
	if env.Key == nil || *env.Key != req.Key {
		bad("key %v, want %q", showString(env.Key), req.Key)
	}
	if env.Value == nil {
		bad("GET value missing or null")
		return
	}
	v, err := DecodeValue(*env.Value)
	if err != nil {
		bad("GET value: %v", err)
		return
	}
	res.Found, res.Value = true, v
}

func checkScan(res *Result, bad func(string, ...any), cluster bool) {
	env := &res.Envelope
	if env.Items == nil {
		bad("items missing or null")
		return
	}
	items := make([]Item, 0, len(*env.Items))
	for i, it := range *env.Items {
		if it.Key == nil || it.Value == nil {
			bad("item %d without key or value", i)
			continue
		}
		v, err := DecodeValue(*it.Value)
		if err != nil {
			bad("item %d value: %v", i, err)
			continue
		}
		if n := len(items); n > 0 && items[n-1].Key >= *it.Key {
			bad("item %d key %q not after %q", i, *it.Key, items[n-1].Key)
		}
		items = append(items, Item{Key: *it.Key, Value: v})
	}
	res.Items = items
	if env.Count == nil || *env.Count != len(*env.Items) {
		bad("count %v, items %d", env.Count, len(*env.Items))
	}
	if cluster {
		checkObservedPartitions(env.ObservedPartitions, bad)
	} else if env.ObservedPartitions == nil || len(*env.ObservedPartitions) != 1 ||
		(*env.ObservedPartitions)[0] != (PartitionEpoch{}) {
		bad("observedPartitions %v, want [{0 0}]", env.ObservedPartitions)
	}
}

// checkAdmin requires a JSON body; admin success bodies have no common
// envelope (spec §23, §24), but errors do, so the code is decoded.
func checkAdmin(res *Result) error {
	if !isJSON(res.Header) {
		return fmt.Errorf("Content-Type %q, want application/json", res.Header.Get("Content-Type"))
	}
	if !json.Valid(res.Body) {
		return errors.New("body is not valid JSON")
	}
	_ = json.Unmarshal(res.Body, &res.Envelope) // not every admin body is an object
	return nil
}

// DecodeValue decodes a response value: standard Base64 with padding,
// canonical, no line breaks (CLAUDE.md §10-I6). The result is never nil.
func DecodeValue(s string) ([]byte, error) {
	if strings.ContainsAny(s, "\r\n") {
		return nil, errors.New("value contains a line break")
	}
	v, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, err
	}
	if v == nil {
		v = []byte{}
	}
	return v, nil
}

func showInt(p *int64) string {
	if p == nil {
		return "missing"
	}
	return fmt.Sprint(*p)
}

func showString(p *string) string {
	if p == nil {
		return "missing"
	}
	return fmt.Sprintf("%q", *p)
}

// PutRequest is PUT /v1/kv/{key} with body {"value":"<Base64>"}.
func PutRequest(key string, value []byte) Request {
	body := `{"value":"` + base64.StdEncoding.EncodeToString(value) + `"}`
	return Request{Port: PublicPort, Method: http.MethodPut, Path: "/v1/kv/" + key,
		Body: []byte(body), Op: OpPut, Key: key, Value: value}
}

// GetRequest is GET /v1/kv/{key}.
func GetRequest(key string) Request {
	return Request{Port: PublicPort, Method: http.MethodGet, Path: "/v1/kv/" + key, Op: OpGet, Key: key}
}

// DeleteRequest is DELETE /v1/kv/{key}.
func DeleteRequest(key string) Request {
	return Request{Port: PublicPort, Method: http.MethodDelete, Path: "/v1/kv/" + key, Op: OpDelete, Key: key}
}

// ScanRequest is GET /v1/scan?start=&end=&limit=. Valid keys need no
// escaping; QueryEscape keeps them unchanged.
func ScanRequest(start, end string, limit int) Request {
	path := "/v1/scan?start=" + url.QueryEscape(start) + "&end=" + url.QueryEscape(end) +
		"&limit=" + fmt.Sprint(limit)
	return Request{Port: PublicPort, Method: http.MethodGet, Path: path, Op: OpScan}
}

// Put sends PutRequest and waits.
func (c *Client) Put(ctx context.Context, key string, value []byte) *Result {
	return c.Call(ctx, PutRequest(key, value))
}

// Get sends GetRequest and waits.
func (c *Client) Get(ctx context.Context, key string) *Result {
	return c.Call(ctx, GetRequest(key))
}

// Delete sends DeleteRequest and waits.
func (c *Client) Delete(ctx context.Context, key string) *Result {
	return c.Call(ctx, DeleteRequest(key))
}

// Scan sends ScanRequest and waits.
func (c *Client) Scan(ctx context.Context, start, end string, limit int) *Result {
	return c.Call(ctx, ScanRequest(start, end, limit))
}
