package httpapi

import (
	"context"
	"errors"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/stats"
	"dlsm/internal/transport"
)

func TestNetworkControls(t *testing.T) {
	var rules transport.Rules
	engine := newFakeEngine()
	makeAdmin := func(testMode bool) *adminHarness {
		return &adminHarness{t: t, h: NewAdmin(AdminConfig{
			Status: engine, Maintenance: engine, Stats: stats.New(), TestMode: testMode,
			Failpoints: failpoint.New(failpoint.Options{TestMode: testMode}), NetworkRules: &rules,
		})}
	}
	const path = networkRulesPath + "/test"
	const rule = `{"action":"REJECT","requestId":"get-1"}`
	for _, h := range []*adminHarness{makeAdmin(false), newAdminHarness(t, true)} {
		for _, method := range []string{"PUT", "GET", "DELETE"} {
			if res := h.do(method, path, rule, nil); res.status != 400 || res.str("code") != "INVALID_REQUEST" {
				t.Fatal(res)
			}
		}
	}
	h := makeAdmin(true)
	for _, bad := range []string{"catalog", "bad/id", "..", ""} {
		if res := h.do("PUT", networkRulesPath+"/"+bad, rule, nil); res.status != 400 {
			t.Fatal(bad, res)
		}
	}
	if res := h.do("PUT", path, rule, nil); res.str("state") != "ARMED" {
		t.Fatal(res)
	}
	if res := h.do("PUT", path, `{"action":"UNKNOWN"}`, nil); res.status != 400 {
		t.Fatal(res)
	}
	client := transport.New(map[string]string{"storage-1": "http://storage-1:8081"}, &rules)
	_, err := client.Do(context.Background(), protocol.Request{MessageType: protocol.RoutedGet, TargetNodeID: "storage-1", RequestID: "get-1"})
	if !errors.Is(err, transport.ErrRejected) {
		t.Fatal(err)
	}
	res := h.do("GET", path, "", nil)
	if res.str("state") != "EXHAUSTED" || res.str("action") != "REJECT" || string(res.body["triggerCount"]) != "1" || res.str("lastMessageId") == "" {
		t.Fatal(res)
	}
	if res := h.do("DELETE", path, "", nil); res.str("state") != "UNKNOWN" || string(res.body["deleted"]) != "true" {
		t.Fatal(res)
	}
	if res := h.do("DELETE", path, "", nil); string(res.body["deleted"]) != "false" {
		t.Fatal(res)
	}
	h.do("PUT", path, rule, nil).wantOK(t)
	h.do("DELETE", networkRulesPath, "", nil).wantOK(t)
	if res := h.do("GET", path, "", nil); res.str("state") != "UNKNOWN" {
		t.Fatal(res)
	}
}
