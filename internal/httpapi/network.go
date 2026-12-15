package httpapi

import (
	"net/http"

	"dlsm/internal/failpoint"
)

const (
	networkRulesPath   = "/admin/v1/network-rules"
	opNetworkGet       = "NETWORK_RULE_GET"
	opNetworkPut       = "NETWORK_RULE_PUT"
	opNetworkDelete    = "NETWORK_RULE_DELETE"
	opNetworkDeleteAll = "NETWORK_RULE_DELETE_ALL"
)

func networkRoute(method, token string) (adminRoute, *apiError) {
	rt := adminRoute{testOnly: true, hasToken: true, token: token}
	switch method {
	case http.MethodGet:
		rt.op = opNetworkGet
	case http.MethodPut:
		rt.op = opNetworkPut
	case http.MethodDelete:
		rt.op = opNetworkDelete
	default:
		return adminRoute{}, invalidRequest("Unsupported method for network rules.")
	}
	return rt, nil
}

// The common admin dispatcher has already validated TEST_MODE, headers
// and token. Standalone has no outbound cluster transport (PI §22).
func (h *adminHandler) networkControl(w http.ResponseWriter, r *http.Request, requestID string, rt adminRoute) *apiError {
	if h.network == nil {
		return invalidRequest("Network rules require a cluster transport.")
	}
	switch rt.op {
	case opNetworkGet:
		writeJSON(w, http.StatusOK, requestID, false, h.network.Get(rt.token))
	case opNetworkPut:
		body, e := readAdminBody(w, r)
		if e != nil {
			return e
		}
		status, err := h.network.Put(rt.token, body)
		if err != nil {
			return invalidRequest(err.Error())
		}
		writeJSON(w, http.StatusOK, requestID, false, status)
	case opNetworkDelete:
		writeJSON(w, http.StatusOK, requestID, false, tokenDeleteBody{
			ProtocolVersion: protocolVersion, Token: rt.token, State: failpoint.StateUnknown, Deleted: h.network.Delete(rt.token),
		})
	case opNetworkDeleteAll:
		h.network.DeleteAll()
		writeJSON(w, http.StatusOK, requestID, false, okBody{ProtocolVersion: protocolVersion, Status: "OK"})
	}
	return nil
}
