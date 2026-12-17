package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
)

func (h *adminHandler) clusterMaintain(w http.ResponseWriter, r *http.Request, id, op string, received time.Time, timeoutMs int64) adminOutcome {
	st := h.cluster.Status()
	var p *uint32
	fail := func(code string) adminOutcome {
		return st.fail(w, id, op, p, &apiError{status: protocol.HTTPStatus(code), code: code, message: code,
			retryable: protocol.HTTPStatus(code) >= 503})
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query) != 1 || len(query["partitionId"]) != 1 {
		return fail(protocol.CodeInvalidPartition)
	}
	raw := query["partitionId"][0]
	id64, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || id64 >= protocol.PartitionCount {
		return fail(protocol.CodeInvalidPartition)
	}
	partitionID := uint32(id64)
	p = &partitionID
	if err := readEmptyOrObject(w, r); err != nil {
		return st.fail(w, id, op, p, err)
	}
	if h.cluster.Maintenance == nil {
		return fail(protocol.CodeNodeNotReady)
	}
	local, epoch, code := h.cluster.Maintenance(partitionID)
	if code != "" {
		return fail(code)
	}
	ctx, cancel := context.WithDeadline(r.Context(), received.Add(time.Duration(timeoutMs)*time.Millisecond))
	defer cancel()
	ctx = failpoint.WithPartitionID(failpoint.WithRequestID(ctx, id), int(partitionID))
	var body any
	if op == opFlush {
		var result FlushResult
		result, err = local.Flush(ctx)
		body = struct {
			NodeID      string `json:"nodeId"`
			PartitionID uint32 `json:"partitionId"`
			Epoch       uint64 `json:"epoch"`
			flushBody
		}{st.NodeID, partitionID, epoch, newFlushBody(result)}
	} else {
		var result CompactResult
		result, err = local.Compact(ctx)
		body = struct {
			NodeID         string `json:"nodeId"`
			PartitionID    uint32 `json:"partitionId"`
			Epoch          uint64 `json:"epoch"`
			TargetSequence int64  `json:"targetSequence"`
			compactBody
		}{st.NodeID, partitionID, epoch, result.TargetSequence, newCompactBody(result)}
	}
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
		return fail(protocol.CodeDeadlineExceeded)
	}
	if err != nil {
		return st.fail(w, id, op, p, engineAPIError(err, func() string { return st.Lifecycle }))
	}
	writeJSON(w, http.StatusOK, id, false, body)
	return adminOutcome{operation: op, status: http.StatusOK}
}
