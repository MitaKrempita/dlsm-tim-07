package httpapi

import (
	"context"
	"encoding/base64"
	"net/http"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/router"
)

// ClusterPublic connects validated public requests to the single-key router
// and to the distributed scan coordinator (CP2 §15, §25).
type ClusterPublic struct {
	Lifecycle func() string
	Router    *router.Router
	Scan      func(ctx context.Context, start, end string, limit int) (ScanResult, string)
}

type ScanResult struct {
	FailedPartitionIDs []uint32
	Items              []ScanEntry
	Epochs             [protocol.PartitionCount]uint64
}

type ScanEntry struct {
	Key   string
	Value []byte
}

func (h *publicHandler) lifecycle() string {
	if h.cluster != nil {
		return h.cluster.Lifecycle()
	}
	return h.store.Lifecycle()
}

func (h *publicHandler) routed(ctx context.Context, w http.ResponseWriter, id, op, key string, value []byte) outcome {
	res := h.cluster.Router.Route(ctx, id, op, key, value)
	if res.Code != protocol.CodeOK && res.Code != protocol.CodeCommitted {
		return clusterError(w, id, op, res, nil)
	}
	if op == http.MethodGet {
		writeJSON(w, http.StatusOK, id, true, getResponse{Status: "OK", RequestID: id, PartitionID: res.PartitionID, Epoch: res.Epoch, Key: key, Value: base64.StdEncoding.EncodeToString(res.Value)})
	} else {
		writeJSON(w, http.StatusOK, id, true, okResponse{Status: "OK", RequestID: id, PartitionID: res.PartitionID, Epoch: res.Epoch})
	}
	return outcome{operation: op, status: http.StatusOK, partitionID: uint64(res.PartitionID), epoch: res.Epoch}
}

func clusterError(w http.ResponseWriter, id, op string, res protocol.Response, failed []uint32) outcome {
	code := protocol.PublicCode(res.Code)
	status := protocol.HTTPStatus(code)
	if status < 400 {
		code, status = protocol.CodeInternalError, http.StatusInternalServerError
	}
	body := errorEnvelope{FailedPartitionIDs: failed, Status: "ERROR", RequestID: id, Code: code,
		Message: http.StatusText(status), Retryable: status == 409 || status == 503 || status == 504}
	if op != "SCAN" && res.Code != protocol.CodeInvalidPartition {
		body.PartitionID = &res.PartitionID
		if res.Epoch > 0 {
			body.Epoch = &res.Epoch
		}
	}
	writeJSON(w, status, id, true, body)
	return outcome{operation: op, status: status, code: code, partitionID: uint64(res.PartitionID), epoch: res.Epoch}
}

func (c *ClusterPublic) scan(ctx context.Context, w http.ResponseWriter, id, start, end string, limit int) outcome {
	var failed []uint32
	fail := func(code string) outcome { return clusterError(w, id, "SCAN", protocol.Response{Code: code}, failed) }
	if c.Scan == nil {
		return fail(protocol.CodePartitionUnavailable)
	}
	res, code := c.Scan(failpoint.WithRequestID(ctx, id), start, end, limit)
	failed = res.FailedPartitionIDs
	if ctx.Err() != nil {
		return fail(protocol.CodeDeadlineExceeded)
	}
	if code != "" {
		return fail(code)
	}
	if len(failed) > 0 {
		return fail(protocol.CodePartitionUnavailable)
	}
	if len(res.Items) > limit {
		return fail(protocol.CodePartitionDataMismatch)
	}
	type observed struct {
		PartitionID int    `json:"partitionId"`
		Epoch       uint64 `json:"epoch"`
	}
	body := struct {
		Status    string                            `json:"status"`
		RequestID string                            `json:"requestId"`
		Items     []scanItem                        `json:"items"`
		Count     int                               `json:"count"`
		Observed  [protocol.PartitionCount]observed `json:"observedPartitions"`
	}{Status: "OK", RequestID: id, Count: len(res.Items), Items: make([]scanItem, len(res.Items))}
	for i, epoch := range res.Epochs {
		if epoch == 0 {
			failed = append(failed, uint32(i))
		}
		body.Observed[i] = observed{i, epoch}
	}
	if len(failed) > 0 {
		return fail(protocol.CodePartitionUnavailable)
	}
	for i, item := range res.Items {
		if i > 0 && res.Items[i-1].Key == item.Key {
			return fail(protocol.CodeDuplicatePartitionKey)
		}
		if !validKey(item.Key) || item.Key < start || item.Key >= end || len(item.Value) > record.MaxValueLen || i > 0 && res.Items[i-1].Key > item.Key {
			return fail(protocol.CodePartitionDataMismatch)
		}
		body.Items[i] = scanItem{Key: item.Key, Value: base64.StdEncoding.EncodeToString(item.Value)}
	}
	if ctx.Err() != nil {
		return fail(protocol.CodeDeadlineExceeded)
	}
	writeJSON(w, http.StatusOK, id, true, body)
	return outcome{operation: "SCAN", status: http.StatusOK}
}
