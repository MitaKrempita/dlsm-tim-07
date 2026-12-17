package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/stats"
)

type partitionMaintenanceProbe struct{ calls int }

func (p *partitionMaintenanceProbe) Flush(context.Context) (FlushResult, error) {
	p.calls++
	return FlushResult{TargetSequence: 17}, nil
}

func (p *partitionMaintenanceProbe) Compact(context.Context) (CompactResult, error) {
	p.calls++
	return CompactResult{TargetSequence: 12}, nil
}

func TestClusterMaintenanceRequiresLocalPartition(t *testing.T) {
	probe := new(partitionMaintenanceProbe)
	h := NewAdmin(AdminConfig{TestMode: true, Failpoints: failpoint.New(failpoint.Options{TestMode: true}), Cluster: &ClusterAdmin{
		Status: func() ClusterStatus { return ClusterStatus{NodeID: "storage-4", Lifecycle: LifecycleReady} },
		Stats:  new(stats.ClusterCounters),
		Maintenance: func(p uint32) (Maintenance, uint64, string) {
			if p == 13 {
				return probe, 1, ""
			}
			return nil, 0, protocol.CodeNotReplica
		},
	}})
	for _, tc := range []struct {
		path   string
		status int
		body   string
	}{
		{"/admin/v1/storage/flush", 400, "INVALID_PARTITION"},
		{"/admin/v1/storage/flush?partitionId=13&partitionId=13", 400, "INVALID_PARTITION"},
		{"/admin/v1/storage/flush?partitionId=0", 409, "NOT_REPLICA"},
		{"/admin/v1/storage/flush?partitionId=13", 200, `"targetSequence":17`},
		{"/admin/v1/storage/compact?partitionId=13", 200, `"targetSequence":12`},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, tc.path, nil))
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.body) {
			t.Errorf("%s: %d %s", tc.path, w.Code, w.Body.String())
		}
	}
	if probe.calls != 2 {
		t.Fatalf("maintenance calls = %d", probe.calls)
	}
}
