package main

import (
	"context"

	"dlsm/internal/engine"
	"dlsm/internal/httpapi"
)

type maintenanceAdapter struct {
	maintenance *engine.Maintenance
}

func (a maintenanceAdapter) Flush(ctx context.Context) (httpapi.FlushResult, error) {
	r, err := a.maintenance.Flush(ctx)
	return httpapi.FlushResult{
		TargetSequence:         r.TargetSequence,
		PublishedTableIDs:      r.PublishedTableIDs,
		ManifestGeneration:     r.ManifestGeneration,
		FlushedThroughSequence: r.FlushedThroughSequence,
	}, err
}

func (a maintenanceAdapter) Compact(ctx context.Context) (httpapi.CompactResult, error) {
	r, err := a.maintenance.Compact(ctx)
	return httpapi.CompactResult{
		InputTableIDs:      r.InputTableIDs,
		OutputTableID:      r.OutputTableID,
		ManifestGeneration: r.ManifestGeneration,
	}, err
}

func maintenanceHTTPStatus(st engine.MaintenanceStatus) httpapi.MaintenanceStatus {
	return httpapi.MaintenanceStatus{
		Operation:            st.Operation,
		Phase:                st.Phase,
		TargetSequence:       st.TargetSequence,
		InputTableIDs:        st.InputTableIDs,
		AutoCompactionQueued: st.AutoCompactionQueued,
		LastError:            st.LastError,
	}
}

var _ httpapi.Maintenance = maintenanceAdapter{}
