// Owner: Fića (written by Mita inside this package).
//
// maintenance.go translates the engine's maintenance types into those of
// internal/httpapi (Flush, Compact, the maintenance object of the status).
// engine_adapter.go uses it for the whole engine.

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
		TargetSequence:     r.TargetSequence,
		InputTableIDs:      r.InputTableIDs,
		OutputTableID:      r.OutputTableID,
		ManifestGeneration: r.ManifestGeneration,
	}, err
}

// maintenanceHTTPStatus copies the slice and the pointer, so the result never
// aliases the engine's snapshot; a nil InputTableIDs becomes [] (CLAUDE.md
// §10-I4).
func maintenanceHTTPStatus(st engine.MaintenanceStatus) httpapi.MaintenanceStatus {
	return httpapi.MaintenanceStatus{
		Operation:            st.Operation,
		Phase:                st.Phase,
		TargetSequence:       copyInt64Ptr(st.TargetSequence),
		InputTableIDs:        cloneInt64s(st.InputTableIDs),
		AutoCompactionQueued: st.AutoCompactionQueued,
		LastError:            st.LastError,
	}
}

var _ httpapi.Maintenance = maintenanceAdapter{}
