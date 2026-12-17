package metaserver

import (
	"encoding/json"
	"net/http"

	"dlsm/internal/failpoint"
	"dlsm/internal/httpapi"
	"dlsm/internal/stats"
)

func (s *Server) Admin(reg *failpoint.Registry) http.Handler {
	mux := http.NewServeMux()
	admin := httpapi.NewAdmin(httpapi.AdminConfig{
		Cluster: &httpapi.ClusterAdmin{Stats: new(stats.ClusterCounters), Status: func() httpapi.ClusterStatus {
			return httpapi.ClusterStatus{NodeID: s.nodeID}
		}},
		TestMode: reg.TestMode(), Failpoints: reg,
	})
	mux.Handle("/admin/v1/failpoints/", admin)
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) {
		writeAdmin(w, http.StatusOK, map[string]any{"status": "OK"})
	})
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		_, leader := s.raft.LeaderWithID()
		_, committed := s.machine.state.Load().Snapshot()
		if leader == "" || !committed {
			writeAdmin(w, http.StatusServiceUnavailable, map[string]any{"status": "ERROR", "lifecycle": "RECOVERING", "code": "METADATA_UNAVAILABLE"})
			return
		}
		writeAdmin(w, http.StatusOK, map[string]any{"status": "OK", "lifecycle": "READY"})
	})
	mux.HandleFunc("GET /admin/v1/metadata", func(w http.ResponseWriter, r *http.Request) {
		cmd, ok := s.machine.state.Load().Snapshot()
		if !ok {
			writeAdmin(w, http.StatusServiceUnavailable, map[string]any{"status": "ERROR", "code": "METADATA_UNAVAILABLE"})
			return
		}
		writeAdmin(w, http.StatusOK, map[string]any{"clusterId": cmd.ClusterID, "configurationDigest": cmd.ConfigurationDigest,
			"metadataRevision": 1, "consistency": "LOCAL", "partitionCount": len(cmd.Partitions), "partitions": cmd.Partitions})
	})
	mux.HandleFunc("GET /admin/v1/status", func(w http.ResponseWriter, r *http.Request) {
		_, leader := s.raft.LeaderWithID()
		cmd, committed := s.machine.state.Load().Snapshot()
		lifecycle := "RECOVERING"
		revision := 0
		if committed {
			revision = 1
			if leader != "" {
				lifecycle = "READY"
			}
		}
		writeAdmin(w, http.StatusOK, map[string]any{"protocolVersion": 1, "nodeId": s.nodeID, "nodeRole": "METADATA",
			"lifecycle": lifecycle, "raftRole": s.raft.State().String(), "raftTerm": s.raft.CurrentTerm(),
			"heartbeatTimeoutMs": s.raft.ReloadableConfig().HeartbeatTimeout.Milliseconds(),
			"commitIndex":        s.raft.CommitIndex(), "lastAppliedIndex": s.raft.AppliedIndex(),
			"metadataRevision": revision, "leaderId": leader, "configurationDigest": cmd.ConfigurationDigest,
			"bootstrapProposals": s.proposals.Load(), "bootstrapTransitions": revision})
	})
	return mux
}

func writeAdmin(w http.ResponseWriter, status int, body map[string]any) {
	body["protocolVersion"] = 1
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
