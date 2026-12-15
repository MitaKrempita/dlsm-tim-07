// Owner: Fića.
//
// The standalone profile exposes only CP1 §26.1. Cluster nodes also
// expose the CP2 §29.1 hooks. Every hook supports PAUSE and CRASH.

package failpoint

import "slices"

// Action is what an armed rule does when it triggers.
type Action string

// The actions of File 01 §21.1.
const (
	ActionPause       Action = "PAUSE"
	ActionCrash       Action = "CRASH"
	ActionIOError     Action = "IO_ERROR"
	ActionReturnError Action = "RETURN_ERROR"
)

// PrefixFailpoint is the only failpoint whose rule takes a parameter
// (parameters.prefixBytes) and whose arrivals are counted by
// RecordPrefix instead of Hit.
const PrefixFailpoint = "wal.after-record-prefix"

// RoutingBeforeForward is the router's control boundary (CP2 §29.3).
const RoutingBeforeForward = "routing.after-map-snapshot.before-forward"

type catalogEntry struct {
	name  string
	extra Action
}

// catalog lists the 21 names in spec §26.1 order.
var catalog = []catalogEntry{
	{"wal.before-append", ActionIOError},
	{"wal.after-record-prefix", ActionIOError},
	{"wal.after-append.before-sync", ActionIOError},
	{"wal.after-sync.before-memtable", ""},
	{"memtable.after-apply.before-response", ""},
	{"rotation.after-new-wal-sync.before-switch", ""},
	{"rotation.after-switch.before-flush", ""},
	{"scan.after-snapshot.before-merge", ""},
	{"sstable.after-write.before-sync", ActionIOError},
	{"sstable.after-sync.before-rename", ActionIOError},
	{"sstable.after-rename.before-directory-sync", ActionIOError},
	{"manifest.after-temp-sync.before-rename", ActionIOError},
	{"manifest.after-rename.before-directory-sync", ActionIOError},
	{"flush.after-sstable-finalize.before-manifest", ""},
	{"flush.after-manifest-publish.before-wal-delete", ""},
	{"compaction.after-selection.before-output", ""},
	{"compaction.after-output-finalize.before-manifest", ""},
	{"compaction.after-manifest-publish.before-input-delete", ""},
	{"recovery.after-manifest-load", ""},
	{"recovery.after-wal-tail-truncate", ""},
	{"recovery.after-wal-replay.before-ready", ""},
}

var clusterCatalog = slices.Concat(catalog, []catalogEntry{
	{"metadata.after-bootstrap-commit.before-response", ""},
	{RoutingBeforeForward, ActionReturnError},
	{"replication.journal.before-record-append", ActionIOError},
	{"replication.journal.after-record-append.before-sync", ActionIOError},
	{"replication.journal.after-sync.before-state-publish", ""},
	{"replication.primary.after-prepare-force.before-send", ""},
	{"replication.primary.after-prepare-quorum.before-commit", ""},
	{"replication.primary.after-commit-force.before-local-apply", ""},
	{"replication.primary.after-local-apply.before-applied-marker", ""},
	{"replication.primary.after-applied-marker.before-commit-send", ""},
	{"replication.primary.after-response-quorum.before-client-response", ""},
	{"replication.replica.after-prepare-force.before-response", ""},
	{"replication.replica.after-commit-force.before-local-apply", ""},
	{"replication.replica.after-local-apply.before-applied-marker", ""},
	{"replication.replica.after-applied-marker.before-response", ""},
	{"replication.convergence.before-retry", ""},
	{"scan.distributed.after-subresponses.before-merge", ActionReturnError},
})

// lookup covers both profiles. Registry.Put checks the selected profile.
func lookup(name string) (catalogEntry, bool) {
	i := slices.IndexFunc(clusterCatalog, func(e catalogEntry) bool { return e.name == name })
	if i < 0 {
		return catalogEntry{}, false
	}
	return clusterCatalog[i], true
}

// actions returns the supported actions of e in a fixed order.
func (e catalogEntry) actions() []Action {
	if e.extra != "" {
		return []Action{ActionPause, ActionCrash, e.extra}
	}
	return []Action{ActionPause, ActionCrash}
}

// Supports reports whether the catalog lists action for name.
func Supports(name string, action Action) bool {
	e, ok := lookup(name)
	return ok && slices.Contains(e.actions(), action)
}

// CatalogItem is one entry of GET /admin/v1/failpoints/catalog.
type CatalogItem struct {
	Name    string   `json:"name"`
	Actions []Action `json:"actions"`
}

// CatalogResponse is the body of GET /admin/v1/failpoints/catalog: every
// implemented name with its supported actions (File 01 §21.1). The shape
// is a team choice (DESIGN.md); the specification fixes only the content.
type CatalogResponse struct {
	ProtocolVersion int           `json:"protocolVersion"`
	Failpoints      []CatalogItem `json:"failpoints"`
}

// Catalog returns the standalone catalog in spec §26.1 order. Slices are fresh
// copies and never nil.
func Catalog() CatalogResponse {
	return catalogResponse(catalog)
}

func catalogResponse(entries []catalogEntry) CatalogResponse {
	items := make([]CatalogItem, 0, len(entries))
	for _, e := range entries {
		items = append(items, CatalogItem{Name: e.name, Actions: e.actions()})
	}
	return CatalogResponse{ProtocolVersion: 1, Failpoints: items}
}
