// Owner: Fića.
//
// catalog.go holds the fixed CP1 catalog: the 21 mandatory names in the
// order of spec §26.1 and the actions each one supports. PAUSE and CRASH
// are supported everywhere; IO_ERROR only at the eight storage calls of
// the §26.1 mapping table. RETURN_ERROR (File 01 §21.1) is defined but no
// CP1 name supports it. Names are never renamed or weakened (§26.4).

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

// catalogEntry is one name and whether IO_ERROR is mapped there.
type catalogEntry struct {
	name    string
	ioError bool
}

// catalog lists the 21 names in spec §26.1 order. ioError marks the
// eight IO_ERROR mappings (◆ in CLAUDE.md §6).
var catalog = []catalogEntry{
	{"wal.before-append", true},
	{"wal.after-record-prefix", true},
	{"wal.after-append.before-sync", true},
	{"wal.after-sync.before-memtable", false},
	{"memtable.after-apply.before-response", false},
	{"rotation.after-new-wal-sync.before-switch", false},
	{"rotation.after-switch.before-flush", false},
	{"scan.after-snapshot.before-merge", false},
	{"sstable.after-write.before-sync", true},
	{"sstable.after-sync.before-rename", true},
	{"sstable.after-rename.before-directory-sync", true},
	{"manifest.after-temp-sync.before-rename", true},
	{"manifest.after-rename.before-directory-sync", true},
	{"flush.after-sstable-finalize.before-manifest", false},
	{"flush.after-manifest-publish.before-wal-delete", false},
	{"compaction.after-selection.before-output", false},
	{"compaction.after-output-finalize.before-manifest", false},
	{"compaction.after-manifest-publish.before-input-delete", false},
	{"recovery.after-manifest-load", false},
	{"recovery.after-wal-tail-truncate", false},
	{"recovery.after-wal-replay.before-ready", false},
}

// lookup returns the catalog entry for name.
func lookup(name string) (catalogEntry, bool) {
	i := slices.IndexFunc(catalog, func(e catalogEntry) bool { return e.name == name })
	if i < 0 {
		return catalogEntry{}, false
	}
	return catalog[i], true
}

// actions returns the supported actions of e in a fixed order.
func (e catalogEntry) actions() []Action {
	if e.ioError {
		return []Action{ActionPause, ActionCrash, ActionIOError}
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

// Catalog returns the full catalog in spec §26.1 order. Slices are fresh
// copies and never nil.
func Catalog() CatalogResponse {
	items := make([]CatalogItem, 0, len(catalog))
	for _, e := range catalog {
		items = append(items, CatalogItem{Name: e.name, Actions: e.actions()})
	}
	return CatalogResponse{ProtocolVersion: 1, Failpoints: items}
}
