// Owner: Boki.
//
// errors.go holds the engine's error types. The public API classifies
// them by behaviour, not by type identity (httpapi/store.go): an error
// that has StorageIO() becomes 500 STORAGE_IO, one that has NotReady()
// becomes 503 NODE_NOT_READY, so neither package imports the other. One
// error carries at most one of the two methods: the request that hit an
// I/O failure gets *StorageIOError, later requests get *NotReadyError
// (CLAUDE.md §10-I13). Error texts may hold absolute paths and go to logs
// only (CLAUDE.md §10-A15).

package engine

import "errors"

// Fatal error categories named by spec §29 (WAL-003, SST-006) and the team
// names agreed by Boki, Paja, Dimi and Mita (CLAUDE.md §10-G13). They are
// FatalError.Code and the "category" log field; tests compare them, never
// the message, so a name never changes. The cause → category mapping is in
// DESIGN.md, "Oporavak i politika oštećenja"; a new name is added only
// after the same agreement.
const (
	CategoryWALFrame              = "WAL_FRAME"
	CategoryWALLengthGuard        = "WAL_LENGTH_GUARD"
	CategoryChecksum              = "CHECKSUM"
	CategoryWALSequenceOrder      = "WAL_SEQUENCE_ORDER"
	CategoryManifestInvalid       = "MANIFEST_INVALID"
	CategoryReferencedFileMissing = "REFERENCED_FILE_MISSING"
	CategoryManifestTableMismatch = "MANIFEST_TABLE_MISMATCH"
	CategoryDataBlock             = "DATA_BLOCK"
	CategoryIndex                 = "INDEX"
	CategoryBloom                 = "BLOOM"
	CategoryFooter                = "FOOTER"
	CategoryTruncatedRegion       = "TRUNCATED_REGION"

	// CategoryNodeIdentity: node.json exists but is invalid, has an
	// unsupported formatVersion or a nodeId other than the configured one.
	CategoryNodeIdentity = "NODE_IDENTITY"
	// CategoryLayoutIncomplete: a non-empty volume lacks node.json,
	// MANIFEST.json or a required directory (§14.2).
	CategoryLayoutIncomplete = "LAYOUT_INCOMPLETE"
	// CategoryRangeExhausted: mutationSequence, tableId, the manifest
	// generation or walSegmentId has no value left in 1..2^63-1.
	CategoryRangeExhausted = "RANGE_EXHAUSTED"
)

var (
	// ErrLockHeld means another process owns LOCK (spec §14.1); nothing
	// was touched.
	ErrLockHeld = errors.New("engine: data directory is locked by another process")
	// ErrInvalidArgument is a key or value that the API layer must already
	// have rejected; the engine refuses it before touching any state
	// (CLAUDE.md §10-B1).
	ErrInvalidArgument = errors.New("engine: invalid argument")

	errNotImplemented = errors.New("engine: not implemented")
)

// StorageIOError is a storage I/O failure or corruption found while
// serving this request (spec §9.3, CLAUDE.md §10-D9): a failed WAL append
// or sync, a failed rotation, a bad block CRC, a short read.
type StorageIOError struct {
	Op  string // what failed, e.g. "wal.sync", "sstable.read-block"
	Err error  // underlying cause, for logs; may be nil
}

func (e *StorageIOError) Error() string {
	if e.Err == nil {
		return "engine: " + e.Op
	}
	return "engine: " + e.Op + ": " + e.Err.Error()
}

func (e *StorageIOError) Unwrap() error { return e.Err }

// StorageIO marks e as a storage I/O failure for the API layer.
func (e *StorageIOError) StorageIO() bool { return true }

// NotReadyError rejects a request because the engine is not READY: it is
// RECOVERING or FAILED, or became FAILED while the request waited on
// backpressure.
type NotReadyError struct {
	Lifecycle string
}

func (e *NotReadyError) Error() string { return "engine: not ready: " + e.Lifecycle }

// NotReady marks e as a not-ready rejection for the API layer.
func (e *NotReadyError) NotReady() bool { return true }

// FatalError is the reason the engine is FAILED: lastFatalError in status
// (§24: code and message) and the "category" log field (CLAUDE.md
// §10-G13). Code is a stable category; Message names a relative path or
// ID, an offset and a reason, never an absolute path. Recover returns it.
type FatalError struct {
	Code    string
	Message string
	Err     error // underlying cause, for logs; may be nil
}

func (e *FatalError) Error() string { return "engine: " + e.Code + ": " + e.Message }

func (e *FatalError) Unwrap() error { return e.Err }

// ConfigError is an invalid Config field rejected by New. It is a startup
// error of the process, not lifecycle FAILED.
type ConfigError struct {
	Field  string
	Reason string
}

func (e *ConfigError) Error() string { return "engine: config " + e.Field + ": " + e.Reason }
