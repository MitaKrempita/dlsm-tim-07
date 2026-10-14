// Owner: Fića.
//
// store.go is the consumer-side contract between the public API and the
// storage engine. It is defined here, not in internal/engine, so the engine
// never imports net/http or this package (CLAUDE.md §1): Go interfaces are
// satisfied structurally, so the engine (or a small adapter in cmd/dlsm)
// implements Store using only standard types. The contract is a proposal
// waiting for Boki's agreement (DESIGN.md, "internal/httpapi").
//
// Errors are classified by behaviour, not by type identity: an engine error
// reports what it is through a method (StorageIO, NotReady), like
// net.Error.Timeout, so neither side imports the other's error types.

package httpapi

import (
	"context"
	"errors"
	"io/fs"
	"os"
)

// Lifecycle values reported by Store.Lifecycle (spec §22, PI §20.1).
// SERVING and BACKPRESSURED are both READY.
const (
	LifecycleRecovering = "RECOVERING"
	LifecycleReady      = "READY"
	LifecycleFailed     = "FAILED"
)

// Store is what the public API needs from the engine.
//
// Lifecycle must not take engineLock: it reads an atomically published
// snapshot, so a PAUSE inside a critical section never blocks it
// (CLAUDE.md §10-H3). Any value other than READY is answered with
// 503 NODE_NOT_READY before the engine is called.
//
// Get reports a tombstone or an absent key as found == false; an empty
// value is found == true with len(value) == 0 (CLAUDE.md §10-B15).
//
// Put and Delete return nil only after the WAL frame was synced and applied
// (spec §9). They check ctx only before a sequence is assigned
// (CLAUDE.md §10-B9). Delete of an absent key is still a mutation.
//
// Scan calls emit once per live key in [start, end), in ascending byte
// order, at most limit times, from one stable view (spec §12). key and value
// are valid only during the call; the handler copies them. If Scan returns
// an error the handler discards everything emitted (PI §18.6: all or
// nothing).
//
// All byte slices passed in are owned by the handler and are not retained
// by it after the call returns; the engine copies what it stores
// (CLAUDE.md §10-A18).
type Store interface {
	Lifecycle() string
	Get(ctx context.Context, key []byte) (value []byte, found bool, err error)
	Put(ctx context.Context, key, value []byte) error
	Delete(ctx context.Context, key []byte) error
	Scan(ctx context.Context, start, end []byte, limit int, emit func(key, value []byte)) error
}

// StorageIOError is implemented by engine errors that come from a storage
// I/O failure or from corruption found while serving this request (a bad
// block CRC, a short read). They become 500 STORAGE_IO (spec §9.3,
// CLAUDE.md §10-D9).
type StorageIOError interface {
	error
	StorageIO() bool
}

// NotReadyError is implemented by engine errors that reject a request
// because the engine is not serving: it is FAILED, or became FAILED while
// the request waited (backpressure woken by the transition). They become
// 503 NODE_NOT_READY.
type NotReadyError interface {
	error
	NotReady() bool
}

// errClass is the API answer chosen for an engine error.
type errClass struct {
	status  int
	code    string
	message string
}

var (
	classNotReady = errClass{503, "NODE_NOT_READY", "The node is not ready to serve requests."}
	classIO       = errClass{500, "STORAGE_IO", "A storage I/O error occurred."}
	classDeadline = errClass{504, "DEADLINE_EXCEEDED", "The request deadline expired."}
	classInternal = errClass{500, "INTERNAL_ERROR", "An internal error occurred."}
)

// classify maps an engine error to its API answer. The order is fixed:
// storage I/O, not ready, deadline, everything else. Storage I/O comes
// first because the request that hit the I/O failure gets 500 STORAGE_IO
// even when the same failure moved the engine to FAILED (CLAUDE.md
// §10-I13); only later requests get 503 NODE_NOT_READY. Raw file-system
// errors (*fs.PathError, *os.LinkError, *os.SyscallError) count as storage
// I/O, so an unwrapped fsio failure, including an injected IO_ERROR, still
// answers STORAGE_IO. context.Canceled (the client went away) is reported
// like a deadline; nobody reads that answer. The error text never reaches
// the response: it may hold absolute paths (CLAUDE.md §10-A15).
func classify(err error) errClass {
	var sio StorageIOError
	if errors.As(err, &sio) && sio.StorageIO() {
		return classIO
	}
	var pe *fs.PathError
	var le *os.LinkError
	var se *os.SyscallError
	if errors.As(err, &pe) || errors.As(err, &le) || errors.As(err, &se) {
		return classIO
	}
	var nr NotReadyError
	if errors.As(err, &nr) && nr.NotReady() {
		return classNotReady
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return classDeadline
	}
	return classInternal
}

// notReadyError is 503 NODE_NOT_READY for a lifecycle other than READY.
// Only RECOVERING is retryable: FAILED needs a restart, and a lifecycle
// outside the known set is not retryable either (DESIGN.md, "retryable").
func notReadyError(lifecycle string) *apiError {
	return &apiError{
		status: classNotReady.status, code: classNotReady.code, message: classNotReady.message,
		retryable: lifecycle == LifecycleRecovering,
	}
}

// engineAPIError turns an engine error into its answer (classify).
// lifecycle is read only for NODE_NOT_READY, to decide retryable. Both
// ports use it, so a storage error means the same on 8080 and 8082.
func engineAPIError(err error, lifecycle func() string) *apiError {
	c := classify(err)
	switch c.code {
	case classNotReady.code:
		return notReadyError(lifecycle())
	case classDeadline.code:
		return &apiError{status: c.status, code: c.code, message: c.message, retryable: true}
	}
	return &apiError{status: c.status, code: c.code, message: c.message}
}
