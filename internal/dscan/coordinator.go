package dscan

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"dlsm/internal/failpoint"
	"dlsm/internal/record"
)

// FailpointBeforeMerge je hook CP2 §29.1 dostignut kad je svih 16 logičkih
// rezultata preuzeto i provereno, pre spajanja. RETURN_ERROR: kandidati se
// odbacuju, javni odgovor je INTERNAL_ERROR bez items, neuspeh se broji
// jednom (CP2 §29.3).
const FailpointBeforeMerge = "scan.distributed.after-subresponses.before-merge"

// Kodovi grešaka CP2 §26.2 koje koordinator vraća ili prepoznaje. Stringovi
// su tačno iz specifikacije; `internal/protocol` (oblast B) ih deklariše kao
// konstante za omotač, ovde su samo one koje koordinator koristi.
const (
	CodeInvalidRequest           = "INVALID_REQUEST"
	CodeInvalidProtocolMessage   = "INVALID_PROTOCOL_MESSAGE"
	CodeNotPrimary               = "NOT_PRIMARY"
	CodeStaleEpoch               = "STALE_EPOCH"
	CodeMetadataRevisionMismatch = "METADATA_REVISION_MISMATCH"
	CodePartitionDataMismatch    = "PARTITION_DATA_MISMATCH"
	CodeDuplicatePartitionKey    = "DUPLICATE_PARTITION_KEY"
	CodeInternalError            = "INTERNAL_ERROR"
	CodeMetadataUnavailable      = "METADATA_UNAVAILABLE"
	CodePartitionUnavailable     = "PARTITION_UNAVAILABLE"
	CodeDeadlineExceeded         = "DEADLINE_EXCEEDED"
)

// Target je primarna replika jedne particije iz jednog pogleda mape.
type Target struct {
	PartitionID   uint32
	Epoch         uint64
	PrimaryNodeID string
}

// View je nepromenljiv snimak potvrđene mape (`metaclient.View`, oblast A).
type View interface {
	Revision() uint64
	// Target vraća primarnu i epohu particije p (0..15).
	Target(p uint32) Target
}

// Views daje trenutni pogled i najviše jedno ograničeno osvežavanje po
// javnom zahtevu (CP2 §10.2, §15.1 korak 7). Greška znači da metapodaci
// nisu dostupni; koordinator nikad ne računa mapu iz formule (CP2 §10).
type Views interface {
	Current(ctx context.Context) (View, error)
	Refresh(ctx context.Context) (View, error)
}

// RemoteError je stabilan kod greške koji je primarna replika vratila u
// omotaču (CP2 §26.2). Transport ga vraća umesto sadržaja.
type RemoteError struct {
	Code   string
	Reason string
}

func (e *RemoteError) Error() string { return "dscan: remote " + e.Code + ": " + e.Reason }

// authority javlja da li je kod neslaganje nadležnosti koje dozvoljava jedno
// osvežavanje mape i ponavljanje unutar originalnog roka (CP2 §15.1 korak
// 7, §25.3).
func (e *RemoteError) authority() bool {
	switch e.Code {
	case CodeNotPrimary, CodeStaleEpoch, CodeMetadataRevisionMismatch:
		return true
	}
	return false
}

// Transport šalje jedno logičko podskeniranje primarnoj replici (oblast B:
// omotač PI §19, tip poruke PARTITION_SCAN, mrežna pravila, lokalni poziv
// unutar procesa kad je primarna ovaj čvor). Vraća dekodiran JSON sadržaj
// odgovora, *RemoteError za stabilan kod greške iz omotača, grešku ctx-a za
// istek roka, ili drugu grešku za prekid veze i neispravan omotač.
type Transport interface {
	Subscan(ctx context.Context, target Target, revision uint64, req Request) (Payload, error)
}

// Counters prima brojače skeniranja CP2 §27 na granicama iz §27.2
// (`internal/stats`, oblast B).
type Counters interface {
	DistributedScanStarted()
	PartitionSubscanSent()
	PartitionSubscanReceived()
	DistributedScanSucceeded()
	DistributedScanFailed()
}

// Observed je jedan par particija/epoha javnog odgovora (observedPartitions).
type Observed struct {
	PartitionID uint32 `json:"partitionId"`
	Epoch       uint64 `json:"epoch"`
}

// ScanResult je uspešan distribuirani scan: prvih limit globalno uređenih
// živih stavki i svih 16 opaženih parova u numeričkom redosledu.
type ScanResult struct {
	Items              []Item
	ObservedPartitions []Observed
}

// ScanError je neuspeh celog skeniranja (CP2 §25.3): stabilan kod, ID-jevi
// particija zbog kojih je propao (rastuće) i razlog prvog. Nema stavki.
type ScanError struct {
	Code       string
	Partitions []uint32
	Reason     string
}

func (e *ScanError) Error() string {
	return fmt.Sprintf("dscan: scan failed with %s on partitions %v: %s", e.Code, e.Partitions, e.Reason)
}

// Coordinator je scatter–gather ulaznog čvora (CP2 §25.1). Polja postavlja
// pokretanje čvora.
type Coordinator struct {
	Views     Views
	Transport Transport
	// PartitionOf je `partition.Of` (oblast A).
	PartitionOf func(key []byte) uint32
	Counters    Counters
}

// hitFailpoint je test-šav za hook pre spajanja; u produkciji failpoint.Hit.
var hitFailpoint = failpoint.Hit

// partitionOutcome je ishod jednog logičkog podskeniranja.
type partitionOutcome struct {
	res  *Result
	code string
	why  string
}

// Scan izvršava CP2 §25.1 korake 1–9 unutar roka ctx-a, koji je originalni
// rok javnog zahteva: validacija, jedna potpuna mapa, tačno 16 logičkih
// podskeniranja sa celim limitom konkurentno, čekanje svih, provera svakog
// (očekivana particija, epoha, revizija, granice i limit, pa Decode), heš
// svakog ključa u prijavljenu particiju, hook pre spajanja, k-struko
// spajanje sa DUPLICATE_PARTITION_KEY, globalni limit i observedPartitions.
//
// Greške: ErrInvalidRequest bez ikakvog rada i brojanja; inače *ScanError.
// Brojači: started jednom posle mape, sent/received po logičkom pokušaju i
// rezultatu, succeeded ili failed tačno jednom.
func (c *Coordinator) Scan(ctx context.Context, start, end []byte, limit int) (*ScanResult, error) {
	if !record.ValidKey(start) || !record.ValidKey(end) || bytes.Compare(start, end) >= 0 || limit < 1 || limit > MaxLimit {
		return nil, ErrInvalidRequest
	}
	view, err := c.Views.Current(ctx)
	if err != nil {
		return nil, &ScanError{Code: CodeMetadataUnavailable, Reason: err.Error()}
	}
	c.Counters.DistributedScanStarted()

	req := Request{MetadataRevision: view.Revision(), Start: start, End: end, Limit: limit}
	var outcomes [PartitionCount]partitionOutcome
	refresh := &refresher{views: c.Views}
	var wg sync.WaitGroup
	for p := uint32(0); p < PartitionCount; p++ {
		wg.Add(1)
		go func(p uint32) {
			defer wg.Done()
			outcomes[p] = c.one(ctx, p, view, req, refresh)
		}(p)
	}
	wg.Wait()

	var failed []uint32
	var first *partitionOutcome
	for p := range outcomes {
		if outcomes[p].res == nil {
			failed = append(failed, uint32(p))
			if first == nil {
				first = &outcomes[p]
			}
		}
	}
	if first != nil {
		return nil, c.fail(&ScanError{Code: first.code, Partitions: failed, Reason: first.why})
	}

	if err := hitFailpoint(ctx, FailpointBeforeMerge); err != nil {
		return nil, c.fail(&ScanError{Code: CodeInternalError, Reason: err.Error()})
	}

	results := make([]*Result, PartitionCount)
	observed := make([]Observed, 0, PartitionCount)
	for p := range outcomes {
		results[p] = outcomes[p].res
		observed = append(observed, Observed{PartitionID: uint32(p), Epoch: outcomes[p].res.Epoch})
	}
	items, err := merge(results, limit)
	if err != nil {
		var dup *duplicateKeyError
		if errors.As(err, &dup) {
			return nil, c.fail(&ScanError{Code: CodeDuplicatePartitionKey, Partitions: dup.partitions, Reason: err.Error()})
		}
		return nil, c.fail(&ScanError{Code: CodeInternalError, Reason: err.Error()})
	}
	c.Counters.DistributedScanSucceeded()
	return &ScanResult{Items: items, ObservedPartitions: observed}, nil
}

func (c *Coordinator) fail(e *ScanError) error {
	c.Counters.DistributedScanFailed()
	return e
}

// refresher radi najviše jedno osvežavanje mape po javnom zahtevu; svi koji
// ga traže dobijaju isti rezultat (CP2 §15.1 korak 7: jedno osvežavanje, ne
// petlja).
type refresher struct {
	views Views
	mu    sync.Mutex
	done  bool
	view  View
	err   error
}

func (r *refresher) get(ctx context.Context) (View, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.done {
		r.done = true
		r.view, r.err = r.views.Refresh(ctx)
	}
	return r.view, r.err
}

// one izvršava jedno logičko podskeniranje particije p sa najviše jednim
// ponavljanjem posle osvežavanja mape i proverava rezultat prema onome što
// je traženo (CP2 §25.1 korak 6).
func (c *Coordinator) one(ctx context.Context, p uint32, view View, req Request, refresh *refresher) partitionOutcome {
	target := view.Target(p)
	req.Epoch = target.Epoch
	req.MetadataRevision = view.Revision()
	payload, err := c.send(ctx, target, req)
	var remote *RemoteError
	if errors.As(err, &remote) && remote.authority() {
		fresh, rerr := refresh.get(ctx)
		if rerr != nil {
			return partitionOutcome{code: CodeMetadataUnavailable, why: rerr.Error()}
		}
		target = fresh.Target(p)
		req.Epoch = target.Epoch
		req.MetadataRevision = fresh.Revision()
		payload, err = c.send(ctx, target, req)
	}
	if err != nil {
		return c.classify(err)
	}
	c.Counters.PartitionSubscanReceived()
	return c.verify(p, target, req, payload)
}

func (c *Coordinator) send(ctx context.Context, target Target, req Request) (Payload, error) {
	if err := ctx.Err(); err != nil {
		return Payload{}, err // rok je istekao pre slanja; ne broji se kao poslat
	}
	c.Counters.PartitionSubscanSent()
	return c.Transport.Subscan(ctx, target, req.MetadataRevision, req)
}

// classify preslikava grešku transporta u kategoriju neuspeha particije.
func (c *Coordinator) classify(err error) partitionOutcome {
	var remote *RemoteError
	switch {
	case errors.As(err, &remote):
		return partitionOutcome{code: remote.Code, why: remote.Reason}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return partitionOutcome{code: CodeDeadlineExceeded, why: err.Error()}
	}
	return partitionOutcome{code: CodePartitionUnavailable, why: err.Error()}
}

// verify proverava jedan odgovor prema očekivanjima zahteva, pa sadržaj
// (Decode), pa heš svakog ključa. Pogrešna particija, epoha, revizija,
// granice ili limit i svaki nedostatak sadržaja su INVALID_PROTOCOL_MESSAGE;
// ključ koji se hešira u drugu particiju je PARTITION_DATA_MISMATCH, čak i
// uz ispravan digest (SCN-005).
func (c *Coordinator) verify(p uint32, target Target, req Request, payload Payload) partitionOutcome {
	bad := func(format string, args ...any) partitionOutcome {
		return partitionOutcome{code: CodeInvalidProtocolMessage, why: fmt.Sprintf(format, args...)}
	}
	switch {
	case payload.PartitionID != p:
		return bad("partition %d answered for %d", payload.PartitionID, p)
	case payload.Epoch != target.Epoch:
		return bad("epoch %d, expected %d", payload.Epoch, target.Epoch)
	case payload.MetadataRevision != req.MetadataRevision:
		return bad("metadataRevision %d, expected %d", payload.MetadataRevision, req.MetadataRevision)
	case payload.Start != string(req.Start), payload.End != string(req.End), payload.Limit != req.Limit:
		return bad("bounds or limit differ from the request")
	}
	res, err := Decode(payload)
	if err != nil {
		return bad("%v", err)
	}
	for _, it := range res.Items {
		if h := c.PartitionOf(it.Key); h != p {
			return partitionOutcome{code: CodePartitionDataMismatch,
				why: fmt.Sprintf("key %q from partition %d hashes to %d", it.Key, p, h)}
		}
	}
	return partitionOutcome{res: res}
}

// sortedUint32 vraća kopiju rastuće.
func sortedUint32(v []uint32) []uint32 {
	out := append([]uint32(nil), v...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
