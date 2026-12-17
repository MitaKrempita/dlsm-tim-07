package dscan

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"dlsm/internal/failpoint"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/transport"
)

// FailpointBeforeMerge je hook CP2 §29.1 dostignut kad je svih 16 logičkih
// rezultata preuzeto i provereno, pre spajanja. RETURN_ERROR: kandidati se
// odbacuju, javni odgovor je INTERNAL_ERROR bez items, neuspeh se broji
// jednom (CP2 §29.3). Katalog ga navodi sa akcijom RETURN_ERROR (oblast B).
const FailpointBeforeMerge = "scan.distributed.after-subresponses.before-merge"

// View je nepromenljiv snimak potvrđene mape (`metaclient`, oblast A): jedna
// revizija i nadležnost svake particije iz iste revizije.
type View interface {
	Revision() uint64
	// Authority vraća potvrđenu nadležnost particije p (0..15) iz ovog
	// snimka; MetadataRevision joj mora biti Revision().
	Authority(p uint32) protocol.Authority
}

// Views daje trenutni pogled i najviše jedno ograničeno osvežavanje po
// javnom zahtevu (CP2 §10.2, §15.1 korak 7). Greška znači da metapodaci
// nisu dostupni; koordinator nikad ne računa mapu iz formule (CP2 §10).
type Views interface {
	Current(ctx context.Context) (View, error)
	Refresh(ctx context.Context) (View, error)
}

// Counters prima brojače skeniranja CP2 §27 na granicama iz §27.2;
// *stats.ClusterCounters (oblast B) ih ispunjava.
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

// Epochs vraća opažene epohe indeksirane particijom, oblik koji javni
// handler traži za observedPartitions.
func (r *ScanResult) Epochs() [PartitionCount]uint64 {
	var out [PartitionCount]uint64
	for _, o := range r.ObservedPartitions {
		out[o.PartitionID] = o.Epoch
	}
	return out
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
// pokretanje čvora. Primary i Forward čine isti put za lokalnu i udaljenu
// primarnu: zahtev je ista `protocol.Request`, razlikuje se samo routeHop
// (0 lokalno, 1 prosleđeno) i ko ga izvršava (CP2 §15, „Posledica za
// implementaciju“).
type Coordinator struct {
	// NodeID je ovaj skladišni čvor; particije čija je primarna ovaj čvor
	// idu kroz Primary bez mreže.
	NodeID string
	Views  Views
	// Primary je `node.Handle`: lokalni handler primarne replike.
	Primary func(ctx context.Context, req protocol.Request) protocol.Response
	// Forward je `transport.Client.Do`: šalje PARTITION_SCAN udaljenoj
	// primarnoj, puni messageId i preostali rok, primenjuje mrežna pravila i
	// vraća samo strukturno važeći omotač (`Response.Validate`) ili grešku.
	Forward func(ctx context.Context, req protocol.Request) (protocol.Response, error)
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
// requestId zahteva se čita iz ctx-a (failpoint.WithRequestID, kako ga
// javni handler postavlja).
//
// Greške: ErrInvalidRequest bez ikakvog rada i brojanja; inače *ScanError.
// Brojači: started jednom posle mape, sent po logičkom pokušaju, received
// po primljenom omotaču (sa bilo kojim kodom), succeeded ili failed tačno
// jednom.
func (c *Coordinator) Scan(ctx context.Context, start, end []byte, limit int) (*ScanResult, error) {
	if !record.ValidKey(start) || !record.ValidKey(end) || bytes.Compare(start, end) >= 0 || limit < 1 || limit > MaxLimit {
		return nil, ErrInvalidRequest
	}
	view, err := c.Views.Current(ctx)
	if err != nil {
		return nil, &ScanError{Code: protocol.CodeMetadataUnavailable, Reason: err.Error()}
	}
	c.Counters.DistributedScanStarted()

	id, _ := failpoint.RequestID(ctx)
	base := protocol.Request{ProtocolVersion: protocol.Version, RequestID: id, SourceNodeID: c.NodeID,
		MessageType: protocol.PartitionScan, Start: string(start), End: string(end), Limit: limit}
	var outcomes [PartitionCount]partitionOutcome
	refresh := &refresher{views: c.Views}
	var wg sync.WaitGroup
	for p := uint32(0); p < PartitionCount; p++ {
		wg.Add(1)
		go func(p uint32) {
			defer wg.Done()
			req := base
			req.PartitionID = p
			outcomes[p] = c.one(failpoint.WithPartitionID(ctx, int(p)), view, req, refresh)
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
		return nil, c.fail(&ScanError{Code: protocol.CodeInternalError, Reason: err.Error()})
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
			return nil, c.fail(&ScanError{Code: protocol.CodeDuplicatePartitionKey, Partitions: dup.partitions, Reason: err.Error()})
		}
		return nil, c.fail(&ScanError{Code: protocol.CodeInternalError, Reason: err.Error()})
	}
	c.Counters.DistributedScanSucceeded()
	return &ScanResult{Items: items, ObservedPartitions: observed}, nil
}

// ScanPublic je Scan u obliku koji javni handler traži
// (`httpapi.ClusterPublic.Scan`, oblast B): stavke, epoha po particiji,
// neuspele particije i kod neuspeha, prazan pri uspehu. Neispravan zahtev je
// INVALID_REQUEST bez rada i brojanja.
func (c *Coordinator) ScanPublic(ctx context.Context, start, end string, limit int) (items []Item, epochs [PartitionCount]uint64, failed []uint32, code string) {
	res, err := c.Scan(ctx, []byte(start), []byte(end), limit)
	var se *ScanError
	switch {
	case errors.Is(err, ErrInvalidRequest):
		return nil, epochs, nil, protocol.CodeInvalidRequest
	case errors.As(err, &se):
		return nil, epochs, se.Partitions, se.Code
	case err != nil:
		return nil, epochs, nil, protocol.CodeInternalError
	}
	return res.Items, res.Epochs(), nil, ""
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

// authorityMismatch javlja da li kod dozvoljava jedno osvežavanje mape i
// ponavljanje unutar originalnog roka (CP2 §15.1 korak 7, §25.3).
func authorityMismatch(code string) bool {
	switch code {
	case protocol.CodeNotPrimary, protocol.CodeStaleEpoch, protocol.CodeMetadataRevisionMismatch:
		return true
	}
	return false
}

// one izvršava jedno logičko podskeniranje particije req.PartitionID sa
// najviše jednim ponavljanjem posle osvežavanja mape i proverava rezultat
// prema zahtevu koji je stvarno poslat (CP2 §25.1 korak 6).
func (c *Coordinator) one(ctx context.Context, view View, req protocol.Request, refresh *refresher) partitionOutcome {
	sent, res, out, retry := c.attempt(ctx, view, req)
	if retry {
		fresh, err := refresh.get(ctx)
		if err != nil {
			return partitionOutcome{code: protocol.CodeMetadataUnavailable, why: err.Error()}
		}
		if sent, res, out, retry = c.attempt(ctx, fresh, req); retry {
			// Drugo neslaganje posle jedinog osvežavanja je kraj (CP2 §15.1
			// korak 7), sa kodom koji je primarna vratila.
			return partitionOutcome{code: res.Code, why: "primary " + sent.TargetNodeID + " answered " + res.Code + " after the map refresh"}
		}
	}
	if out != nil {
		return *out
	}
	return c.verify(sent, res)
}

// attempt šalje jedan zahtev prema nadležnosti iz view-a i vraća zahtev
// kakav je poslat (epoha, revizija, cilj, skok), pa: odgovor sa OK; ili
// konačan ishod particije; ili retry kad je kod neslaganje nadležnosti koje
// dozvoljava jedno osvežavanje.
func (c *Coordinator) attempt(ctx context.Context, view View, req protocol.Request) (sent protocol.Request, res protocol.Response, out *partitionOutcome, retry bool) {
	fail := func(code, why string) (protocol.Request, protocol.Response, *partitionOutcome, bool) {
		return req, protocol.Response{}, &partitionOutcome{code: code, why: why}, false
	}
	auth := view.Authority(req.PartitionID)
	if !auth.Valid() || auth.MetadataRevision != view.Revision() {
		return fail(protocol.CodeMetadataUnavailable, fmt.Sprintf("view has no valid authority for partition %d", req.PartitionID))
	}
	req.Epoch, req.MetadataRevision, req.TargetNodeID = auth.Epoch, auth.MetadataRevision, auth.PrimaryNodeID
	if err := ctx.Err(); err != nil {
		return fail(protocol.CodeDeadlineExceeded, err.Error()) // rok je istekao pre slanja; ne broji se kao poslat
	}
	c.Counters.PartitionSubscanSent()
	if auth.PrimaryNodeID == c.NodeID {
		req.RouteHop = 0
		res = c.Primary(ctx, req)
	} else {
		req.RouteHop = 1
		var err error
		if res, err = c.Forward(ctx, req); err != nil {
			switch {
			case ctx.Err() != nil, errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
				return fail(protocol.CodeDeadlineExceeded, err.Error())
			case errors.Is(err, transport.ErrInvalidResponse):
				// Omotač koji ne prolazi Response.Validate nikad ne stiže do
				// verify; ista kategorija kao sadržaj koji ne prolazi Decode.
				return fail(protocol.CodeInvalidProtocolMessage, err.Error())
			}
			return fail(protocol.CodePartitionUnavailable, err.Error())
		}
	}
	c.Counters.PartitionSubscanReceived()
	if err := ctx.Err(); err != nil {
		return fail(protocol.CodeDeadlineExceeded, err.Error())
	}
	switch {
	case res.Code == protocol.CodeOK:
		return req, res, nil, false
	case authorityMismatch(res.Code):
		return req, res, nil, true
	case protocol.HTTPStatus(res.Code) >= 400:
		return fail(res.Code, "primary "+req.TargetNodeID+" answered "+res.Code)
	}
	return fail(protocol.CodeInternalError, "primary "+req.TargetNodeID+" answered with unexpected code "+res.Code)
}

// verify proverava odgovor sa kodom OK prema zahtevu koji je poslat, pa
// sadržaj (Decode), pa heš svakog ključa. Pogrešna particija, epoha,
// revizija, granice ili limit i svaki nedostatak sadržaja su
// INVALID_PROTOCOL_MESSAGE; ključ koji se hešira u drugu particiju je
// PARTITION_DATA_MISMATCH, čak i uz ispravan digest (SCN-005). Transport je
// za udaljeni odgovor već proverio omotač (`Response.Validate`), ali lokalni
// odgovor nije prošao kroz njega, pa se isti uslovi proveravaju ovde za oba
// puta.
func (c *Coordinator) verify(req protocol.Request, res protocol.Response) partitionOutcome {
	bad := func(format string, args ...any) partitionOutcome {
		return partitionOutcome{code: protocol.CodeInvalidProtocolMessage, why: fmt.Sprintf(format, args...)}
	}
	switch {
	case res.PartitionID != req.PartitionID:
		return bad("partition %d answered for %d", res.PartitionID, req.PartitionID)
	case res.Epoch != req.Epoch:
		return bad("epoch %d, expected %d", res.Epoch, req.Epoch)
	case res.MetadataRevision != req.MetadataRevision:
		return bad("metadataRevision %d, expected %d", res.MetadataRevision, req.MetadataRevision)
	case res.ScanResult == nil:
		return bad("no scan result")
	case res.Start != req.Start, res.End != req.End, res.Limit != req.Limit:
		return bad("bounds or limit differ from the request")
	}
	out, err := Decode(res)
	if err != nil {
		return bad("%v", err)
	}
	for _, it := range out.Items {
		if h := c.PartitionOf(it.Key); h != req.PartitionID {
			return partitionOutcome{code: protocol.CodePartitionDataMismatch,
				why: fmt.Sprintf("key %q from partition %d hashes to %d", it.Key, req.PartitionID, h)}
		}
	}
	return partitionOutcome{res: out}
}

// sortedUint32 vraća kopiju rastuće.
func sortedUint32(v []uint32) []uint32 {
	out := append([]uint32(nil), v...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
