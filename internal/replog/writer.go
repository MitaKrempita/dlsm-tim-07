// Vlasnik: Paja.
//
// writer.go pravi nov dnevnik i dopisuje P/C/A zapise. Pravilo CP2 §16.1:
// ceo okvir u memoriji → svi bajtovi → force → tek onda pozivalac objavljuje
// stanje koje zapis predstavlja. Posle bilo koje I/O greške kraj fajla je
// neizvestan, pa pisac odbija svako dalje dopisivanje do restarta; živi
// proces nikad ne odseca fajl (isto kao CP1 WAL, CLAUDE.md §10-B7).

package replog

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"dlsm/internal/failpoint"
	"dlsm/internal/fsio"
)

// Imena fajlova u replication/ (CP2 §11). Privremeni fajl je u istom
// direktorijumu, da rename bude atomski i bez zasebnog tmp/.
const (
	FileName     = "replication.log"
	TempFileName = "replication.log.tmp"
)

// Failpoint-i dnevnika (CP2 §29.1). Prva dva imaju IO_ERROR (CP2 §29.2).
const (
	FPBeforeRecordAppend     = "replication.journal.before-record-append"
	FPAfterAppendBeforeSync  = "replication.journal.after-record-append.before-sync"
	FPAfterSyncBeforePublish = "replication.journal.after-sync.before-state-publish"
)

// hit je failpoint.Hit; testovi ga zamenjuju jer hook posle sync-a ne čuva
// nijednu fsio operaciju.
var hit = failpoint.Hit

// ErrWriterBroken: ranije dopisivanje ovog pisca nije uspelo, kraj fajla je
// neizvestan i ništa se više ne dopisuje (CP2 §29.2).
var ErrWriterBroken = errors.New("replog: writer failed earlier")

// Writer dopisuje okvire u jedan dnevnik. Nije bezbedan za istovremenu
// upotrebu: zove ga samo vlasnik mutex-a replikacije particije (CP2 §20.2).
type Writer struct {
	f           *os.File
	partitionID uint32
	sizeBytes   int64 // bajtovi koje je fajl primio, zaglavlje uključeno
	broken      error // prva greška; ne-nil znači da se svako Append odbija
}

// Create pravi nov dnevnik u dir (replication/ jedne particije) protokolom
// tmp → svi bajtovi zaglavlja → Sync → rename bez zamene → Sync dir. Postojeći
// replication.log je greška, nikad se ne prepisuje. Nastavak postojećeg
// dnevnika ide kroz skener (zadatak 4), ne ovde.
//
// Pri grešci može ostati privremeni fajl; ukloniće ga sledeći oporavak.
func Create(ctx context.Context, dir string, h Header) (*Writer, error) {
	hdr, err := EncodeHeader(h)
	if err != nil {
		return nil, err
	}
	tmpPath := filepath.Join(dir, TempFileName)
	finalPath := filepath.Join(dir, FileName)
	f, err := fsio.CreateExclusive(tmpPath)
	if err != nil {
		return nil, err
	}
	if err := publish(ctx, f, hdr, tmpPath, dir, finalPath); err != nil {
		f.Close() // dnevnik je napušten; greška Close-a ne menja ishod
		return nil, err
	}
	return &Writer{f: f, partitionID: h.PartitionID, sizeBytes: int64(len(hdr))}, nil
}

func publish(ctx context.Context, f *os.File, hdr []byte, tmpPath, dir, finalPath string) error {
	if _, err := fsio.WriteFull(ctx, f, hdr, ""); err != nil {
		return err
	}
	if err := fsio.Sync(ctx, f, ""); err != nil {
		return err
	}
	if err := fsio.RenameNoReplace(ctx, tmpPath, finalPath, ""); err != nil {
		return err
	}
	return fsio.SyncDir(ctx, dir, "")
}

// Append čini jedan zapis trajnim. nil znači: svi bajtovi su upisani i
// Sync je uspeo, pa pozivalac sme da objavi stanje (CP2 §16.1).
//
// Zapis koji format ne može da primi je greška pozivaoca: odbija se pre
// ijednog bajta i pisac ostaje upotrebljiv. Svaka I/O greška, uključujući
// IO_ERROR na prva dva hook-a, kvari pisca i vraća tu grešku; pozivalac
// tada ne objavljuje prelaz i particija ide u neuspeh (CP2 §29.2).
func (w *Writer) Append(ctx context.Context, r Record) error {
	if w.broken != nil {
		return fmt.Errorf("%w: %w", ErrWriterBroken, w.broken)
	}
	if r.OperationID.PartitionID != w.partitionID {
		return fmt.Errorf("replog: record for partition %d in log of partition %d",
			r.OperationID.PartitionID, w.partitionID)
	}
	frame, err := EncodeRecord(r)
	if err != nil {
		return err
	}
	// CP2 §29.1: svaki Append nosi sopstvenu vrstu zapisa i identitet.
	ctx = failpoint.WithOperationID(ctx, r.OperationID)
	ctx = failpoint.WithRecordType(ctx, r.Type.String())
	if r.RequestID != "" {
		ctx = failpoint.WithRequestID(ctx, r.RequestID)
	}
	evidence := failpoint.JournalRecord{Offset: w.sizeBytes, Length: len(frame), RecordType: r.Type.String(),
		OperationID: r.OperationID, OperationDigest: r.Digest.String()}
	n, err := fsio.WriteFull(failpoint.WithJournalRecord(ctx, evidence), w.f, frame, FPBeforeRecordAppend)
	w.sizeBytes += int64(n)
	if err != nil {
		return w.fail(err)
	}
	evidence.BytesWritten = n
	if err := fsio.Sync(failpoint.WithJournalRecord(ctx, evidence), w.f, FPAfterAppendBeforeSync); err != nil {
		return w.fail(err)
	}
	// Zapis je trajan; ovde test proverava da se stanje izvodi sa diska.
	evidence.Forced = true
	if err := hit(failpoint.WithJournalRecord(ctx, evidence), FPAfterSyncBeforePublish); err != nil {
		return w.fail(err)
	}
	return nil
}

func (w *Writer) fail(err error) error {
	w.broken = err
	return err
}

// SizeBytes vraća bajtove koje je fajl primio, zaglavlje uključeno; posle
// greške uključuje i delimičan okvir koji će oporavak odseći.
func (w *Writer) SizeBytes() int64 { return w.sizeBytes }

// Close zatvara fajl i odbija dalja dopisivanja. Svaki zapis je već prošao
// Sync, pa Close nije korak trajnosti, ali greška se vraća za log.
func (w *Writer) Close() error {
	if w.broken == nil {
		w.broken = errors.New("replog: writer closed")
	}
	return w.f.Close()
}

var (
	// ErrNotTornTail: odseca se samo TORN_TAIL dnevnik.
	ErrNotTornTail = errors.New("replog: log is not a torn tail")
	// ErrScanMismatch: rezultat skeniranja ne opisuje fajl kakav je sada,
	// pa mu se ValidEnd ne sme verovati.
	ErrScanMismatch = errors.New("replog: scan result does not match log file")
)

// TruncateTail odseca dnevnik na path na res.ValidEnd i radi Sync. res mora
// biti TORN_TAIL rezultat skeniranja ovog fajla iste veličine, pa se
// oštećen dnevnik ili zastareo rezultat nikad ne odseca greškom. Posle nil
// novo skeniranje je VALID i ponovljen oporavak ništa ne odseca.
func TruncateTail(ctx context.Context, path string, res ScanResult) error {
	if res.Status != StatusTornTail {
		return ErrNotTornTail
	}
	if res.ValidEnd < MinHeaderSize || res.ValidEnd >= res.FileSize {
		return ErrScanMismatch
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := truncateOpen(ctx, f, res); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func truncateOpen(ctx context.Context, f *os.File, res ScanResult) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() != res.FileSize {
		return ErrScanMismatch
	}
	if err := fsio.Truncate(ctx, f, res.ValidEnd, ""); err != nil {
		return err
	}
	return fsio.Sync(ctx, f, "")
}

// OpenWriter nastavlja postojeći dnevnik posle oporavka. Za razliku od CP1
// WAL-a, dnevnik je jedan fajl u koji se samo dopisuje (CP2 §16), pa se
// nastavlja isti fajl. res mora biti VALID skeniranje (posle eventualnog
// TruncateTail ponovljeno) ovog fajla iste veličine.
func OpenWriter(path string, res ScanResult) (*Writer, error) {
	if res.Status != StatusValid {
		return nil, fmt.Errorf("replog: cannot append to a %s log", res.Status)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err == nil && st.Size() != res.FileSize {
		err = ErrScanMismatch
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return &Writer{f: f, partitionID: res.Header.PartitionID, sizeBytes: res.FileSize}, nil
}
