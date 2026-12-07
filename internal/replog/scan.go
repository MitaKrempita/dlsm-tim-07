// Vlasnik: Paja.
//
// scan.go čita ceo dnevnik od početka do kraja, gradi oporavljeno stanje i
// klasifikuje fajl. Oporavak ga koristi za stanje i tačku odsecanja, a
// inspect replication za izveštaj. Kao CP1 WAL, nepotpun kraj su samo dva
// slučaja: EOF preseca 8-bajtnu zaštićenu dužinu, ili važeća dužina
// deklariše okvir koji prelazi EOF. Sve ostalo, i loš CRC poslednjeg okvira,
// je oštećenje. Skener nikad ne menja fajl.

package replog

import (
	"io"
	"os"
)

// Status klasifikuje bajtove fajla (CP2 §28.2).
type Status int

const (
	// StatusValid: zaglavlje i svi okviri su ispravni i fajl se završava
	// tačno posle poslednjeg okvira.
	StatusValid Status = iota
	// StatusTornTail: sve pre ValidEnd je ispravno, a od ValidEnd do EOF je
	// nepotpun završni okvir; oporavak sme da odseče na ValidEnd.
	StatusTornTail
	// StatusCorrupt: bajtovi na ValidEnd nisu ispravni; ništa se ne
	// odseca ni ne preskače.
	StatusCorrupt
)

func (s Status) String() string {
	switch s {
	case StatusValid:
		return "VALID"
	case StatusTornTail:
		return "TORN_TAIL"
	case StatusCorrupt:
		return "CORRUPT"
	}
	return "UNKNOWN"
}

// ScanResult opisuje dnevnik posle skeniranja samo za čitanje.
type ScanResult struct {
	Header   Header
	Status   Status
	FileSize int64
	Records  int
	// ValidEnd je offset odmah posle poslednjeg ispravnog okvira (ili
	// zaglavlja). VALID: == FileSize. TORN_TAIL: tačka odsecanja.
	// CORRUPT: početak lošeg zaglavlja ili okvira.
	ValidEnd int64
	// Category i Reason postoje samo za CORRUPT.
	Category string
	Reason   string
	// State je stanje izgrađeno iz svih ispravnih okvira pre ValidEnd.
	State State
}

// Classification vraća klasu za inspektor (CP2 §28.2), redom važnosti:
// CORRUPT, pa UNRESOLVED_PREPARE (particija ne sme biti spremna), pa
// TORN_TAIL, pa VALID.
func (r ScanResult) Classification() string {
	switch {
	case r.Status == StatusCorrupt:
		return "CORRUPT"
	case len(r.State.Unresolved()) > 0:
		return "UNRESOLVED_PREPARE"
	}
	return r.Status.String()
}

// Corruption vraća rezultat kao *CorruptionError, ili nil.
func (r ScanResult) Corruption() *CorruptionError {
	if r.Status != StatusCorrupt {
		return nil
	}
	return &CorruptionError{PartitionID: r.Header.PartitionID, Offset: r.ValidEnd, Reason: r.Reason, category: r.Category}
}

// Scan čita dnevnik na path i zove fn za svaki ispravan zapis redom u
// fajlu, sa njegovim offset-om (za inspektor; može biti nil). Record.Key i
// Value pokazuju u bafer tog jednog okvira. Greška je samo za I/O i za
// grešku iz fn; oštećenje je u ScanResult.
func Scan(path string, fn func(offset int64, r Record) error) (ScanResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return ScanResult{}, err
	}
	defer f.Close() // samo čitanje: greška Close-a ne gubi podatke
	st, err := f.Stat()
	if err != nil {
		return ScanResult{}, err
	}
	return scan(f, st.Size(), fn)
}

func scan(r io.ReaderAt, size int64, fn func(int64, Record) error) (ScanResult, error) {
	res := ScanResult{FileSize: size}
	// Dnevnik postoji tek posle sync-a celog zaglavlja i rename-a, pa
	// kratko zaglavlje nikad nije nepotpun kraj.
	if size < HeaderPrefixSize {
		return res.corrupt(defect{CategoryHeader, "header incomplete"}), nil
	}
	prefix := make([]byte, HeaderPrefixSize)
	if err := readFullAt(r, prefix, 0); err != nil {
		return res, err
	}
	hsize, d := headerSize(prefix)
	if d.category != "" {
		return res.corrupt(d), nil
	}
	if size < int64(hsize) {
		return res.corrupt(defect{CategoryHeader, "header incomplete"}), nil
	}
	hdr := make([]byte, hsize)
	if err := readFullAt(r, hdr, 0); err != nil {
		return res, err
	}
	if res.Header, d = decodeHeader(hdr); d.category != "" {
		return res.corrupt(d), nil
	}
	res.State = State{PartitionID: res.Header.PartitionID, Epoch: res.Header.CreationEpoch}
	res.ValidEnd = int64(hsize)

	var lp [lengthPrefixSize]byte
	for {
		off := res.ValidEnd
		remain := size - off
		if remain == 0 {
			res.Status = StatusValid
			return res, nil
		}
		if remain < lengthPrefixSize { // nepotpun kraj (a)
			res.Status = StatusTornTail
			return res, nil
		}
		if err := readFullAt(r, lp[:], off); err != nil {
			return res, err
		}
		total, d := checkLengthPrefix(lp[:])
		if d.category != "" {
			return res.corrupt(d), nil
		}
		if int64(total) > remain { // nepotpun kraj (b)
			res.Status = StatusTornTail
			return res, nil
		}
		buf := make([]byte, total) // total ≤ MaxFrameLen
		if err := readFullAt(r, buf, off); err != nil {
			return res, err
		}
		rec, d := decodeRecord(buf)
		if d.category != "" {
			return res.corrupt(d), nil
		}
		if d := res.State.apply(rec); d.category != "" {
			return res.corrupt(d), nil
		}
		if fn != nil {
			if err := fn(off, rec); err != nil {
				return res, err
			}
		}
		res.Records++
		res.ValidEnd = off + int64(total)
	}
}

func (r ScanResult) corrupt(d defect) ScanResult {
	r.Status = StatusCorrupt
	r.Category = d.category
	r.Reason = d.reason
	return r
}

// readFullAt čita tačno len(b) bajtova na off; veličina je već proverena,
// pa je kratko čitanje I/O problem ili fajl promenjen ispod skenera.
func readFullAt(r io.ReaderAt, b []byte, off int64) error {
	n, err := r.ReadAt(b, off)
	if n == len(b) {
		return nil
	}
	if err == nil || err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return err
}
