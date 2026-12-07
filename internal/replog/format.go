// Vlasnik: Paja.
//
// format.go sadrži delove formata koji se tiču celog fajla
// replication/replication.log: zaglavlje, granice dužina, CRC32C i
// kategorije oštećenja. Okviri P/C/A su u record.go. Fajl nastaje
// protokolom tmp → sync → rename → sync direktorijuma, pa je zaglavlje
// kraće od deklarisanog uvek oštećenje, nikad nepotpun kraj (isto kao CP1
// WAL segment). Tačni bajtovi: FORMAT.md, „Replikacioni dnevnik: zaglavlje“.

package replog

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"dlsm/internal/protocol"
)

// Raspored zaglavlja (CP2 §16.1, FORMAT.md). Svi celi brojevi big-endian.
//
//	offset   veličina polje
//	0        8        magic "LSMREPL1"
//	8        2        formatVersion (u16) = 1
//	10       2        rezervisano (u16) = 0
//	12       4        partitionId (u32), 0..15
//	16       8        creationEpoch (u64), > 0
//	24       32       configurationDigest (SHA-256)
//	56       1        nodeIdLength (u8), 1..64
//	57       n        nodeId (ASCII [A-Za-z0-9._:-])
//	57+n     4        CRC32C nad bajtovima 0..56+n
const (
	FormatVersion = 1
	headerMagic   = "LSMREPL1"

	// HeaderPrefixSize je deo zaglavlja pre nodeId; iz njega se čita
	// nodeIdLength, pa tek onda ostatak.
	HeaderPrefixSize = 57
	MinHeaderSize    = HeaderPrefixSize + 1 + 4        // 62
	MaxHeaderSize    = HeaderPrefixSize + MaxIDLen + 4 // 125
	nodeIDLenOffset  = 56
)

// MaxIDLen je najveća dužina nodeId u zaglavlju i requestId u PREPARE
// zapisu; obe koriste azbuku X-Request-Id (CLAUDE.md §6).
const MaxIDLen = 64

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// checksum je CRC32C (Castagnoli), isto kao CP1 WAL.
func checksum(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// Kategorije oštećenja replikacionog dnevnika (CLAUDE.md §10-G13, §11).
// Prefiks REPLOG_ razlikuje ih od CP1 WAL kategorija. Postaju polje
// „category“ u logu i u lastProtocolError; testovi ih porede, pa se imena
// ne menjaju. Imena su predlog Paje i čekaju saglasnost Bokija, Dimija i
// Mite pre upotrebe u oporavku (zadatak 4).
const (
	// CategoryHeader: zaglavlje je prekratko, nodeIdLength je van opsega
	// ili polje iza važećeg CRC-a nije ispravno.
	CategoryHeader = "REPLOG_HEADER"
	// CategoryFrame: provera polja okvira nije prošla iza važeće dužine.
	CategoryFrame = "REPLOG_FRAME"
	// CategoryLengthGuard: zaštićena dužina ne prolazi komplement ili je
	// van MinFrameLen..MaxFrameLen.
	CategoryLengthGuard = "REPLOG_LENGTH_GUARD"
	// CategoryChecksum: CRC32C zaglavlja ili okvira ne odgovara.
	CategoryChecksum = "REPLOG_CHECKSUM"
)

// defect je razlog zašto bajtovi nisu ispravni: stabilna kategorija za
// mašine i razlog za ljude. Nulta vrednost znači da su bajtovi prošli
// proveru. Svaka provera imenuje svoju kategoriju.
type defect struct {
	category string
	reason   string
}

// CorruptionError opisuje bajtove koji postoje, ali nisu ispravni. Nikad
// se ne koristi za nepotpun kraj: to je status skeniranja (zadatak 4).
type CorruptionError struct {
	PartitionID uint32 // particija čiji je dnevnik
	Offset      int64  // offset lošeg zaglavlja ili okvira u fajlu
	Reason      string // razlog za logove i inspektor
	category    string // jedna od Category* konstanti
}

// Category vraća stabilnu kategoriju oštećenja.
func (e *CorruptionError) Category() string { return e.category }

// Error imenuje particiju, nikad putanju (CLAUDE.md §10-A15).
func (e *CorruptionError) Error() string {
	return fmt.Sprintf("replication log p-%02d corrupt at offset %d: %s: %s",
		e.PartitionID, e.Offset, e.category, e.Reason)
}

// Header je dekodirano zaglavlje dnevnika. Poređenje sa očekivanim
// identitetom (particija iz imena direktorijuma, nodeId čvora, digest
// konfiguracije) radi onaj ko otvara dnevnik, ne dekoder.
type Header struct {
	PartitionID         uint32
	CreationEpoch       uint64
	ConfigurationDigest protocol.Digest
	NodeID              string
}

// validID proverava nodeId i requestId: 1..64 znaka [A-Za-z0-9._:-].
func validID(b []byte) bool {
	if len(b) < 1 || len(b) > MaxIDLen {
		return false
	}
	for _, c := range b {
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9':
		case c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// EncodeHeader vraća bajtove zaglavlja za nov dnevnik. Neispravan ulaz je
// greška pozivaoca i odbija se pre ijednog bajta.
func EncodeHeader(h Header) ([]byte, error) {
	if h.PartitionID >= protocol.PartitionCount || h.CreationEpoch == 0 || !validID([]byte(h.NodeID)) {
		return nil, fmt.Errorf("replog: invalid header %+v", h)
	}
	n := len(h.NodeID)
	b := make([]byte, HeaderPrefixSize+n+4)
	copy(b[0:8], headerMagic)
	binary.BigEndian.PutUint16(b[8:10], FormatVersion)
	binary.BigEndian.PutUint16(b[10:12], 0)
	binary.BigEndian.PutUint32(b[12:16], h.PartitionID)
	binary.BigEndian.PutUint64(b[16:24], h.CreationEpoch)
	copy(b[24:56], h.ConfigurationDigest[:])
	b[nodeIDLenOffset] = byte(n)
	copy(b[HeaderPrefixSize:], h.NodeID)
	crcAt := HeaderPrefixSize + n
	binary.BigEndian.PutUint32(b[crcAt:], checksum(b[:crcAt]))
	return b, nil
}

// headerSize čita nodeIdLength iz prvih HeaderPrefixSize bajtova i vraća
// ukupnu dužinu zaglavlja. Dužina van 1..64 je oštećenje pre bilo kakvog
// daljeg čitanja.
func headerSize(prefix []byte) (int, defect) {
	if len(prefix) < HeaderPrefixSize {
		return 0, defect{CategoryHeader, "header incomplete"}
	}
	n := int(prefix[nodeIDLenOffset])
	if n < 1 || n > MaxIDLen {
		return 0, defect{CategoryHeader, "node id length out of range"}
	}
	return HeaderPrefixSize + n + 4, defect{}
}

// decodeHeader proverava celo zaglavlje (len(b) == headerSize). CRC se
// proverava pre polja, da oštećen bajt bude prijavljen kao CHECKSUM, a ne
// kao zavaravajuća greška polja (isti redosled kao CP1 WAL).
func decodeHeader(b []byte) (Header, defect) {
	size, d := headerSize(b)
	if d.category != "" {
		return Header{}, d
	}
	if len(b) != size {
		return Header{}, defect{CategoryHeader, "header incomplete"}
	}
	crcAt := size - 4
	if binary.BigEndian.Uint32(b[crcAt:]) != checksum(b[:crcAt]) {
		return Header{}, defect{CategoryChecksum, "header checksum mismatch"}
	}
	if string(b[0:8]) != headerMagic {
		return Header{}, defect{CategoryHeader, "bad magic"}
	}
	if binary.BigEndian.Uint16(b[8:10]) != FormatVersion {
		return Header{}, defect{CategoryHeader, "unsupported format version"}
	}
	if binary.BigEndian.Uint16(b[10:12]) != 0 {
		return Header{}, defect{CategoryHeader, "header reserved field not zero"}
	}
	h := Header{
		PartitionID:   binary.BigEndian.Uint32(b[12:16]),
		CreationEpoch: binary.BigEndian.Uint64(b[16:24]),
		NodeID:        string(b[HeaderPrefixSize:crcAt]),
	}
	copy(h.ConfigurationDigest[:], b[24:56])
	switch {
	case h.PartitionID >= protocol.PartitionCount:
		return Header{}, defect{CategoryHeader, "partition id out of range"}
	case h.CreationEpoch == 0:
		return Header{}, defect{CategoryHeader, "creation epoch is zero"}
	case !validID(b[HeaderPrefixSize:crcAt]):
		return Header{}, defect{CategoryHeader, "invalid node id"}
	}
	return h, defect{}
}
