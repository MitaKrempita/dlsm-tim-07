// Owner: Dimi.
//
// inspect.go is the read-only report behind "dlsm inspect sstable" (spec
// §25). It reuses the same decoders and the same structural walk as
// startup, reports every region's checksum state, the footer, the index
// entries, the blocks with their offsets and every record with a clear
// difference between a tombstone and an empty value. It never writes,
// truncates or removes anything. The JSON shape of records and bloom is
// the contract Mita's maintenance scenarios read (test/scenarios). In a
// version 2 table every record also shows its replication identity, in the
// shape inspect wal uses (replication: operationId, partitionId, epoch,
// partitionSequence, operationDigest); the version 1 report is unchanged.

package sstable

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"dlsm/internal/record"
)

// Inspection statuses.
const (
	StatusValid   = "VALID"
	StatusCorrupt = "CORRUPT"
)

// Inspection is the report of one table file.
type Inspection struct {
	Format        string `json:"format"`
	FormatVersion int    `json:"formatVersion"`
	File          string `json:"file"`
	// TableID is the footer's tableId, or the one the file name carries
	// when the footer did not validate; 0 when neither is known.
	TableID  int64  `json:"tableId"`
	Status   string `json:"status"`
	FileSize int64  `json:"fileSize"`
	// ExpectedSizeBytes is the manifest's sizeBytes the file was checked
	// against, 0 when the caller knew none.
	ExpectedSizeBytes int64               `json:"expectedSizeBytes"`
	Checksums         InspectChecksums    `json:"checksums"`
	Footer            *InspectFooter      `json:"footer"` // null when it did not validate
	Index             []InspectIndexEntry `json:"index"`
	Blocks            []InspectBlock      `json:"blocks"`
	Records           []InspectRecord     `json:"records"`
	Bloom             *InspectBloom       `json:"bloom"` // null when it did not validate
	Corruption        *InspectCorruption  `json:"corruption"`
}

// InspectChecksums holds the state of each region: OK, MISMATCH (the CRC
// failed), INVALID (the CRC held, a field did not) or NOT_CHECKED (the
// walk stopped before it).
type InspectChecksums struct {
	Header string `json:"header"`
	Footer string `json:"footer"`
	Index  string `json:"index"`
	Bloom  string `json:"bloom"`
	Blocks string `json:"blocks"`
}

// InspectFooter is the decoded footer.
type InspectFooter struct {
	DataOffset  int64  `json:"dataOffset"`
	DataLength  int64  `json:"dataLength"`
	IndexOffset int64  `json:"indexOffset"`
	IndexLength int64  `json:"indexLength"`
	BloomOffset int64  `json:"bloomOffset"`
	BloomLength int64  `json:"bloomLength"`
	BlockCount  int64  `json:"blockCount"`
	EntryCount  int64  `json:"entryCount"`
	MinSequence int64  `json:"minSequence"`
	MaxSequence int64  `json:"maxSequence"`
	MinKey      string `json:"minKey"`
	MaxKey      string `json:"maxKey"`
}

// InspectIndexEntry is one sparse index entry, in key order.
type InspectIndexEntry struct {
	FirstKey string `json:"firstKey"`
	Offset   int64  `json:"offset"`
	Length   int64  `json:"length"`
}

// InspectBlock is one validated data block, in file order.
type InspectBlock struct {
	Block       int    `json:"block"`
	Offset      int64  `json:"offset"`
	Length      int64  `json:"length"`
	RecordCount int    `json:"recordCount"`
	Checksum    string `json:"checksum"`
}

// InspectRecord is one record, in file order. Value is the Base64 of the
// value for PUT ("" for an empty value) and null for a tombstone, so the
// two never look alike (CLAUDE.md §10-B15).
type InspectRecord struct {
	Block       int     `json:"block"`
	Key         string  `json:"key"`
	Sequence    int64   `json:"sequence"`
	Kind        string  `json:"kind"`
	Tombstone   bool    `json:"tombstone"`
	ValueLength int     `json:"valueLength"`
	Value       *string `json:"value"`
	BloomMaybe  bool    `json:"bloomMaybe"`
	// Replication is the identity of a version 2 record; absent in a
	// version 1 table, so the CP1 report does not change.
	Replication *InspectReplication `json:"replication,omitempty"`
}

// InspectReplication is the replication identity of one record (CP2
// §12.1), in the shape of inspect wal.
type InspectReplication struct {
	OperationID       string `json:"operationId"` // p<p>-e<e>-s<s> (CP2 §14.1)
	PartitionID       uint32 `json:"partitionId"`
	Epoch             uint64 `json:"epoch"`
	PartitionSequence uint64 `json:"partitionSequence"`
	OperationDigest   string `json:"operationDigest"` // 64 lowercase hex
}

// InspectBloom is the decoded filter; Bits is the Base64 of the m/8 bytes.
type InspectBloom struct {
	HashID   uint16 `json:"hashId"`
	Hash     string `json:"hash"`
	K        uint16 `json:"k"`
	M        uint64 `json:"m"`
	N        uint64 `json:"n"`
	BitOrder string `json:"bitOrder"`
	Bits     string `json:"bits"`
}

// InspectCorruption describes the first defect the walk met.
type InspectCorruption struct {
	Category string `json:"category"`
	Region   string `json:"region"`
	Offset   int64  `json:"offset"`
	Reason   string `json:"reason"`
}

// Inspect is Standalone.Inspect: the report of a version 1 table.
func Inspect(path string, expectedSizeBytes int64) (*Inspection, error) {
	return Standalone.Inspect(path, expectedSizeBytes)
}

// Inspect reports the table file at path as a table of fm's version.
// expectedSizeBytes is the manifest's sizeBytes when known, 0 otherwise. A
// corrupt file, including a table of another version, is a VALID call with
// Status CORRUPT; the error is only for a file that cannot be read at all
// (missing, not regular, I/O).
func (fm Format) Inspect(path string, expectedSizeBytes int64) (*Inspection, error) {
	l, err := fm.layout()
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	name := filepath.Base(path)
	if !st.Mode().IsRegular() {
		return nil, errors.New("sstable " + name + ": not a regular file")
	}
	out := &Inspection{
		Format:            headerMagic,
		FormatVersion:     int(l.version),
		File:              name,
		Status:            StatusValid,
		FileSize:          st.Size(),
		ExpectedSizeBytes: expectedSizeBytes,
		Index:             make([]InspectIndexEntry, 0),
		Blocks:            make([]InspectBlock, 0),
		Records:           make([]InspectRecord, 0),
	}
	out.TableID, _ = ParseTableFileName(name)

	w := &walker{r: f, l: l, size: st.Size(), expected: expectedSizeBytes, file: name, nameTableID: out.TableID}
	// run decodes the filter before it reads any block, so w.bloom is set
	// whenever onBlock runs.
	w.onBlock = func(i int, e indexEntry, frame []byte, recs []record.Record) {
		out.Blocks = append(out.Blocks, InspectBlock{Block: i, Offset: e.offset, Length: e.length, RecordCount: len(recs), Checksum: ChecksumOK})
		for _, r := range recs {
			ir := InspectRecord{Block: i, Key: string(r.Key), Sequence: r.MutationSequence, ValueLength: len(r.Value), BloomMaybe: w.bloom.mayContain(r.Key)}
			switch r.Kind {
			case record.KindPut:
				ir.Kind = "PUT"
				v := base64.StdEncoding.EncodeToString(r.Value)
				ir.Value = &v
			case record.KindDelete:
				ir.Kind, ir.Tombstone = "DELETE", true
			}
			if id := r.Replication; id != nil {
				ir.Replication = &InspectReplication{
					OperationID:       fmt.Sprintf("p%d-e%d-s%d", id.PartitionID, id.Epoch, id.PartitionSequence),
					PartitionID:       id.PartitionID,
					Epoch:             id.Epoch,
					PartitionSequence: id.PartitionSequence,
					OperationDigest:   hex.EncodeToString(id.Digest[:]),
				}
			}
			out.Records = append(out.Records, ir)
		}
	}
	runErr := w.run()

	out.Checksums = InspectChecksums{Header: w.headerState, Footer: w.footerState, Index: w.indexState, Bloom: w.bloomState, Blocks: w.blocksState}
	if w.footer.tableID != 0 { // the footer decoded; its stats may still have failed
		fo := w.footer
		out.TableID = fo.tableID
		out.Footer = &InspectFooter{
			DataOffset: fo.dataOffset, DataLength: fo.dataLength,
			IndexOffset: fo.indexOffset, IndexLength: fo.indexLength,
			BloomOffset: fo.bloomOffset, BloomLength: fo.bloomLength,
			BlockCount: fo.blockCount, EntryCount: fo.entryCount,
			MinSequence: fo.minSequence, MaxSequence: fo.maxSequence,
			MinKey: string(fo.minKey), MaxKey: string(fo.maxKey),
		}
	}
	for _, e := range w.index {
		out.Index = append(out.Index, InspectIndexEntry{FirstKey: string(e.firstKey), Offset: e.offset, Length: e.length})
	}
	if w.bloom != nil {
		out.Bloom = &InspectBloom{
			HashID: w.bloom.hashID, Hash: BloomHashName, K: w.bloom.k, M: w.bloom.m, N: w.bloom.n,
			BitOrder: BloomBitOrder, Bits: base64.StdEncoding.EncodeToString(w.bloom.bits),
		}
	}
	if runErr != nil {
		var ce *CorruptionError
		if !errors.As(runErr, &ce) {
			return nil, runErr
		}
		out.Status = StatusCorrupt
		out.Corruption = &InspectCorruption{Category: ce.Code, Region: ce.Region, Offset: ce.Offset, Reason: ce.Reason}
		if ce.Region == "block" && ce.Code == CategoryDataBlock {
			out.Blocks = append(out.Blocks, InspectBlock{Block: len(out.Blocks), Offset: ce.Offset, Length: w.index[len(out.Blocks)].length, RecordCount: 0, Checksum: w.blocksState})
		}
	}
	return out, nil
}
