// Vlasnik: Paja.
//
// inspect_replication.go je "dlsm inspect replication" (CP2 §28.2). Isti
// skener koji koristi oporavak (replog.Scan) čita jedan dnevnik i ispisuje
// jedan JSON objekat: klasu, zaglavlje, oporavljene indekse i zapise po
// offset-u. Samo čita: bez LOCK-a, bez odsecanja, bez popravke. Vrednosti
// se ne ispisuju, samo dužine (CP2 §28.2). Putanje su relativne.
//
// Izlaz 0 za VALID, TORN_TAIL i UNRESOLVED_PREPARE (bajtovi su ispravni,
// klasa je u izlazu), 1 za CORRUPT, nedostajući dnevnik ili I/O grešku.

package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"

	"dlsm/internal/replog"
)

func init() {
	registerInspector(inspectReplication, inspectReplicationLog)
}

type replInspection struct {
	Format         string              `json:"format"`
	FormatVersion  int                 `json:"formatVersion"`
	RecordVersion  int                 `json:"recordVersion"`
	File           string              `json:"file"`
	Classification string              `json:"classification"`
	Status         string              `json:"status"`
	FileSize       int64               `json:"fileSize"`
	ValidEnd       int64               `json:"validEnd"`
	Header         *replHeader         `json:"header"`
	PreparedIndex  uint64              `json:"preparedIndex"`
	CommitIndex    uint64              `json:"commitIndex"`
	AppliedIndex   uint64              `json:"appliedIndex"`
	Unresolved     []string            `json:"unresolvedPrepares"`
	TornTail       *walTornTailInspect `json:"tornTail"`
	Corruption     *replCorruption     `json:"corruption"`
	Records        []replRecord        `json:"records"`
}

type replHeader struct {
	PartitionID         uint32 `json:"partitionId"`
	CreationEpoch       uint64 `json:"creationEpoch"`
	ConfigurationDigest string `json:"configurationDigest"`
	NodeID              string `json:"nodeId"`
}

type replCorruption struct {
	Offset   int64  `json:"offset"`
	Category string `json:"category"`
	Reason   string `json:"reason"`
}

type replRecord struct {
	Offset              int64  `json:"offset"`
	Type                string `json:"type"`
	OperationID         string `json:"operationId"`
	PartitionID         uint32 `json:"partitionId"`
	Epoch               uint64 `json:"epoch"`
	PartitionSequence   uint64 `json:"partitionSequence"`
	Digest              string `json:"operationDigest"`
	Kind                string `json:"kind,omitempty"`
	KeyLength           *int   `json:"keyLength,omitempty"`
	ValueLength         *int   `json:"valueLength,omitempty"`
	RequestID           string `json:"requestId,omitempty"`
	LocalEngineSequence int64  `json:"localEngineSequence,omitempty"`
}

func inspectReplicationLog(req InspectRequest) int {
	rel := filepath.Join("partitions", fmt.Sprintf("p-%02d", req.Partition), "replication", replog.FileName)
	out := replInspection{
		Format: "LSMREPL1", FormatVersion: replog.FormatVersion, RecordVersion: replog.RecordVersion,
		File: rel, Unresolved: []string{}, Records: []replRecord{},
	}
	res, err := replog.Scan(filepath.Join(req.DataDir, rel), func(off int64, r replog.Record) error {
		rr := replRecord{
			Offset: off, Type: r.Type.String(), OperationID: r.OperationID.String(),
			PartitionID: r.OperationID.PartitionID, Epoch: r.OperationID.Epoch,
			PartitionSequence: r.OperationID.PartitionSequence, Digest: r.Digest.String(),
			LocalEngineSequence: r.LocalEngineSequence,
		}
		if r.Type == replog.TypePrepare {
			k, v := len(r.Key), len(r.Value)
			rr.Kind, rr.KeyLength, rr.ValueLength, rr.RequestID = r.Kind.String(), &k, &v, r.RequestID
		}
		out.Records = append(out.Records, rr)
		return nil
	})
	if err != nil {
		// Greška iz os sadrži apsolutnu putanju; ispisuje se samo relativna.
		fmt.Fprintf(req.Stderr, "dlsm inspect replication: cannot read %s\n", rel)
		return exitFail
	}
	out.Classification = res.Classification()
	out.Status, out.FileSize, out.ValidEnd = res.Status.String(), res.FileSize, res.ValidEnd
	if res.Status != replog.StatusCorrupt || res.ValidEnd > 0 {
		h := res.Header
		out.Header = &replHeader{h.PartitionID, h.CreationEpoch, h.ConfigurationDigest.String(), h.NodeID}
	}
	s := res.State
	out.PreparedIndex, out.CommitIndex, out.AppliedIndex = s.PreparedIndex, s.CommitIndex, s.AppliedIndex
	for _, id := range s.Unresolved() {
		out.Unresolved = append(out.Unresolved, id.String())
	}
	switch res.Status {
	case replog.StatusTornTail:
		out.TornTail = &walTornTailInspect{FrameOffset: res.ValidEnd, EOF: res.FileSize}
	case replog.StatusCorrupt:
		out.Corruption = &replCorruption{Offset: res.ValidEnd, Category: res.Category, Reason: res.Reason}
	}
	enc := json.NewEncoder(req.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		return exitFail
	}
	if res.Status == replog.StatusCorrupt {
		return exitFail
	}
	return exitOK
}
