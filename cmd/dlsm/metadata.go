package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"dlsm/internal/failpoint"
	"dlsm/internal/metadata"
	"dlsm/internal/partition"
	"dlsm/internal/protocol"
	"dlsm/internal/record"
	"dlsm/internal/transport"
)

func metadataCommand(args []string, bootstrap bool, stdout, stderr io.Writer) int {
	cmd := metadata.Initial()
	enc := json.NewEncoder(stdout)
	if bootstrap && len(args) == 1 && args[0] == "--print" {
		if err := enc.Encode(cmd); err != nil {
			return exitFail
		}
		return exitOK
	}
	key := ""
	if !bootstrap && len(args) == 2 && args[0] == "routing" && record.ValidKey([]byte(args[1])) {
		key = args[1]
	} else if (bootstrap && len(args) != 0) || (!bootstrap && (len(args) != 1 || args[0] != "metadata")) {
		return exitUsage
	}
	client := transport.New(map[string]string{
		"meta-1": "http://meta-1:8081", "meta-2": "http://meta-2:8081", "meta-3": "http://meta-3:8081",
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	req := protocol.Request{ProtocolVersion: protocol.Version, MessageType: protocol.MetadataLookup,
		SourceNodeID: "dbctl", TargetNodeID: "meta-1", RequestID: "metadata-cli"}
	if bootstrap {
		req.Bootstrap = &cmd
	}
	res, err := client.DoMetadata(failpoint.WithRequestID(ctx, req.RequestID), req)
	if err != nil || (bootstrap && res.Code != protocol.CodeBootstrapped && res.Code != protocol.CodeAlreadyBootstrapped) ||
		(!bootstrap && !metadata.ValidMap(res)) {
		fmt.Fprintf(stderr, "metadata request failed (%s): %v\n", res.Code, err)
		return exitFail
	}
	if key != "" {
		hash, prefix := partition.Hash([]byte(key))
		p := prefix % partition.Count
		err = enc.Encode(struct {
			Key              string `json:"key"`
			Digest           string `json:"digest"`
			DigestPrefix     string `json:"digestPrefix"`
			UnsignedPrefix   uint32 `json:"unsignedPrefix"`
			MetadataRevision uint64 `json:"metadataRevision"`
			protocol.Assignment
		}{key, fmt.Sprintf("%x", hash), fmt.Sprintf("%08x", prefix), prefix, res.MetadataRevision, res.Partitions[p]})
	} else {
		err = enc.Encode(res)
	}
	if err != nil {
		return exitFail
	}
	return exitOK
}
