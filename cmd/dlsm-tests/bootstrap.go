// Owner: Fića. Only for fresh CP2 test projects. The metadata component
// owns canonical bytes and supplies the complete §9.1 command.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"dlsm/test/harness"
)

func bootstrapProject(ctx context.Context, args []string, stderr io.Writer) (code int) {
	if len(args) != 5 {
		return 2
	}
	seed, err := harness.ParseSeed(args[3])
	if err != nil || !harness.ValidRequestID(args[2]) {
		return 2
	}
	seconds, err := strconv.Atoi(args[1])
	if err != nil || seconds < 1 || seconds > 45 {
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
	defer cancel()
	fail := func(err error) int {
		fmt.Fprintln(stderr, "cluster bootstrap:", err)
		return 1
	}
	trace := harness.NewTrace(args[2], seed, os.Getenv(EnvRunID))
	defer func() {
		if err := trace.WriteFile(args[4]); err != nil {
			code = fail(err)
		}
	}()
	cmd, err := harness.ReadBootstrap(args[0])
	if err != nil {
		trace.Note("bootstrap", err.Error())
		return fail(err)
	}
	var nodes [3]*harness.Client
	for i := range nodes {
		name := fmt.Sprintf("meta-%d", i+1)
		nodes[i] = harness.NewClusterClient(harness.ClusterEndpoints{NodeID: name,
			PeerURL: "http://" + name + ":8081", AdminURL: "http://" + name + ":8082"}, trace, nil, "bootstrap")
	}
	if err := harness.WaitMetadataLive(ctx, nodes); err != nil {
		return fail(err)
	}
	reply, err := harness.MetadataCall(ctx, nodes, 0, "bootstrap.0", cmd)
	if err != nil {
		return fail(err)
	}
	if reply.Envelope.Code == "ALREADY_BOOTSTRAPPED" {
		return fail(fmt.Errorf("expected an empty metadata group"))
	}
	res, err := harness.MetadataCall(ctx, nodes, 1, "bootstrap.1", nil)
	if err != nil {
		return fail(err)
	}
	if err := harness.VerifyMap(res, cmd); err != nil {
		return fail(err)
	}
	return 0
}
