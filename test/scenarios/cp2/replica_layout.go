package cp2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"dlsm/test/harness"
)

func runRTE006(f *fixture) (err error) {
	work := f.samples()[0]
	p := partition(work.key)
	owner := primary(p)
	id := storage(owner)
	if err := f.mutate((owner+1)%5, harness.PutRequest(work.key, work.value)); err != nil {
		return err
	}
	for i := range 3 {
		if err := harness.WaitConverged(f.ctx, f.nodes[(owner+i)%5], p, 1); err != nil {
			return err
		}
	}
	data, err := f.host(f.ctx, fmt.Sprintf("layout %s %d original", id, p))
	if err != nil {
		return err
	}
	if _, err := f.env.Case.SaveArtifact("layout/root.json", data); err != nil {
		return err
	}
	var root struct {
		NodeID                 string   `json:"nodeId"`
		InitializationComplete bool     `json:"initializationComplete"`
		Partitions             []uint32 `json:"initializedPartitionIds"`
	}
	var expected []uint32
	var extra uint32
	for candidate := uint32(0); candidate < 16; candidate++ {
		if slices.Contains(replicas(candidate), id) {
			expected = append(expected, candidate)
		} else {
			extra = candidate
		}
	}
	if json.Unmarshal(data, &root) != nil || root.NodeID != id || !root.InitializationComplete || !slices.Equal(root.Partitions, expected) {
		return errors.New("storage volume identity does not match assigned partitions")
	}
	if err := harness.WaitReady(f.ctx, f.nodes[owner], nil); err != nil {
		return err
	}
	if _, err := f.point((owner+1)%5, harness.GetRequest(work.key)); err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, cleanErr := f.host(ctx, "layout-clean")
		err = errors.Join(err, cleanErr)
	}()
	for _, mode := range []string{"missing", "extra", "epoch", "identity"} {
		target, want := p, "PARTITION_DATA_MISMATCH"
		if mode == "extra" {
			target, want = extra, "UNASSIGNED_PARTITION_DATA"
		}
		if err := f.transition(f.ctx, fmt.Sprintf("layout %s %d %s", id, target, mode)); err != nil {
			return err
		}
		if err := waitLayoutRejection(f, id, owner, mode, want); err != nil {
			return err
		}
	}
	return nil
}

func waitLayoutRejection(f *fixture, id string, owner int, mode, want string) error {
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		reply := f.nodes[owner].Call(ctx, harness.Request{Port: harness.AdminPort, Method: "GET", Path: "/admin/v1/status"})
		var st struct {
			NodeID    string `json:"nodeId"`
			Lifecycle string `json:"lifecycle"`
			Error     struct {
				Code string `json:"code"`
			} `json:"lastProtocolError"`
		}
		if reply.HTTPStatus == 200 && json.Unmarshal(reply.Body, &st) == nil && st.NodeID == id {
			if st.Lifecycle == "READY" {
				return fmt.Errorf("%s volume became ready", mode)
			}
			if st.Lifecycle == "FAILED" {
				if st.Error.Code != want {
					return fmt.Errorf("%s diagnosis = %s; want %s", mode, st.Error.Code, want)
				}
				ready := f.nodes[owner].Call(ctx, harness.Request{Port: harness.AdminPort, Method: "GET", Path: "/health/ready"})
				if ready.HTTPStatus != 503 {
					return fmt.Errorf("%s: readiness returned %d", mode, ready.HTTPStatus)
				}
				_, err := f.env.Case.SaveArtifact("layout/"+mode+".json", reply.Body)
				return err
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", mode, ctx.Err())
		case <-ticker.C:
		}
	}
}
