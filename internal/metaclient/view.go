package metaclient

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"dlsm/internal/metadata"
	"dlsm/internal/protocol"
)

var ErrUnavailable = errors.New("metadata unavailable")

type View struct {
	response protocol.Response
}

func (v *View) Revision() uint64 { return v.response.MetadataRevision }

func (v *View) Authority(p uint32) protocol.Authority {
	if p >= uint32(len(v.response.Partitions)) {
		return protocol.Authority{}
	}
	a := v.response.Partitions[p]
	return protocol.Authority{
		MetadataRevision: v.Revision(), Epoch: a.Epoch, PrimaryNodeID: a.PrimaryID,
		ReplicaIDs: slices.Clone(a.ReplicaIDs),
	}
}

func (v *View) Response() protocol.Response {
	return cloneMap(v.response)
}

func cloneMap(res protocol.Response) protocol.Response {
	res.Partitions = slices.Clone(res.Partitions)
	for i := range res.Partitions {
		res.Partitions[i].ReplicaIDs = slices.Clone(res.Partitions[i].ReplicaIDs)
	}
	return res
}

type Client struct {
	Lookup    func(context.Context, protocol.Request) (protocol.Response, error)
	Published func()
	current   atomic.Pointer[View]
}

func (c *Client) Current() *View { return c.current.Load() }

func (c *Client) Refresh(ctx context.Context, req protocol.Request) (*View, error) {
	res, err := c.Lookup(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !metadata.ValidMap(res) {
		return nil, ErrUnavailable
	}
	view := &View{response: cloneMap(res)}
	c.current.Store(view)
	if c.Published != nil {
		c.Published()
	}
	return view, nil
}
