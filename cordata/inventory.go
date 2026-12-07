package cordata

import (
	"context"
	"sync"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/xrpc"
)

// Each post has one worker. It requests an inventory before discovering likers
// and finishes reconciling before requesting another. Only requests present at
// the start of a walk can use its records.
type ownerInventories struct {
	mu          sync.Mutex
	pending     map[string]*inventoryRequest
	walking     chan struct{}
	readFollows func(context.Context, *xrpc.Client) (map[string]bool, error)
}

type inventoryRequest struct {
	owner    *ownerInventories
	list     string
	ready    chan struct{}
	excluded map[string]bool
	items    inventory
	err      error
}

func (owner *ownerInventories) request(list string) *inventoryRequest {
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.pending == nil {
		owner.pending = make(map[string]*inventoryRequest)
	}
	req := &inventoryRequest{owner: owner, list: list}
	owner.pending[list] = req
	return req
}

func (req *inventoryRequest) close() {
	owner := req.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.pending[req.list] == req {
		delete(owner.pending, req.list)
	}
}

func (req *inventoryRequest) read(ctx context.Context, client *xrpc.Client) (inventory, error) {
	owner := req.owner
	for {
		owner.mu.Lock()
		if ready := req.ready; ready != nil {
			owner.mu.Unlock()
			resume := palustre.HealthWait(ctx)
			defer resume()
			select {
			case <-ready:
				return req.items, req.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if walking := owner.walking; walking != nil {
			owner.mu.Unlock()
			resume := palustre.HealthWait(ctx)
			select {
			case <-walking:
				resume()
				continue
			case <-ctx.Done():
				resume()
				return nil, ctx.Err()
			}
		}

		done := make(chan struct{})
		group := owner.pending
		owner.pending = nil
		owner.walking = done
		for _, pending := range group {
			pending.ready = done
		}
		owner.mu.Unlock()

		err := palustre.WalkListItems(ctx, client, func(list, did, key string) error {
			if pending := group[list]; pending != nil {
				if pending.items == nil {
					pending.items = inventory{}
				}
				pending.items[did] = append(pending.items[did], key)
			}
			return nil
		})
		var excluded map[string]bool
		if err == nil {
			if owner.readFollows != nil {
				excluded, err = owner.readFollows(ctx, client)
			} else {
				excluded, err = palustre.FetchFollows(ctx, client, client.Auth.Did)
			}
			if err == nil {
				if excluded == nil {
					excluded = make(map[string]bool, 1)
				}
				excluded[client.Auth.Did] = true
			}
		}
		owner.mu.Lock()
		for _, pending := range group {
			pending.excluded = excluded
		}
		if err != nil {
			for _, pending := range group {
				pending.items = nil
				pending.err = err
			}
		}
		owner.walking = nil
		close(done)
		owner.mu.Unlock()
		return req.items, req.err
	}
}
