package capensis

import (
	"context"

	"log/slog"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/xrpc"

	"github.com/alyraffauf/terrarium/palustre"
)

const listCollection = palustre.ListCollection
const itemCollection = palustre.ItemCollection

type listTarget struct {
	checkRetry time.Duration
	*session
	pds            string
	rescanInterval time.Duration
	auditInterval  time.Duration
	target         *xrpc.Client
	listURI        string
	inventory      atomic.Pointer[map[string]bool]
	scanned        atomic.Bool
	paused         atomic.Bool
}

func (api *listTarget) effectiveAuditInterval() time.Duration {
	if api.auditInterval > 0 {
		return api.auditInterval
	}
	return max(defaultAuditInterval, api.rescanInterval)
}

var recordKey = palustre.RecordKey

func (api *listTarget) ensureList(ctx context.Context) error {
	return api.EnsureList(ctx, api.listURI, listName(api.pds))
}

func (api *listTarget) checkList(ctx context.Context, db *store) error {
	api.paused.Store(true)
	if err := api.ensureList(ctx); err != nil {
		return err
	}
	if _, err := db.bindList(ctx, Target{PDS: api.pds, ListURI: api.listURI}, api.Client.Auth.Did); err != nil {
		return err
	}
	api.paused.Store(false)
	return nil
}

func (api *listTarget) refreshListIcon(ctx context.Context) {
	iconCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	icon, err := api.Favicon(iconCtx, api.pds)
	if err != nil {
		err = api.EnsureBotanicalIcon(ctx, api.listURI, palustre.Sprout)
	} else {
		err = api.UpdateListIcon(iconCtx, api.listURI, palustre.ListTitle(api.listURI), icon)
	}
	if err != nil {
		slog.Warn("list icon refresh failed", "pds", api.pds, "error", err)
	}
}

func (api *listTarget) belongs(ctx context.Context, did string, resolved resolution) (bool, error) {
	doc, resolveErr := resolved.doc, resolved.err
	if resolveErr == nil && doc.PDS != api.pds {
		return false, nil
	}
	// A former member's PDS can confirm deletion when its DID no longer resolves.
	release, err := api.reads.Acquire(ctx, api.pds)
	if err != nil {
		return false, err
	}
	defer release()
	active, err := palustre.RepoActive(ctx, api.PDSVerificationClient(api.target), did)
	if xrpcCode(err, "RepoNotFound") || xrpcCode(err, "RepoDeactivated") || xrpcCode(err, "RepoTakendown") {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !active {
		return false, nil
	}
	if resolveErr != nil {
		return false, resolveErr
	}
	return true, nil
}
