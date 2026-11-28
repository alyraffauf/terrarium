package helix

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/alyraffauf/terrarium/helix/storage"
	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/xrpc"
)

const listCollection = palustre.ListCollection
const itemCollection = palustre.ItemCollection

type listTarget struct {
	checkRetry time.Duration
	suspended  atomic.Bool
	*session
	actor          string
	rescanInterval time.Duration
	listURI        string
	name           string
	avatar         string
	db             *store
}

var recordKey = palustre.RecordKey

func (api *listTarget) ensureList(ctx context.Context) error {
	key := "list-name:" + api.listURI
	previous, err := api.db.queries.GetBinding(ctx, key)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	name := previous
	if name == "" {
		name = listName(api.actor)
	}
	mentions := map[string]string{}
	var oldHandleDescription string
	if doc, err := api.Resolve(ctx, api.actor); err == nil && doc.Handle != "" {
		oldHandleDescription = listName(doc.Handle)
		name = listName("@" + doc.Handle)
		mentions[doc.Handle] = api.actor
	}
	legacy := name
	if len(legacy) > 64 {
		legacy = legacy[:61] + "..."
	}
	if err := api.EnsureMentionList(ctx, api.listURI, name, mentions, nil, previous, legacy, oldHandleDescription, listName(api.actor)); err != nil {
		return err
	}
	api.name = palustre.ListTitle(api.listURI)
	if err := api.db.queries.SaveListName(ctx, storage.SaveListNameParams{Key: key, Value: name}); err != nil {
		return err
	}
	if _, err := api.db.bindList(ctx, Target{Actor: api.actor, ListURI: api.listURI}, api.Client.Auth.Did); err != nil {
		return err
	}
	api.avatar = ""
	client := &xrpc.Client{Host: api.cfg.AppView, Client: api.HTTP}
	profile, err := bsky.ActorGetProfile(ctx, client, api.actor)
	if err == nil && profile != nil && profile.Did == api.actor && profile.Avatar != nil {
		api.avatar = *profile.Avatar
	}
	api.suspended.Store(false)
	return nil
}

func (api *listTarget) refreshListIcon(ctx context.Context) {
	if api.avatar == "" {
		if err := api.EnsureBotanicalIcon(ctx, api.listURI, palustre.Fern); err != nil {
			slog.Warn("list icon", "error", err)
		}
		return
	}
	iconCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	icon, err := api.FetchIcon(iconCtx, api.avatar)
	if err != nil {
		err = api.EnsureBotanicalIcon(ctx, api.listURI, palustre.Fern)
	} else {
		err = api.UpdateListIcon(iconCtx, api.listURI, api.name, icon)
	}
	if err != nil {
		slog.Warn("list icon refresh failed", "account", api.actor, "error", err)
	}
}

type subjectState struct {
	onlyTarget  string // A verified backlink supplies positive evidence for this target alone.
	did         string
	excluded    bool
	beforeWrite func(context.Context) error
	follows     map[string]bool
}

func (api *listTarget) reconcileSubject(ctx context.Context, subject subjectState, db *store) error {
	if api.suspended.Load() || (!subject.excluded && subject.onlyTarget != "" && subject.onlyTarget != api.actor) {
		return nil
	}
	belongs := !subject.excluded && subject.follows[api.actor]

	if belongs {
		blocked, err := db.queries.BlocksWatchedAccount(ctx, storage.BlocksWatchedAccountParams{Target: api.actor, Actor: subject.did})
		if err != nil {
			return err
		}
		belongs = !blocked
	}
	return api.Reconcile(ctx, db, palustre.Membership{Target: api.actor, ListURI: api.listURI, DID: subject.did, Include: belongs, BeforeWrite: subject.beforeWrite})
}
