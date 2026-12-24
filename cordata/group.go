package cordata

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/xrpc"
)

// PostGroup configures one shared moderation list fed by multiple posts.
type PostGroup struct {
	ID      string   `json:"id,omitempty"`
	Posts   []string `json:"posts"`
	ListURI string   `json:"list,omitempty"`
}

// PostGroupListURI returns the deterministic moderation list AT URI for a grouped Cordata list.
func PostGroupListURI(owner, groupID string) string {
	return "at://" + owner + "/" + palustre.ListCollection + "/" + palustre.RecordKey("cordata-group\n"+owner+"\n"+groupID)
}

type parsedPostGroup struct {
	id      string
	posts   []syntax.ATURI
	listURI string
}

// ParsePostGroups validates grouped Cordata list configurations without starting workers.
func ParsePostGroups(groups []PostGroup) ([]parsedPostGroup, error) {
	seenIDs := make(map[string]bool, len(groups))
	seenLists := make(map[string]bool, len(groups))
	parsed := make([]parsedPostGroup, 0, len(groups))
	for _, group := range groups {
		if strings.TrimSpace(group.ID) != group.ID || group.ID == "" {
			return nil, fmt.Errorf("post group requires a non-empty trimmed ID")
		}
		if seenIDs[group.ID] {
			return nil, fmt.Errorf("duplicate post group %q", group.ID)
		}
		seenIDs[group.ID] = true
		if len(group.Posts) == 0 {
			return nil, fmt.Errorf("post group %q requires at least one post", group.ID)
		}
		uris, err := ParsePosts(group.Posts)
		if err != nil {
			return nil, fmt.Errorf("post group %q: %w", group.ID, err)
		}
		listURI := strings.TrimSpace(group.ListURI)
		if listURI != "" {
			uri, err := syntax.ParseATURI(listURI)
			if err != nil || uri.Collection().String() != palustre.ListCollection || uri.RecordKey() == "" || !strings.HasPrefix(uri.Authority().String(), "did:") {
				return nil, fmt.Errorf("post group %q list %q must be an at://DID/app.bsky.graph.list/record-key URI", group.ID, listURI)
			}
			if seenLists[listURI] {
				return nil, fmt.Errorf("duplicate post group list %s", listURI)
			}
			seenLists[listURI] = true
		}
		parsed = append(parsed, parsedPostGroup{id: group.ID, posts: uris, listURI: listURI})
	}
	return parsed, nil
}

type groupPostSource struct {
	scan        postScan
	hasFullScan bool
	lastScanErr bool
	uncertain   map[string]bool
	nextScan    time.Time
}

type postGroupScan struct {
	id      string
	list    string
	sources []*groupPostSource
}

func newPostGroupScan(id, list string, posts []string) postGroupScan {
	sources := make([]*groupPostSource, 0, len(posts))
	for _, postURI := range posts {
		sources = append(sources, &groupPostSource{
			scan: postScan{post: postURI, list: list, absentTTL: defaultAbsentBacklinkTTL},
		})
	}
	return postGroupScan{id: id, list: list, sources: sources}
}

func (group *postGroupScan) sync(
	ctx context.Context,
	api *ownerSession,
	view *xrpc.Client,
	constellation string,
	baseInterval, maxInterval time.Duration,
	now func() time.Time,
) error {
	partition := api.inventories.request(group.list)
	defer partition.close()

	var discoveryErr error
	scanStart := now()
	for _, src := range group.sources {
		due := !src.hasFullScan || src.lastScanErr || !scanStart.Before(src.nextScan)
		if !due {
			continue
		}
		members, uncertain, err := src.scan.discover(ctx, api, view, constellation, now)
		if err == nil && len(uncertain) == 0 {
			changed := !src.hasFullScan || !maps.Equal(src.scan.lastMembers, members)
			if changed {
				src.scan.quietPasses = 0
			} else {
				src.scan.quietPasses++
			}
			src.scan.lastMembers = maps.Clone(members)
			src.scan.hasLastMembers = true
			src.hasFullScan = true
			src.lastScanErr = false
			src.uncertain = nil
			src.nextScan = now().Add(quietPostDelay(baseInterval, maxInterval, src.scan.quietPasses))
			continue
		}
		// Keep previously discovered members during partial failures so healthy
		// posts can still add new members without dropping unverified ones.
		merged := maps.Clone(src.scan.lastMembers)
		if merged == nil {
			merged = make(map[string]bool, len(members))
		}
		maps.Copy(merged, members)
		src.scan.lastMembers = merged
		src.scan.quietPasses = 0
		src.lastScanErr = true
		src.uncertain = uncertain
		src.nextScan = now().Add(baseInterval)
		discoveryErr = errors.Join(discoveryErr, err)
	}

	members := map[string]bool{}
	uncertain := map[string]bool{}
	allComplete := true
	for _, src := range group.sources {
		maps.Copy(members, src.scan.lastMembers)
		maps.Copy(uncertain, src.uncertain)
		if !src.hasFullScan || src.lastScanErr {
			allComplete = false
		}
	}

	items, err := partition.read(ctx, api.reader(ctx))
	if err != nil {
		return err
	}
	for did := range partition.excluded {
		delete(members, did)
	}
	subjects := maps.Clone(members)
	for did := range items {
		if partition.excluded[did] || (allComplete && discoveryErr == nil && !uncertain[did]) {
			subjects[did] = true
		}
	}

	var firstFailure error
	actors := slices.Sorted(maps.Keys(subjects))
	slices.SortStableFunc(actors, func(a, b string) int {
		if partition.excluded[a] == partition.excluded[b] {
			return 0
		}
		if partition.excluded[a] {
			return -1
		}
		return 1
	})
	target := "group:" + group.id
	for _, did := range actors {
		palustre.HealthProgress(ctx)
		if err := api.write(ctx, func() error {
			return api.Reconcile(ctx, items, palustre.Membership{Target: target, ListURI: group.list, DID: did, Include: members[did]})
		}); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if firstFailure == nil {
				firstFailure = fmt.Errorf("reconcile %s: %w", did, err)
			}
		}
	}
	return errors.Join(firstFailure, discoveryErr)
}

func (group *postGroupScan) nextDelay(baseInterval, maxInterval time.Duration, now func() time.Time) time.Duration {
	if len(group.sources) == 0 {
		return baseInterval
	}
	current := now()
	earliest := group.sources[0].nextScan
	for _, src := range group.sources[1:] {
		if src.nextScan.Before(earliest) {
			earliest = src.nextScan
		}
	}
	delay := earliest.Sub(current)
	if delay < baseInterval {
		return baseInterval
	}
	capDelay := maxInterval
	if capDelay <= 0 {
		capDelay = max(defaultMaxQuietInterval, baseInterval)
	}
	if capDelay < baseInterval {
		capDelay = baseInterval
	}
	if delay > capDelay {
		return capDelay
	}
	return delay
}

func resolvePostList(ctx context.Context, api *palustre.Session, uris []syntax.ATURI) ([]string, error) {
	seen := make(map[string]bool, len(uris))
	resolved := make([]string, 0, len(uris))
	for _, uri := range uris {
		postURI, err := resolvePost(ctx, api, uri)
		if err != nil {
			return nil, err
		}
		if seen[postURI] {
			continue
		}
		seen[postURI] = true
		resolved = append(resolved, postURI)
	}
	slices.Sort(resolved)
	return resolved, nil
}

func maintainPostGroup(ctx context.Context, owner *ownerSession, view *xrpc.Client, cfg Config, ownerDID string, spec parsedPostGroup) {
	ctx, done := owner.health.Worker(ctx)
	defer done()
	listURI := spec.listURI
	if listURI == "" {
		listURI = PostGroupListURI(ownerDID, spec.id)
	}
	var scan postGroupScan
	var retryDelay time.Duration
	for ctx.Err() == nil {
		palustre.HealthProgress(ctx)
		var err error
		if len(scan.sources) == 0 {
			var resolved []string
			resolved, err = resolvePostList(ctx, owner.Session, spec.posts)
			if err == nil {
				scan = newPostGroupScan(spec.id, listURI, resolved)
				slog.Info("maintaining post group list", "group", spec.id, "posts", len(resolved), "list", listURI)
			}
		}
		if err == nil {
			err = owner.write(ctx, func() error { return owner.EnsurePostGroupList(ctx, listURI) })
		}
		if err == nil {
			if iconErr := owner.write(ctx, func() error { return owner.EnsureBotanicalIcon(ctx, listURI, palustre.HeartLeaf) }); iconErr != nil {
				slog.Warn("list icon", "error", iconErr)
			}
			err = scan.sync(ctx, owner, view, cfg.Constellation, cfg.RescanInterval, cfg.MaxRescanInterval, time.Now)
		}
		delay := cfg.RescanInterval
		if err != nil && ctx.Err() == nil {
			slog.Error("post group sync failed", "group", spec.id, "error", err)
			retryDelay = palustre.ScanRetryDelay(retryDelay, cfg.RescanInterval)
			delay = retryDelay
		} else {
			retryDelay = 0
			delay = scan.nextDelay(cfg.RescanInterval, cfg.MaxRescanInterval, time.Now)
		}
		if !owner.pause(ctx, delay) {
			break
		}
	}
}
