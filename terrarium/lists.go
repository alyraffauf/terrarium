package terrarium

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/alyraffauf/terrarium/cordata"
	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

type listKind string

const (
	kindTrifolium listKind = "trifolium"
	kindHelix     listKind = "helix"
	kindCapensis  listKind = "capensis"
	kindUnified   listKind = "unified"
)

const unifiedListID = "unified"
const unifiedListDescription = "Automated moderation list maintained by Terrarium."
const oldClusterDescription = "Accounts meeting the configured follower crossover threshold."

const clusterRankingQuery = `
WITH follows AS (SELECT DISTINCT actor,target FROM qualifying_follows JOIN cluster_targets USING(target) WHERE cluster=?),
shared AS (SELECT actor FROM follows GROUP BY actor HAVING count(*)>1)
SELECT target FROM follows JOIN shared USING(actor)
GROUP BY target ORDER BY count(*) DESC,target LIMIT 3`

type managedList struct {
	svc              *Service
	id               string   // Primary key in cluster_targets/published/items/pending/retries/descriptions
	analyticsID      string   // Public ID for Trifolium analytics API (cluster ID without prefix)
	kind             listKind // trifolium, helix, or capensis
	listURI          string   // Target AT URI of the moderation list
	threshold        int      // Minimum distinct followed targets (1 for helix, K for trifolium)
	includeTargets   bool     // True for trifolium, false for helix
	targetActor      string   // Set for kindHelix (DID)
	targetPDS        string   // Set for kindCapensis (normalized PDS URL)
	nextDescription  time.Time
	descriptionRetry time.Duration
	listValidated    bool
}

// TrifoliumListURI returns the deterministic list AT URI matching standalone Trifolium.
func TrifoliumListURI(owner, clusterID string) string {
	seed := "trifolium:" + owner + ":" + clusterID
	if clusterID == defaultClusterID {
		seed = "crossover:" + owner
	}
	return fmt.Sprintf("at://%s/%s/%s", owner, palustre.ListCollection, palustre.RecordKey(seed))
}

// HelixListURI returns the deterministic list AT URI matching standalone Helix.
func HelixListURI(owner, actorDID string) string {
	return fmt.Sprintf("at://%s/%s/%s", owner, palustre.ListCollection, palustre.RecordKey("followers:"+actorDID))
}

// CapensisListURI returns the deterministic list AT URI matching standalone Capensis.
func CapensisListURI(owner, pdsURL string) string {
	return fmt.Sprintf("at://%s/%s/%s", owner, palustre.ListCollection, palustre.RecordKey(pdsURL))
}

func trifoliumListID(clusterID string) string { return clusterID }
func helixListID(actorDID string) string      { return "helix:" + actorDID }
func capensisListID(pdsURL string) string     { return "capensis:" + pdsURL }

func clusterDescription(handles []string) string {
	for len(handles) > 0 {
		var names string
		switch len(handles) {
		case 1:
			names = handles[0]
		case 2:
			names = strings.Join(handles, " and ")
		default:
			names = strings.Join(handles[:2], ", ") + ", and " + handles[2]
		}
		description := "Accounts clustered around " + names + "."
		if len(description) <= 300 {
			return description
		}
		handles = handles[:len(handles)-1]
	}
	return "Accounts with overlapping follows."
}

func isClusterDescription(line string) bool {
	if line == clusterDescription(nil) {
		return true
	}
	names, prefixed := strings.CutPrefix(line, "Accounts clustered around ")
	names, suffixed := strings.CutSuffix(names, ".")
	if !prefixed || !suffixed {
		return false
	}
	names = strings.NewReplacer(", and ", ", ", " and ", ", ").Replace(names)
	handles := strings.Split(names, ", ")
	if len(handles) > 3 {
		return false
	}
	for _, name := range handles {
		raw, ok := strings.CutPrefix(name, "@")
		if !ok {
			return false
		}
		if _, err := syntax.ParseHandle(raw); err != nil {
			return false
		}
	}
	return line == clusterDescription(handles)
}

func helixDescription(name string) string { return "Followers of " + name }

func isHelixDescription(line string) bool {
	rest, ok := strings.CutPrefix(line, "Followers of ")
	if !ok || rest == "" {
		return false
	}
	if _, err := syntax.ParseDID(rest); err == nil {
		return true
	}
	if _, err := syntax.ParseHandle(strings.TrimPrefix(rest, "@")); err == nil {
		return true
	}
	// Legacy 64-byte truncated names from older Helix versions.
	return len(line) == 64 && strings.HasSuffix(line, "...")
}

func capensisDescription(pds string) string {
	if parsed, err := url.Parse(pds); err == nil && parsed.Hostname() != "" {
		return "Users on " + parsed.Hostname()
	}
	return "Users on " + pds
}

func capensisPreviousDescription(pds string) string {
	if parsed, err := url.Parse(pds); err == nil && parsed.Host != "" {
		return "Accounts hosted on " + parsed.Host
	}
	return "Accounts hosted on " + pds
}

func (a *Service) setupLists(ctx context.Context, cfg Config) ([]*managedList, error) {
	resolved := map[string]string{}
	resolveDID := func(raw string) (string, error) {
		actor := strings.TrimPrefix(strings.TrimSpace(raw), "@")
		if did := resolved[actor]; did != "" {
			return did, nil
		}
		if parsed, err := syntax.ParseDID(actor); err == nil {
			did := parsed.String()
			resolved[actor] = did
			return did, nil
		}
		doc, err := a.api.Resolve(ctx, actor)
		if err != nil {
			return "", err
		}
		resolved[actor] = doc.DID
		return doc.DID, nil
	}

	var lists []*managedList
	groups := map[string]map[string]bool{}
	followTargets := map[string]bool{}
	pdsTargets := map[string]bool{}
	usedURIs := map[string]string{}

	claimURI := func(id, uri string) error {
		parsed, err := syntax.ParseATURI(uri)
		if err != nil || parsed.Authority().String() != a.owner {
			return fmt.Errorf("list %s must belong to authenticated owner %s", uri, a.owner)
		}
		if prev, taken := usedURIs[uri]; taken {
			return fmt.Errorf("list URI %s claimed by both %s and %s", uri, prev, id)
		}
		usedURIs[uri] = id
		return nil
	}

	type clusterRuleRow struct {
		cluster        string
		kind           listKind
		threshold      int
		includeTargets int
		targetPDS      string
	}
	var rules []clusterRuleRow
	var analyticsGroups []analyticsCluster

	// 1. Trifolium clusters.
	clusterIDs := make([]string, 0, len(cfg.Clusters))
	for id := range cfg.Clusters {
		clusterIDs = append(clusterIDs, id)
	}
	sort.Strings(clusterIDs)
	for _, id := range clusterIDs {
		c := cfg.Clusters[id]
		listID := trifoliumListID(id)
		groups[listID] = map[string]bool{}
		targets := make([]string, 0, len(c.Accounts))
		for _, actor := range c.Accounts {
			did, err := resolveDID(actor)
			if err != nil {
				return nil, fmt.Errorf("cluster %q resolve %s: %w", id, actor, err)
			}
			if !groups[listID][did] {
				targets = append(targets, did)
			}
			groups[listID][did] = true
			followTargets[did] = true
		}
		sort.Strings(targets)
		if c.Threshold > len(groups[listID]) {
			slog.Warn("threshold exceeds distinct watched accounts", "cluster", id, "threshold", c.Threshold, "accounts", len(groups[listID]))
		}
		rules = append(rules, clusterRuleRow{
			cluster:        listID,
			kind:           kindTrifolium,
			threshold:      c.Threshold,
			includeTargets: 1,
		})
		uri := cfg.OutputList
		if uri == "" {
			uri = TrifoliumListURI(a.owner, id)
			if err := claimURI(listID, uri); err != nil {
				return nil, err
			}
			lists = append(lists, &managedList{
				svc:            a,
				id:             listID,
				analyticsID:    id,
				kind:           kindTrifolium,
				listURI:        uri,
				threshold:      c.Threshold,
				includeTargets: true,
			})
		}
		analyticsGroups = append(analyticsGroups, analyticsCluster{
			ID:        id,
			List:      uri,
			Targets:   targets,
			Threshold: c.Threshold,
		})
	}

	// 2. Helix individual follower lists (sharing the exact same follow graph!).
	seenHelixDID := map[string]bool{}
	for _, h := range cfg.Helix {
		did, err := resolveDID(h.Actor)
		if err != nil {
			return nil, fmt.Errorf("helix resolve %s: %w", h.Actor, err)
		}
		if seenHelixDID[did] {
			return nil, fmt.Errorf("duplicate helix account DID %s", did)
		}
		seenHelixDID[did] = true
		listID := helixListID(did)
		groups[listID] = map[string]bool{did: true}
		followTargets[did] = true
		rules = append(rules, clusterRuleRow{
			cluster:        listID,
			kind:           kindHelix,
			threshold:      1,
			includeTargets: 0,
		})
		if cfg.OutputList == "" {
			uri := h.ListURI
			if uri == "" {
				uri = HelixListURI(a.owner, did)
			}
			if err := claimURI(listID, uri); err != nil {
				return nil, err
			}
			lists = append(lists, &managedList{
				svc:            a,
				id:             listID,
				kind:           kindHelix,
				listURI:        uri,
				threshold:      1,
				includeTargets: false,
				targetActor:    did,
			})
		}
	}

	// 3. Capensis PDS lists.
	for _, p := range cfg.PDSes {
		listID := capensisListID(p.PDS)
		pdsTargets[p.PDS] = true
		rules = append(rules, clusterRuleRow{
			cluster:   listID,
			kind:      kindCapensis,
			targetPDS: p.PDS,
		})
		if cfg.OutputList == "" {
			uri := p.ListURI
			if uri == "" {
				uri = CapensisListURI(a.owner, p.PDS)
			}
			if err := claimURI(listID, uri); err != nil {
				return nil, err
			}
			lists = append(lists, &managedList{
				svc:       a,
				id:        listID,
				kind:      kindCapensis,
				listURI:   uri,
				targetPDS: p.PDS,
			})
		}
	}

	// 4. Unified output list (when configured, all rules + Cordata posts union into one list).
	var unifiedPosts []string
	if cfg.OutputList != "" {
		if err := claimURI(unifiedListID, cfg.OutputList); err != nil {
			return nil, err
		}
		rawPosts := append([]string(nil), cfg.Posts...)
		for _, group := range postGroupsFromMap(cfg.PostLists) {
			rawPosts = append(rawPosts, group.Posts...)
		}
		if len(rawPosts) > 0 {
			parsedPosts, err := cordata.ParsePosts(rawPosts)
			if err != nil {
				return nil, fmt.Errorf("resolve unified posts: %w", err)
			}
			seenPost := map[string]bool{}
			for _, u := range parsedPosts {
				did, err := resolveDID(u.Authority().String())
				if err != nil {
					return nil, fmt.Errorf("resolve post author %s: %w", u.Authority(), err)
				}
				canonical := "at://" + did + "/" + u.Collection().String() + "/" + u.RecordKey().String()
				if !seenPost[canonical] {
					seenPost[canonical] = true
					unifiedPosts = append(unifiedPosts, canonical)
				}
			}
			sort.Strings(unifiedPosts)
		}
		lists = []*managedList{{
			svc:     a,
			id:      unifiedListID,
			kind:    kindUnified,
			listURI: cfg.OutputList,
		}}
	}

	err := a.transaction(ctx, func(tx *sql.Tx) error {
		if cfg.OutputList == "" {
			for id, targetSet := range groups {
				if err := reverifyListMembers(tx, id, targetSet); err != nil {
					return err
				}
			}
		}
		if err := configureStore(tx, a.owner, followTargets, pdsTargets); err != nil {
			return err
		}
		if _, err := tx.Exec("DELETE FROM cluster_targets"); err != nil {
			return err
		}
		for id, targetSet := range groups {
			for target := range targetSet {
				if _, err := tx.Exec("INSERT INTO cluster_targets VALUES(?,?)", id, target); err != nil {
					return err
				}
			}
		}
		if _, err := tx.Exec("DELETE FROM cluster_rules"); err != nil {
			return err
		}
		for _, r := range rules {
			if _, err := tx.Exec("INSERT INTO cluster_rules(cluster,kind,threshold,include_targets,target_pds) VALUES(?,?,?,?,?)",
				r.cluster, string(r.kind), r.threshold, r.includeTargets, r.targetPDS); err != nil {
				return err
			}
		}
		if err := syncConfiguredPosts(tx, unifiedPosts); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	targetClusters := make(map[string][]string, len(followTargets))
	pdsClusters := make(map[string][]string, len(pdsTargets))
	if cfg.OutputList != "" {
		for target := range followTargets {
			targetClusters[target] = []string{unifiedListID}
		}
		for pds := range pdsTargets {
			pdsClusters[pds] = []string{unifiedListID}
		}
	} else {
		for id, targetSet := range groups {
			for target := range targetSet {
				targetClusters[target] = append(targetClusters[target], id)
			}
		}
		for _, l := range lists {
			if l.kind == kindCapensis {
				pdsClusters[l.targetPDS] = append(pdsClusters[l.targetPDS], l.id)
			}
		}
	}
	listIDs := make([]string, 0, len(lists))
	for _, l := range lists {
		listIDs = append(listIDs, l.id)
	}
	a.followTargets = followTargets
	a.pdsTargets = pdsTargets
	a.targetClusters = targetClusters
	a.pdsClusters = pdsClusters
	a.outputList = cfg.OutputList
	a.analyticsClusters = analyticsGroups
	a.publish.init(listIDs)
	return lists, nil
}

func syncConfiguredPosts(tx *sql.Tx, posts []string) error {
	if len(posts) == 0 {
		_, err := tx.Exec("DELETE FROM post_members; DELETE FROM post_scan_state; DELETE FROM post_uncertain;")
		return err
	}
	active := make(map[string]bool, len(posts))
	for _, postURI := range posts {
		active[postURI] = true
		if _, err := tx.Exec("INSERT OR IGNORE INTO post_scan_state(post_uri,complete) VALUES(?,0)", postURI); err != nil {
			return err
		}
	}
	rows, err := tx.Query("SELECT post_uri FROM post_scan_state UNION SELECT DISTINCT post_uri FROM post_members UNION SELECT DISTINCT post_uri FROM post_uncertain")
	if err != nil {
		return err
	}
	var stale []string
	for rows.Next() {
		var postURI string
		if err := rows.Scan(&postURI); err != nil {
			rows.Close()
			return err
		}
		if !active[postURI] {
			stale = append(stale, postURI)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, postURI := range stale {
		for _, query := range []string{
			"DELETE FROM post_members WHERE post_uri=?",
			"DELETE FROM post_scan_state WHERE post_uri=?",
			"DELETE FROM post_uncertain WHERE post_uri=?",
		} {
			if _, err := tx.Exec(query, postURI); err != nil {
				return err
			}
		}
	}
	return nil
}

func reverifyListMembers(tx *sql.Tx, listID string, targets map[string]bool) error {
	for target := range targets {
		var alreadyWatched bool
		if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM cluster_targets WHERE cluster=? AND target=?)", listID, target).Scan(&alreadyWatched); err != nil {
			return err
		}
		if alreadyWatched {
			continue
		}
		if _, err := tx.Exec("INSERT OR IGNORE INTO audit_wait SELECT cluster,did FROM published WHERE cluster=?", listID); err != nil {
			return err
		}
		_, err := tx.Exec(`INSERT INTO scans(did) SELECT did FROM published WHERE cluster=?
ON CONFLICT(did) DO UPDATE SET version=version+1,attempts=0,due=0`, listID)
		return err
	}
	return nil
}

func (l *managedList) ensureMetadata(ctx context.Context) error {
	if !time.Now().Before(l.nextDescription) {
		const interval = 5 * time.Minute
		var err error
		switch l.kind {
		case kindTrifolium:
			err = l.ensureTrifoliumMetadata(ctx, interval)
		case kindHelix:
			err = l.ensureHelixMetadata(ctx, interval)
		case kindCapensis:
			err = l.ensureCapensisMetadata(ctx, interval)
		case kindUnified:
			err = l.ensureUnifiedMetadata(ctx, interval)
		}
		if err != nil {
			if !errors.Is(err, palustre.ErrListUpdate) {
				l.listValidated = false
				return err
			}
			slog.Warn("list metadata update", "list", l.id, "error", err)
		}
		l.listValidated = true
	}
	return nil
}

func (l *managedList) ensureTrifoliumMetadata(ctx context.Context, interval time.Duration) error {
	description, mentions, err := l.desiredClusterDescription(ctx)
	lookupFailed := err != nil
	l.descriptionRetry = palustre.ScanRetryDelay(l.descriptionRetry, interval)
	l.nextDescription = time.Now().Add(l.descriptionRetry)
	if err != nil {
		slog.Warn("cluster description lookup", "cluster", l.id, "error", err)
		err = l.svc.QueryRowContext(ctx, "SELECT text FROM descriptions WHERE cluster=? ORDER BY rowid DESC LIMIT 1", l.id).Scan(&description)
		if errors.Is(err, sql.ErrNoRows) {
			description = clusterDescription(nil)
		} else if err != nil {
			return err
		}
	}
	if _, err := l.svc.ExecContext(ctx, "INSERT OR IGNORE INTO descriptions VALUES(?,?)", l.id, description); err != nil {
		return err
	}
	previous := []string{oldClusterDescription}
	rows, err := l.svc.QueryContext(ctx, "SELECT text FROM descriptions WHERE cluster=?", l.id)
	if err != nil {
		return err
	}
	for rows.Next() {
		var line string
		if err = rows.Scan(&line); err != nil {
			rows.Close()
			return err
		}
		previous = append(previous, line)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	err = l.svc.withOwnerWrite(ctx, func() error {
		if err := l.svc.api.EnsureMentionList(ctx, l.listURI, description, mentions, isClusterDescription, previous...); err != nil {
			return fmt.Errorf("update cluster description: %w", err)
		}
		if iconErr := l.svc.api.EnsureBotanicalIcon(ctx, l.listURI, palustre.Clover); iconErr != nil {
			slog.Warn("list icon", "list", l.id, "error", iconErr)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := l.svc.ExecContext(ctx, "DELETE FROM descriptions WHERE cluster=? AND text<>?", l.id, description); err != nil {
		return err
	}
	if !lookupFailed {
		l.descriptionRetry = 0
		l.nextDescription = time.Now().Add(interval)
	}
	return nil
}

func (l *managedList) desiredClusterDescription(ctx context.Context) (string, map[string]string, error) {
	rows, err := l.svc.reader().QueryContext(ctx, clusterRankingQuery, l.id)
	if err != nil {
		return "", nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return "", nil, err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", nil, err
	}
	var handles []string
	mentions := map[string]string{}
	for _, id := range ids {
		doc, _, err := l.svc.api.CachedDID(ctx, id)
		if err != nil {
			return "", nil, err
		}
		if doc.Handle != "" {
			mentions[doc.Handle] = id
			handles = append(handles, "@"+doc.Handle)
		}
	}
	return clusterDescription(handles), mentions, nil
}

func (l *managedList) ensureHelixMetadata(ctx context.Context, interval time.Duration) error {
	l.descriptionRetry = palustre.ScanRetryDelay(l.descriptionRetry, interval)
	l.nextDescription = time.Now().Add(l.descriptionRetry)

	var previous []string
	rows, err := l.svc.reader().QueryContext(ctx, "SELECT text FROM descriptions WHERE cluster=?", l.id)
	if err != nil {
		return err
	}
	for rows.Next() {
		var line string
		if err = rows.Scan(&line); err != nil {
			rows.Close()
			return err
		}
		previous = append(previous, line)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}

	name := helixDescription(l.targetActor)
	if len(previous) > 0 {
		name = previous[len(previous)-1]
	}
	mentions := map[string]string{}
	var oldHandleDescription string
	lookupFailed := false
	if doc, _, err := l.svc.api.CachedDID(ctx, l.targetActor); err == nil && doc.Handle != "" {
		oldHandleDescription = helixDescription(doc.Handle)
		name = helixDescription("@" + doc.Handle)
		mentions[doc.Handle] = l.targetActor
	} else if err != nil {
		lookupFailed = true
	}
	legacy := name
	if len(legacy) > 64 {
		legacy = legacy[:61] + "..."
	}
	if _, err := l.svc.ExecContext(ctx, "INSERT OR IGNORE INTO descriptions VALUES(?,?)", l.id, name); err != nil {
		return err
	}
	prev := append(previous, legacy, oldHandleDescription, helixDescription(l.targetActor))
	err = l.svc.withOwnerWrite(ctx, func() error {
		if err := l.svc.api.EnsureMentionList(ctx, l.listURI, name, mentions, isHelixDescription, prev...); err != nil {
			return err
		}
		if iconErr := l.svc.api.EnsureBotanicalIcon(ctx, l.listURI, palustre.Fern); iconErr != nil {
			slog.Warn("list icon", "list", l.id, "error", iconErr)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := l.svc.ExecContext(ctx, "DELETE FROM descriptions WHERE cluster=? AND text<>?", l.id, name); err != nil {
		return err
	}
	if !lookupFailed {
		l.descriptionRetry = 0
		l.nextDescription = time.Now().Add(l.svc.rescanInterval)
	}
	return nil
}

func (l *managedList) ensureCapensisMetadata(ctx context.Context, interval time.Duration) error {
	l.descriptionRetry = palustre.ScanRetryDelay(l.descriptionRetry, interval)
	l.nextDescription = time.Now().Add(l.descriptionRetry)

	err := l.svc.withOwnerWrite(ctx, func() error {
		if err := l.svc.api.EnsureList(ctx, l.listURI, capensisDescription(l.targetPDS), capensisPreviousDescription(l.targetPDS)); err != nil {
			return err
		}
		iconCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		icon, iconErr := l.svc.api.Favicon(iconCtx, l.targetPDS)
		if iconErr != nil {
			iconErr = l.svc.api.EnsureBotanicalIcon(iconCtx, l.listURI, palustre.Sprout)
		} else {
			iconErr = l.svc.api.UpdateListIcon(iconCtx, l.listURI, palustre.ListTitle(l.listURI), icon)
		}
		if iconErr != nil {
			slog.Warn("list icon", "pds", l.targetPDS, "error", iconErr)
		}
		return nil
	})
	if err != nil {
		return err
	}
	l.descriptionRetry = 0
	l.nextDescription = time.Now().Add(l.svc.pdsRescanInterval)
	return nil
}

func (l *managedList) ensureUnifiedMetadata(ctx context.Context, interval time.Duration) error {
	l.descriptionRetry = palustre.ScanRetryDelay(l.descriptionRetry, interval)
	l.nextDescription = time.Now().Add(l.descriptionRetry)

	err := l.svc.withOwnerWrite(ctx, func() error {
		if err := l.svc.api.EnsureUnifiedList(ctx, l.listURI, unifiedListDescription, func(line string) bool {
			return isClusterDescription(line) || isHelixDescription(line)
		}, oldClusterDescription); err != nil {
			return fmt.Errorf("update unified list metadata: %w", err)
		}
		if iconErr := l.svc.api.EnsureBotanicalIcon(ctx, l.listURI, palustre.Clover); iconErr != nil {
			slog.Warn("list icon", "list", l.id, "error", iconErr)
		}
		return nil
	})
	if err != nil {
		return err
	}
	l.descriptionRetry = 0
	l.nextDescription = time.Now().Add(l.svc.rescanInterval)
	return nil
}
