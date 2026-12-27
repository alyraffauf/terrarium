package terrarium

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/xrpc"
)

type analyticsCluster struct {
	ID        string   `json:"id"`
	List      string   `json:"list"`
	Targets   []string `json:"targets"`
	Threshold int      `json:"threshold"`
}

type previewRequest struct {
	Cluster   string   `json:"cluster"`
	Targets   []string `json:"targets"`
	Threshold int      `json:"threshold"`
}

type targetStats struct {
	Status   string `json:"status"`
	DID      string `json:"did"`
	Known    bool   `json:"known"`
	Observed int    `json:"observed"`
	Marginal int    `json:"marginal"`
}

type pairStats struct {
	A      string `json:"a"`
	B      string `json:"b"`
	Shared int    `json:"shared"`
}

type breadthBucket struct {
	Count    int `json:"count"`
	Accounts int `json:"accounts"`
}

type combination struct {
	Targets  []string `json:"targets"`
	Accounts int      `json:"accounts"`
}

type projection struct {
	AsOf             time.Time       `json:"asOf"`
	Eligible         int             `json:"eligible"`
	Projected        int             `json:"projected"`
	Published        int             `json:"published"`
	WouldJoinSample  []string        `json:"wouldJoinSample"`
	WouldLeaveSample []string        `json:"wouldLeaveSample"`
	WouldJoin        int             `json:"wouldJoin"`
	WouldLeave       int             `json:"wouldLeave"`
	Partial          bool            `json:"partial"`
	Targets          []targetStats   `json:"targets"`
	Pairs            []pairStats     `json:"pairs"`
	Breadth          []breadthBucket `json:"breadth"`
	Combinations     []combination   `json:"combinations"`
}

type candidateSnapshot struct {
	status   string
	actors   []string
	finished time.Time
}

type candidateCache struct {
	mu      sync.Mutex
	entries map[string]*candidateSnapshot
	slots   chan struct{}
	service *Service
	ctx     context.Context
	wg      sync.WaitGroup
}

const (
	previewCandidateLimit = 2000
	candidateCacheSize    = 16
)

func (cache *candidateCache) snapshot(target string) candidateSnapshot {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.ctx.Err() != nil {
		return candidateSnapshot{status: "unavailable"}
	}
	if entry := cache.entries[target]; entry != nil && (entry.finished.IsZero() || time.Since(entry.finished) < 15*time.Minute) {
		return candidateSnapshot{status: entry.status, actors: slices.Clone(entry.actors)}
	}
	select {
	case cache.slots <- struct{}{}:
	default:
		return candidateSnapshot{status: "queued"}
	}
	if len(cache.entries) >= candidateCacheSize {
		var oldest string
		for id, entry := range cache.entries {
			if !entry.finished.IsZero() && (oldest == "" || entry.finished.Before(cache.entries[oldest].finished)) {
				oldest = id
			}
		}
		delete(cache.entries, oldest)
	}
	entry := &candidateSnapshot{status: "scanning"}
	cache.entries[target] = entry
	cache.wg.Go(func() {
		defer func() { <-cache.slots }()
		ctx, cancel := context.WithTimeout(cache.ctx, 5*time.Minute)
		defer cancel()
		status := cache.service.scanCandidate(ctx, target, func(actor string) {
			cache.mu.Lock()
			entry.actors = append(entry.actors, actor)
			cache.mu.Unlock()
		})
		cache.mu.Lock()
		entry.status = status
		entry.finished = time.Now()
		cache.mu.Unlock()
	})
	return candidateSnapshot{status: "scanning"}
}

func (a *Service) scanCandidate(ctx context.Context, target string, add func(string)) string {
	index := &xrpc.Client{Host: a.constellation, Client: a.http}
	blocked := map[string]bool{}
	pages := 0
	err := palustre.WalkPages(func(cursor string) (*string, error) {
		pages++
		if pages > 100 {
			return nil, errors.New("block snapshot exceeds preview budget")
		}
		rows, next, err := palustre.BacklinksPage(ctx, index, target, "app.bsky.graph.block", "subject", cursor)
		for _, row := range rows {
			blocked[row.Did] = true
		}
		return next, err
	})
	if err != nil {
		return "unavailable"
	}
	jobs := []discoveryJob{{target: target, backlinks: true}, {target: target}}
	seen := map[string]bool{}
	cursors := map[bool]map[string]bool{true: {}, false: {}}
	incomplete := false
	for len(jobs) > 0 && ctx.Err() == nil {
		job := jobs[0]
		jobs = jobs[1:]
		next, records, err := a.fetchDiscoveryPage(ctx, job)
		if err != nil {
			incomplete = true
			continue
		}
		if next != "" {
			if cursors[job.backlinks][next] {
				incomplete = true
			} else {
				cursors[job.backlinks][next] = true
				job.cursor = next
				jobs = append(jobs, job)
			}
		}
		for _, record := range records {
			if seen[record.DID] || blocked[record.DID] || record.DID == a.owner {
				continue
			}
			if len(seen) >= previewCandidateLimit {
				return "sampled"
			}
			seen[record.DID] = true
			follows, err := a.previewFollows(ctx, record.DID, target)
			if err != nil {
				incomplete = true
			} else if follows {
				add(record.DID)
			}
			if ctx.Err() != nil {
				break
			}
		}
	}
	if incomplete || ctx.Err() != nil {
		if len(seen) == 0 {
			return "unavailable"
		}
		return "sampled"
	}
	return "complete"
}

func (a *Service) previewFollows(ctx context.Context, actor, target string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	doc, _, err := a.api.CachedDID(ctx, actor)
	if err != nil {
		return false, err
	}
	release := a.acquireHost(doc.PDS)
	if release == nil {
		return false, errors.New("PDS read slots occupied")
	}
	defer release()
	client := &xrpc.Client{Host: doc.PDS, Client: palustre.ObserveRateLimits(a.http, func(until time.Time) { a.coolHost(doc.PDS, until) })}
	reader := a.api.PDSVerificationClient(client)
	if doc.FromDIDDocument {
		active, err := palustre.RepoActive(ctx, reader, actor)
		if err != nil || !active {
			return false, err
		}
	}
	follows, err := palustre.FetchTargetFollows(ctx, reader, actor, map[string]bool{target: true})
	return follows[target], err
}

type analyticsAPI struct {
	candidates candidateCache
	service    *Service
	reader     *sql.DB
	clusters   map[string]analyticsCluster
}

func (a *Service) startAnalytics(ctx context.Context, address, path string, lists []*managedList) (func(), error) {
	if address == "" {
		return func() {}, nil
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	dsn := url.URL{Scheme: "file", Path: absolute, RawQuery: "mode=ro"}
	reader, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	reader.SetMaxOpenConns(1)
	api := analyticsAPI{service: a, reader: reader, clusters: map[string]analyticsCluster{}}
	if len(a.analyticsClusters) > 0 {
		for _, group := range a.analyticsClusters {
			api.clusters[group.ID] = group
		}
	} else {
		for _, list := range lists {
			if list.kind != kindTrifolium {
				continue
			}
			group := analyticsCluster{ID: list.analyticsID, List: list.listURI, Threshold: list.threshold, Targets: []string{}}
			rows, err := reader.Query("SELECT target FROM cluster_targets WHERE cluster=? ORDER BY target", list.id)
			if err == nil {
				for rows.Next() {
					var did string
					if err = rows.Scan(&did); err != nil {
						break
					}
					group.Targets = append(group.Targets, did)
				}
				err = errors.Join(err, rows.Err(), rows.Close())
			}
			if err != nil {
				reader.Close()
				return nil, err
			}
			api.clusters[group.ID] = group
		}
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		reader.Close()
		return nil, err
	}
	scanCtx, cancelScans := context.WithCancel(ctx)
	api.candidates = candidateCache{entries: map[string]*candidateSnapshot{}, slots: make(chan struct{}, 2), ctx: scanCtx, service: a}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/clusters", func(w http.ResponseWriter, r *http.Request) {
		groups := make([]analyticsCluster, 0, len(api.clusters))
		for _, id := range slices.Sorted(maps.Keys(api.clusters)) {
			groups = append(groups, api.clusters[id])
		}
		writeAnalyticsJSON(w, map[string]any{"clusters": groups})
	})
	mux.HandleFunc("GET /api/v1/target-labels", api.targetLabels())
	mux.HandleFunc("GET /api/v1/explain", api.explain)
	mux.HandleFunc("POST /api/v1/preview", api.preview)
	server := &http.Server{
		BaseContext:       func(net.Listener) context.Context { return scanCtx },
		Handler:           mux,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      35 * time.Second,
		IdleTimeout:       time.Minute,
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("analytics listener", "error", err)
		}
	}()
	return func() {
		cancelScans()
		server.Shutdown(context.Background())
		api.candidates.wg.Wait()
		reader.Close()
	}, nil
}

func writeAnalyticsJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(value)
}

func (api *analyticsAPI) targetLabels() http.HandlerFunc {
	slots := make(chan struct{}, 4)
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
		defer cancel()
		labels := map[string]string{}
		var mu sync.Mutex
		var wg sync.WaitGroup
	lookup:
		for did := range api.service.followTargets {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				break lookup
			}
			wg.Go(func() {
				defer func() { <-slots }()
				doc, _, err := api.service.api.CachedDID(ctx, did)
				if err == nil && doc.Handle != "" && ctx.Err() == nil {
					mu.Lock()
					labels[did] = doc.Handle
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		writeAnalyticsJSON(w, map[string]any{"labels": labels})
	}
}

func (api *analyticsAPI) preview(w http.ResponseWriter, r *http.Request) {
	var req previewRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(&struct{}{}) != io.EOF || req.Threshold < 1 || req.Targets == nil || len(req.Targets) > 128 {
		http.Error(w, "Provide up to 128 targets and a positive threshold.", 400)
		return
	}
	group, ok := api.clusters[req.Cluster]
	if !ok {
		http.Error(w, "Unknown cluster.", 404)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	ids := map[string]bool{}
	for _, raw := range req.Targets {
		identifier := strings.TrimPrefix(strings.TrimSpace(raw), "@")
		if _, err := syntax.ParseDID(identifier); err != nil {
			handle, err := syntax.ParseHandle(identifier)
			if err != nil {
				http.Error(w, "Expected a handle or DID.", 400)
				return
			}
			doc, err := api.service.api.Resolve(ctx, handle.Normalize().String())
			if err != nil {
				http.Error(w, "Could not resolve target handle.", 502)
				return
			}
			identifier = doc.DID
		}
		ids[identifier] = true
	}
	unwatched := 0
	for did := range ids {
		if !api.service.followTargets[did] {
			unwatched++
		}
	}
	if unwatched > candidateCacheSize {
		http.Error(w, "A preview supports up to 16 unwatched accounts at once.", 400)
		return
	}
	req.Targets = slices.Sorted(maps.Keys(ids))
	result, err := api.project(ctx, group, req)
	if err != nil {
		slog.Warn("dashboard preview", "error", err)
		http.Error(w, "Could not read a consistent graph snapshot.", 503)
		return
	}
	writeAnalyticsJSON(w, result)
}

const groupedFollowsQuery = `
WITH distinct_follows AS (
 SELECT actor,target FROM qualifying_follows WHERE target IN (SELECT value FROM json_each(?1))
 AND actor<>?2 AND actor NOT IN (SELECT target FROM edges WHERE actor=?2)
 UNION
 SELECT followers.value AS actor, candidates.key AS target FROM json_each(?3) candidates, json_each(candidates.value) followers
 WHERE followers.value<>?2 AND followers.value NOT IN (SELECT target FROM edges WHERE actor=?2)
 UNION ALL SELECT value,NULL FROM json_each(?1) WHERE value<>?2 AND value NOT IN (SELECT target FROM edges WHERE actor=?2)
), audiences AS (
 SELECT actor,json_group_array(target ORDER BY target) FILTER(WHERE target IS NOT NULL) AS targets,
 max(CASE WHEN target IS NULL THEN actor ELSE '' END) AS watchedActor FROM distinct_follows GROUP BY actor
)
SELECT targets,watchedActor,count(*),json_group_array(actor ORDER BY actor) FILTER(WHERE position<=50) FROM (
 SELECT actor,targets,watchedActor,row_number() OVER(PARTITION BY targets,watchedActor ORDER BY actor) AS position FROM audiences
) GROUP BY targets,watchedActor ORDER BY targets,watchedActor`

func (api *analyticsAPI) project(ctx context.Context, base analyticsCluster, req previewRequest) (projection, error) {
	result := projection{
		WouldJoinSample:  []string{},
		WouldLeaveSample: []string{},
		AsOf:             time.Now().UTC(),
		Targets:          []targetStats{},
		Pairs:            []pairStats{},
		Breadth:          []breadthBucket{},
		Combinations:     []combination{},
	}
	baseline := map[string]bool{}
	for _, target := range base.Targets {
		baseline[target] = true
	}
	all := maps.Clone(baseline)
	candidateEdges := map[string][]string{}
	proposed := map[string]int{}
	for i, target := range req.Targets {
		proposed[target] = i
		all[target] = true
		stats := targetStats{DID: target, Known: true, Status: "tracked"}
		if !api.service.followTargets[target] {
			snapshot := api.candidates.snapshot(target)
			candidateEdges[target] = snapshot.actors
			stats.Status = snapshot.status
			stats.Known = len(snapshot.actors) > 0 || snapshot.status == "complete"
			result.Partial = result.Partial || snapshot.status != "complete"
		}
		result.Targets = append(result.Targets, stats)
	}
	queryIDs, _ := json.Marshal(slices.Sorted(maps.Keys(all)))
	tx, err := api.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	if api.service.outputList != "" {
		err = tx.QueryRowContext(ctx, `SELECT count(*) FROM published p
WHERE p.cluster=?1 AND p.did<>?2
  AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.actor=?2 AND e.target=p.did)
  AND (
    EXISTS (SELECT 1 FROM cluster_targets t WHERE t.cluster=?3 AND t.target=p.did)
    OR (SELECT count(DISTINCT e.target) FROM qualifying_follows e JOIN cluster_targets t USING(target)
        WHERE t.cluster=?3 AND e.actor=p.did) >= ?4
  )`, unifiedListID, api.service.owner, trifoliumListID(base.ID), base.Threshold).Scan(&result.Published)
	} else {
		err = tx.QueryRowContext(ctx, "SELECT count(*) FROM published WHERE cluster=?", trifoliumListID(base.ID)).Scan(&result.Published)
	}
	if err != nil {
		return result, err
	}
	var pending bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM scans) OR EXISTS(SELECT 1 FROM hints)
OR EXISTS(SELECT 1 FROM discovery_schedule WHERE target IN(SELECT value FROM json_each(?)) AND (due<=unixepoch() OR cursor<>'' OR retry_seconds>0))`, string(queryIDs)).Scan(&pending)
	if err != nil {
		return result, err
	}
	result.Partial = result.Partial || pending
	candidateJSON, _ := json.Marshal(candidateEdges)
	rows, err := tx.QueryContext(ctx, groupedFollowsQuery, string(queryIDs), api.service.owner, string(candidateJSON))
	if err != nil {
		return result, err
	}
	defer rows.Close()
	breadth := map[int]int{}
	pairs := map[[2]string]int{}
	combinations := map[string]int{}
	for rows.Next() {
		var encoded, watchedActor, sample string
		var n int
		if err := rows.Scan(&encoded, &watchedActor, &n, &sample); err != nil {
			return result, err
		}
		var followed []string
		if err := json.Unmarshal([]byte(encoded), &followed); err != nil {
			return result, err
		}
		before := 0
		selected := make([]string, 0, len(followed))
		for _, target := range followed {
			if baseline[target] {
				before++
			}
			if i, ok := proposed[target]; ok {
				selected = append(selected, target)
				result.Targets[i].Observed += n
			}
		}
		watchedIndex, isWatched := proposed[watchedActor]
		eligible, projected := baseline[watchedActor] || before >= base.Threshold, isWatched || len(selected) >= req.Threshold
		if isWatched {
			remaining := len(selected)
			if slices.Contains(selected, watchedActor) {
				remaining--
			}
			if remaining < req.Threshold {
				result.Targets[watchedIndex].Marginal += n
			}
		}
		if eligible {
			result.Eligible += n
		}
		if projected {
			result.Projected += n
		}
		if projected && !eligible {
			result.WouldJoin += n
			if err := addSample(&result.WouldJoinSample, sample); err != nil {
				return result, err
			}
		}
		if eligible && !projected {
			result.WouldLeave += n
			if err := addSample(&result.WouldLeaveSample, sample); err != nil {
				return result, err
			}
		}
		if len(selected) == 0 {
			continue
		}
		breadth[len(selected)] += n
		combinations[strings.Join(selected, "\n")] += n
		for i, target := range selected {
			if !isWatched && len(selected) == req.Threshold {
				result.Targets[proposed[target]].Marginal += n
			}
			for _, other := range selected[i+1:] {
				pairs[[2]string{target, other}] += n
			}
		}
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	for i := range result.Targets {
		stats := &result.Targets[i]
		if stats.Status == "tracked" && pending && stats.Observed == 0 {
			stats.Known = false
		}
	}
	for _, count := range slices.Sorted(maps.Keys(breadth)) {
		result.Breadth = append(result.Breadth, breadthBucket{count, breadth[count]})
	}
	for i, target := range req.Targets {
		for _, other := range req.Targets[i+1:] {
			result.Pairs = append(result.Pairs, pairStats{target, other, pairs[[2]string{target, other}]})
		}
	}
	for key, n := range combinations {
		result.Combinations = append(result.Combinations, combination{strings.Split(key, "\n"), n})
	}
	slices.SortFunc(result.Combinations, func(a, b combination) int {
		if a.Accounts != b.Accounts {
			return b.Accounts - a.Accounts
		}
		return slices.Compare(a.Targets, b.Targets)
	})
	return result, nil
}

type clusterExplanation struct {
	Cluster         string   `json:"cluster"`
	Kind            string   `json:"kind"`
	Threshold       int      `json:"threshold"`
	IsWatchedTarget bool     `json:"isWatchedTarget"`
	MatchedTargets  []string `json:"matchedTargets"`
	Eligible        bool     `json:"eligible"`
}

type accountExplanation struct {
	DID           string               `json:"did"`
	OutputList    string               `json:"outputList,omitempty"`
	PublishedIn   []string             `json:"publishedIn"`
	OwnerExcluded bool                 `json:"ownerExcluded"`
	Clusters      []clusterExplanation `json:"clusters"`
	PDSes         []string             `json:"pdses"`
	Posts         []string             `json:"posts"`
}

func (api *analyticsAPI) explain(w http.ResponseWriter, r *http.Request) {
	raw := strings.TrimPrefix(strings.TrimSpace(r.URL.Query().Get("did")), "@")
	if raw == "" {
		http.Error(w, "Provide ?did=<did-or-handle>.", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	did := raw
	if _, err := syntax.ParseDID(did); err != nil {
		handle, err := syntax.ParseHandle(raw)
		if err != nil {
			http.Error(w, "Expected a valid DID or handle.", 400)
			return
		}
		doc, _, err := api.service.api.CachedDID(ctx, handle.Normalize().String())
		if err != nil || doc.DID == "" {
			resolved, resErr := api.service.api.Resolve(ctx, handle.Normalize().String())
			if resErr != nil {
				http.Error(w, "Could not resolve handle.", 502)
				return
			}
			did = resolved.DID
		} else {
			did = doc.DID
		}
	}
	out, err := api.explainAccount(ctx, did)
	if err != nil {
		slog.Warn("explain account", "did", did, "error", err)
		http.Error(w, "Could not read account explanation.", 503)
		return
	}
	writeAnalyticsJSON(w, out)
}

func (api *analyticsAPI) explainAccount(ctx context.Context, did string) (accountExplanation, error) {
	out := accountExplanation{
		DID:         did,
		OutputList:  api.service.outputList,
		PublishedIn: []string{},
		Clusters:    []clusterExplanation{},
		PDSes:       []string{},
		Posts:       []string{},
	}
	tx, err := api.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()

	if err := tx.QueryRowContext(ctx, `SELECT ?1=?2 OR EXISTS(SELECT 1 FROM edges WHERE actor=?2 AND target=?1)`, did, api.service.owner).Scan(&out.OwnerExcluded); err != nil {
		return out, err
	}
	pubRows, err := tx.QueryContext(ctx, "SELECT cluster FROM published WHERE did=? ORDER BY cluster", did)
	if err != nil {
		return out, err
	}
	for pubRows.Next() {
		var cluster string
		if err := pubRows.Scan(&cluster); err != nil {
			pubRows.Close()
			return out, err
		}
		out.PublishedIn = append(out.PublishedIn, cluster)
	}
	if err := errors.Join(pubRows.Err(), pubRows.Close()); err != nil {
		return out, err
	}

	ruleRows, err := tx.QueryContext(ctx, "SELECT cluster,kind,threshold,include_targets,target_pds FROM cluster_rules ORDER BY cluster")
	if err != nil {
		return out, err
	}
	type rule struct {
		cluster, kind, targetPDS string
		threshold                int
		includeTargets           bool
	}
	var rules []rule
	for ruleRows.Next() {
		var r rule
		var inc int
		if err := ruleRows.Scan(&r.cluster, &r.kind, &r.threshold, &inc, &r.targetPDS); err != nil {
			ruleRows.Close()
			return out, err
		}
		r.includeTargets = inc != 0
		rules = append(rules, r)
	}
	if err := errors.Join(ruleRows.Err(), ruleRows.Close()); err != nil {
		return out, err
	}

	for _, r := range rules {
		if r.kind == string(kindCapensis) {
			var member bool
			if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pds_members WHERE pds=? AND did=?)", r.targetPDS, did).Scan(&member); err != nil {
				return out, err
			}
			if member {
				out.PDSes = append(out.PDSes, r.targetPDS)
			}
			continue
		}
		var isTarget bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM cluster_targets WHERE cluster=? AND target=?)", r.cluster, did).Scan(&isTarget); err != nil {
			return out, err
		}
		matchedRows, err := tx.QueryContext(ctx, `SELECT DISTINCT e.target FROM qualifying_follows e JOIN cluster_targets t USING(target) WHERE t.cluster=? AND e.actor=? ORDER BY e.target`, r.cluster, did)
		if err != nil {
			return out, err
		}
		var matched []string
		for matchedRows.Next() {
			var target string
			if err := matchedRows.Scan(&target); err != nil {
				matchedRows.Close()
				return out, err
			}
			matched = append(matched, target)
		}
		if err := errors.Join(matchedRows.Err(), matchedRows.Close()); err != nil {
			return out, err
		}
		eligible := (r.includeTargets && isTarget) || ((r.includeTargets || !isTarget) && len(matched) >= r.threshold)
		if isTarget || len(matched) > 0 {
			if matched == nil {
				matched = []string{}
			}
			out.Clusters = append(out.Clusters, clusterExplanation{
				Cluster:         r.cluster,
				Kind:            r.kind,
				Threshold:       r.threshold,
				IsWatchedTarget: isTarget,
				MatchedTargets:  matched,
				Eligible:        eligible,
			})
		}
	}

	postRows, err := tx.QueryContext(ctx, "SELECT post_uri FROM post_members WHERE did=? ORDER BY post_uri", did)
	if err != nil {
		return out, err
	}
	for postRows.Next() {
		var postURI string
		if err := postRows.Scan(&postURI); err != nil {
			postRows.Close()
			return out, err
		}
		out.Posts = append(out.Posts, postURI)
	}
	if err := errors.Join(postRows.Err(), postRows.Close()); err != nil {
		return out, err
	}
	return out, nil
}

func addSample(sample *[]string, raw string) error {
	remaining := 50 - len(*sample)
	if remaining == 0 {
		return nil
	}
	var actors []string
	if err := json.Unmarshal([]byte(raw), &actors); err != nil {
		return err
	}
	*sample = append(*sample, actors[:min(len(actors), remaining)]...)
	return nil
}
