package main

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
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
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

type analyticsAPI struct {
	candidates candidateCache
	service    *service
	reader     *sql.DB
	clusters   map[string]analyticsCluster
}

func (a *service) startAnalytics(ctx context.Context, address, path string, lists []*cluster) (func(), error) {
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
	for _, list := range lists {
		group := analyticsCluster{ID: list.id, List: list.list, Threshold: list.threshold, Targets: []string{}}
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
	mux.HandleFunc("POST /api/v1/preview", api.preview)
	server := &http.Server{BaseContext: func(net.Listener) context.Context { return scanCtx }, Handler: mux, ReadTimeout: 10 * time.Second, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: time.Minute}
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
	json.NewEncoder(w).Encode(value)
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
		if !api.service.targets[did] {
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

// Work with counts of identical follow combinations. A large shared audience
// can then contribute to an overlap cell in a single addition.
const groupedFollows = `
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
	result := projection{WouldJoinSample: []string{}, WouldLeaveSample: []string{}, AsOf: time.Now().UTC(), Targets: []targetStats{}, Pairs: []pairStats{}, Breadth: []breadthBucket{}, Combinations: []combination{}}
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
		if !api.service.targets[target] {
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
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM published WHERE cluster=?", base.ID).Scan(&result.Published); err != nil {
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
	rows, err := tx.QueryContext(ctx, groupedFollows, string(queryIDs), api.service.owner, string(candidateJSON))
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
