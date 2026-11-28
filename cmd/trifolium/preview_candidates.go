package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/xrpc"
)

// Candidate scans are ephemeral. Never insert their actor DIDs or edges into the
// daemon's live discovery queues; only the sandbox asked to watch this target.
type candidateSnapshot struct {
	status   string
	actors   []string
	finished time.Time
}

type candidateCache struct {
	mu      sync.Mutex
	entries map[string]*candidateSnapshot
	slots   chan struct{}
	service *service
	ctx     context.Context
	wg      sync.WaitGroup
}

func (cache *candidateCache) snapshot(target string) candidateSnapshot {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.ctx.Err() != nil {
		return candidateSnapshot{status: "unavailable"}
	}
	if entry := cache.entries[target]; entry != nil && (entry.finished.IsZero() || time.Since(entry.finished) < 15*time.Minute) {
		return candidateSnapshot{status: entry.status, actors: slices.Clone(entry.actors)}
	}
	// Leave excess requests pending for the next poll. This bounds verification
	// traffic even when several dashboard users try different candidates.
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

const previewCandidateLimit = 2000
const candidateCacheSize = 16

func (a *service) scanCandidate(ctx context.Context, target string, add func(string)) string {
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
	// Both indexes can have unique followers. Alternate pages so the candidate
	// limit doesn't reserve the entire sample for the first index.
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

func (a *service) previewFollows(ctx context.Context, actor, target string) (bool, error) {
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
