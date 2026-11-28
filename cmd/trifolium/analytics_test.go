package main

import (
	"fmt"
	"maps"
	"math/bits"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func FuzzSandboxEligibility(f *testing.F) {
	f.Add([]byte{1, 3, 5, 7, 6, 0}, byte(7), byte(1))
	f.Add([]byte{0x87, 0x17, 0x3f}, byte(4), byte(0))
	f.Fuzz(func(t *testing.T, rows []byte, selected, threshold byte) {
		a := openStore(t, ":memory:")
		configure(t, a)
		views := []string{targets[0], targets[1], targets[2], "did:example:candidate"}
		request := previewRequest{Cluster: "garden", Threshold: int(threshold%4) + 1, Targets: []string{}}
		for i, did := range views {
			if selected&(1<<i) != 0 {
				request.Targets = append(request.Targets, did)
			}
		}
		sample := &candidateSnapshot{status: "complete", finished: time.Now()}
		api := analyticsAPI{reader: a.DB, service: a, candidates: candidateCache{ctx: t.Context(), entries: map[string]*candidateSnapshot{views[3]: sample}}}
		beforeSet, afterSet := map[string]bool{}, map[string]bool{}
		distribution := map[int]int{}
		combos := map[string]int{}
		marginal := map[string]int{}
		audiences := map[string]map[string]bool{}
		for i, raw := range rows[:min(len(rows), 25)] {
			actor := fmt.Sprintf("did:example:test%d", i)
			membership := raw & 15
			for j, target := range targets {
				if membership&(1<<j) != 0 {
					execute(t, a, "INSERT INTO edges VALUES(?,?,?)", actor, target, target)
					execute(t, a, "INSERT INTO edges VALUES(?,?,?)", actor, "second"+target, target)
				}
				if raw&(16<<j) != 0 {
					execute(t, a, "INSERT INTO follower_blocks VALUES(?,?)", target, actor)
					membership &^= 1 << j
				}
			}
			if membership&8 != 0 {
				sample.actors = append(sample.actors, actor)
			}
			if raw&128 != 0 {
				execute(t, a, "INSERT INTO edges VALUES(?,?,?)", owner, actor, actor)
				continue
			}
			if membership&3 != 0 {
				beforeSet[actor] = true
			}
			active := selected & membership
			depth := bits.OnesCount8(active)
			if depth >= request.Threshold {
				afterSet[actor] = true
			}
			if depth > 0 {
				distribution[depth]++
				var ids []string
				for j, did := range views {
					if active&(1<<j) == 0 {
						continue
					}
					ids = append(ids, did)
					if audiences[did] == nil {
						audiences[did] = map[string]bool{}
					}
					audiences[did][actor] = true
					if bits.OnesCount8(active&^(1<<j)) < request.Threshold && afterSet[actor] {
						marginal[did]++
					}
				}
				slices.Sort(ids)
				combos[strings.Join(ids, ",")]++
			}
		}
		for _, id := range targets[:2] {
			beforeSet[id] = true
		}
		for _, id := range request.Targets {
			afterSet[id] = true
			marginal[id]++
		}
		slices.Sort(request.Targets)
		result, err := api.project(t.Context(), analyticsCluster{ID: "garden", Threshold: 1, Targets: targets[:2]}, request)
		requireOK(t, err)
		joins, leaves := maps.Clone(afterSet), maps.Clone(beforeSet)
		for did := range beforeSet {
			delete(joins, did)
		}
		for did := range afterSet {
			delete(leaves, did)
		}
		if result.Projected != len(afterSet) || result.Eligible != len(beforeSet) || result.WouldJoin != len(joins) || result.WouldLeave != len(leaves) {
			t.Fatalf("preview %+v disagrees with %v -> %v", result, beforeSet, afterSet)
		}
		if !slices.Equal(slices.Sorted(maps.Keys(joins)), slices.Sorted(slices.Values(result.WouldJoinSample))) || !slices.Equal(slices.Sorted(maps.Keys(leaves)), slices.Sorted(slices.Values(result.WouldLeaveSample))) {
			t.Fatal("inspection samples must contain the accounts whose status changed")
		}
		for _, pair := range result.Pairs {
			overlap := 0
			for actor := range audiences[pair.A] {
				if audiences[pair.B][actor] {
					overlap++
				}
			}
			if pair.Shared != overlap {
				t.Fatalf("%s and %s overlap by %d, got %d", pair.A, pair.B, overlap, pair.Shared)
			}
		}
		for _, bucket := range result.Breadth {
			distribution[bucket.Count] -= bucket.Accounts
		}
		for _, delta := range distribution {
			if delta != 0 {
				t.Fatal("incorrect audience breadth")
			}
		}
		for _, combo := range result.Combinations {
			combos[strings.Join(combo.Targets, ",")] -= combo.Accounts
		}
		for _, delta := range combos {
			if delta != 0 {
				t.Fatal("incorrect exact combination")
			}
		}
		for _, target := range result.Targets {
			if target.Marginal != marginal[target.DID] {
				t.Fatalf("incorrect marginal contribution for %s", target.DID)
			}
		}
	})
}

func TestSandboxCandidateVerifiesFollowersAndExcludesBlockers(t *testing.T) {
	a := openStore(t, ":memory:")
	a.constellation = "https://index.invalid"
	a.api.Config.Slingshot = "https://resolver.invalid"
	target := "did:example:new"
	a.http = &http.Client{Transport: remoteFunc(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/xrpc/blue.microcosm.links.getBacklinks":
			if strings.HasPrefix(q.Get("source"), "app.bsky.graph.block") {
				return reply(200, `{"records":[{"did":"did:example:blocked","collection":"app.bsky.graph.block","rkey":"block"}]}`), nil
			}
			return reply(200, `{"records":[{"did":"did:example:stale","collection":"app.bsky.graph.follow","rkey":"follow"}]}`), nil
		case "/xrpc/app.bsky.graph.getFollowers":
			return reply(200, `{"subject":{"did":"did:example:new"},"followers":[{"did":"did:example:blocked"},{"did":"did:example:valid"}]}`), nil
		case "/xrpc/blue.microcosm.identity.resolveMiniDoc":
			return reply(200, fmt.Sprintf(`{"did":%q,"pds":"https://pds.invalid"}`, q.Get("identifier"))), nil
		case "/xrpc/com.atproto.repo.listRecords":
			if q.Get("repo") == "did:example:stale" {
				return reply(200, `{"records":[]}`), nil
			}
			if q.Get("repo") != "did:example:valid" {
				t.Fatalf("unexpected verification for %s", q.Get("repo"))
			}
			return reply(200, `{"records":[{"uri":"at://did:example:valid/app.bsky.graph.follow/x","value":{"$type":"app.bsky.graph.follow","subject":"did:example:new"}}]}`), nil
		}
		t.Fatalf("unexpected request %s", r.URL)
		return nil, nil
	})}
	a.api.HTTP = a.http
	var verified []string
	state := a.scanCandidate(t.Context(), target, func(did string) { verified = append(verified, did) })
	if state != "complete" || !slices.Equal(verified, []string{"did:example:valid"}) {
		t.Fatalf("%s: %v", state, verified)
	}
	var writes int
	requireOK(t, a.QueryRow("SELECT (SELECT count(*) FROM scans)+(SELECT count(*) FROM edges)+(SELECT count(*) FROM published)+(SELECT count(*) FROM watched)").Scan(&writes))
	if writes != 0 {
		t.Fatal("sandbox modified live membership state")
	}
}

func TestWatchedAccountWithOverlappingFollows(t *testing.T) {
	a := openStore(t, ":memory:")
	configure(t, a)
	execute(t, a, "INSERT INTO edges VALUES(?,?,?),(?,?,?)", targets[0], "other", targets[1], owner, "friend", targets[1])
	api := analyticsAPI{reader: a.DB, service: a}
	base := analyticsCluster{ID: "garden", Threshold: 1, Targets: targets[:2]}
	result, err := api.project(t.Context(), base, previewRequest{Targets: targets[1:2], Threshold: 1})
	requireOK(t, err)
	if result.Eligible != 1 || result.Projected != 1 || result.WouldLeave != 0 || result.Targets[0].Observed != 1 || result.Targets[0].Marginal != 1 {
		t.Fatalf("unexpected projection: %+v", result)
	}
}
