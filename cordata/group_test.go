package cordata

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/xrpc"
)

type multiPostFake struct {
	mu           sync.Mutex
	ownerDID     string
	listURI      string
	listRecord   *bsky.GraphList
	likes        map[string]map[string]bool // postURI -> set of liker DIDs
	reposts      map[string]map[string]bool // postURI -> set of reposter DIDs
	failPosts    map[string]bool            // postURI -> fail AppView & Constellation
	follows      map[string]bool
	items        map[string]string // rkey -> subject DID
	nextKey      int
	appViewCalls map[string]int
	createCalls  int
	deleteCalls  int
}

func newMultiPostFake(ownerDID, listURI string) *multiPostFake {
	return &multiPostFake{
		ownerDID:     ownerDID,
		listURI:      listURI,
		likes:        map[string]map[string]bool{},
		reposts:      map[string]map[string]bool{},
		failPosts:    map[string]bool{},
		follows:      map[string]bool{},
		items:        map[string]string{},
		appViewCalls: map[string]int{},
	}
}

func (f *multiPostFake) memberSet() map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]bool, len(f.items))
	for _, did := range f.items {
		out[did] = true
	}
	return out
}

func (f *multiPostFake) handler(t *testing.T) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		q := r.URL.Query()
		switch r.URL.Path {
		case "/xrpc/app.bsky.feed.getLikes":
			postURI := q.Get("uri")
			f.mu.Lock()
			f.appViewCalls[postURI]++
			failed := f.failPosts[postURI]
			dids := slices.Sorted(maps.Keys(f.likes[postURI]))
			f.mu.Unlock()
			if failed {
				http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
				return
			}
			likes := make([]map[string]any, 0, len(dids))
			for _, d := range dids {
				likes = append(likes, map[string]any{"actor": map[string]any{"did": d}})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"uri": postURI, "likes": likes})
		case "/xrpc/app.bsky.feed.getRepostedBy":
			postURI := q.Get("uri")
			f.mu.Lock()
			failed := f.failPosts[postURI]
			dids := slices.Sorted(maps.Keys(f.reposts[postURI]))
			f.mu.Unlock()
			if failed {
				http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
				return
			}
			rps := make([]map[string]any, 0, len(dids))
			for _, d := range dids {
				rps = append(rps, map[string]any{"did": d})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"uri": postURI, "repostedBy": rps})
		case "/xrpc/blue.microcosm.links.getBacklinks":
			postURI := q.Get("subject")
			f.mu.Lock()
			failed := f.failPosts[postURI]
			f.mu.Unlock()
			if failed {
				http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
				return
			}
			fmt.Fprint(w, `{"records":[]}`)
		case "/xrpc/com.atproto.repo.listRecords":
			if q.Get("collection") == palustre.FollowCollection {
				f.mu.Lock()
				dids := slices.Sorted(maps.Keys(f.follows))
				f.mu.Unlock()
				recs := make([]map[string]any, 0, len(dids))
				for i, d := range dids {
					recs = append(recs, map[string]any{
						"uri":   fmt.Sprintf("at://%s/%s/f%d", f.ownerDID, palustre.FollowCollection, i),
						"value": map[string]any{"$type": palustre.FollowCollection, "subject": d, "createdAt": "2026-01-01T00:00:00Z"},
					})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"records": recs})
				return
			}
			f.mu.Lock()
			keys := slices.Sorted(maps.Keys(f.items))
			recs := make([]map[string]any, 0, len(keys))
			for _, k := range keys {
				recs = append(recs, map[string]any{
					"uri": fmt.Sprintf("at://%s/%s/%s", f.ownerDID, palustre.ItemCollection, k),
					"value": map[string]any{
						"$type":     palustre.ItemCollection,
						"list":      f.listURI,
						"subject":   f.items[k],
						"createdAt": "2026-01-01T00:00:00Z",
					},
				})
			}
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"records": recs})
		case "/xrpc/com.atproto.repo.getRecord":
			col := q.Get("collection")
			rkey := q.Get("rkey")
			f.mu.Lock()
			defer f.mu.Unlock()
			if col == palustre.ListCollection {
				if f.listRecord == nil {
					http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"uri":   f.listURI,
					"cid":   "bafy-list",
					"value": f.listRecord,
				})
				return
			}
			subj, ok := f.items[rkey]
			if !ok {
				http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"uri": fmt.Sprintf("at://%s/%s/%s", f.ownerDID, palustre.ItemCollection, rkey),
				"cid": "bafy-item",
				"value": map[string]any{
					"$type":     palustre.ItemCollection,
					"list":      f.listURI,
					"subject":   subj,
					"createdAt": "2026-01-01T00:00:00Z",
				},
			})
		case "/xrpc/com.atproto.repo.putRecord":
			var in atproto.RepoPutRecord_Input
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.mu.Lock()
			if rec, ok := in.Record.Val.(*bsky.GraphList); ok {
				copyRec := *rec
				f.listRecord = &copyRec
			}
			f.mu.Unlock()
			fmt.Fprintf(w, `{"uri":%q,"cid":"bafy-list-2"}`, f.listURI)
		case "/xrpc/com.atproto.repo.createRecord":
			var in struct {
				Collection string          `json:"collection"`
				Rkey       string          `json:"rkey"`
				Record     json.RawMessage `json:"record"`
			}
			_ = json.NewDecoder(r.Body).Decode(&in)
			f.mu.Lock()
			if in.Collection == palustre.ListCollection {
				var rec bsky.GraphList
				_ = json.Unmarshal(in.Record, &rec)
				f.listRecord = &rec
				f.mu.Unlock()
				fmt.Fprintf(w, `{"uri":%q,"cid":"bafy-list"}`, f.listURI)
				return
			}
			var item struct {
				Subject string `json:"subject"`
			}
			_ = json.Unmarshal(in.Record, &item)
			key := in.Rkey
			if key == "" {
				f.nextKey++
				key = fmt.Sprintf("item-%d", f.nextKey)
			}
			f.items[key] = item.Subject
			f.createCalls++
			f.mu.Unlock()
			fmt.Fprintf(w, `{"uri":"at://%s/%s/%s","cid":"bafy"}`, f.ownerDID, palustre.ItemCollection, key)
		case "/xrpc/com.atproto.repo.deleteRecord":
			var in struct {
				Rkey string `json:"rkey"`
			}
			_ = json.NewDecoder(r.Body).Decode(&in)
			f.mu.Lock()
			delete(f.items, in.Rkey)
			f.deleteCalls++
			f.mu.Unlock()
			fmt.Fprint(w, `{}`)
		case "/xrpc/com.atproto.repo.uploadBlob":
			fmt.Fprint(w, `{"blob":{"$type":"blob","ref":{"$link":"bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"},"mimeType":"image/png","size":1}}`)
		case "/xrpc/com.atproto.server.refreshSession":
			fmt.Fprintf(w, `{"did":%q,"handle":"owner.example","accessJwt":"access","refreshJwt":"refresh"}`, f.ownerDID)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.Error(w, "unexpected", http.StatusNotFound)
		}
	})
}

func TestPostGroupBackoffAndPartialFailureSafety(t *testing.T) {
	const (
		ownerDID = "did:example:owner"
		postA    = "at://did:example:author/app.bsky.feed.post/post-a"
		postB    = "at://did:example:author/app.bsky.feed.post/post-b"
		listURI  = "at://" + ownerDID + "/app.bsky.graph.list/shared1"
	)

	fake := newMultiPostFake(ownerDID, listURI)
	fake.likes[postA] = map[string]bool{"did:example:a1": true, "did:example:shared": true}
	fake.reposts[postB] = map[string]bool{"did:example:b1": true, "did:example:shared": true}

	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()

	session := &palustre.Session{
		Config: palustre.Config{Slingshot: srv.URL, WriteInterval: time.Nanosecond},
		HTTP:   srv.Client(),
		Client: &xrpc.Client{
			Host:   srv.URL,
			Client: srv.Client(),
			Auth:   &xrpc.AuthInfo{Did: ownerDID, AccessJwt: "access", RefreshJwt: "refresh"},
		},
	}
	owner := &ownerSession{Session: session}
	view := &xrpc.Client{Host: srv.URL, Client: srv.Client()}

	nowTime := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	now := func() time.Time { return nowTime }
	group := newPostGroupScan("reactions", listURI, []string{postA, postB})

	// Pass 1: union of both posts added without duplicating shared member.
	if err := group.sync(t.Context(), owner, view, srv.URL, 5*time.Minute, 2*time.Hour, now); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	want := map[string]bool{"did:example:a1": true, "did:example:b1": true, "did:example:shared": true}
	if got := fake.memberSet(); !maps.Equal(got, want) {
		t.Fatalf("pass 1 members = %v, want %v", got, want)
	}
	if len(fake.items) != 3 {
		t.Fatalf("expected 3 deduplicated items, got %d", len(fake.items))
	}

	// Pass 2 (+5m): postA is quiet (quietPasses -> 1, next +10m), postB gets new member b2 (quietPasses -> 0, next +5m).
	nowTime = nowTime.Add(5 * time.Minute)
	fake.mu.Lock()
	fake.reposts[postB]["did:example:b2"] = true
	fake.mu.Unlock()
	if err := group.sync(t.Context(), owner, view, srv.URL, 5*time.Minute, 2*time.Hour, now); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	want["did:example:b2"] = true
	if got := fake.memberSet(); !maps.Equal(got, want) {
		t.Fatalf("pass 2 members = %v, want %v", got, want)
	}

	// Pass 3 (+5m): postA is NOT due yet (next in 5m), postB IS due and drops b1.
	// postA's members must stay intact without re-fetching postA from AppView.
	nowTime = nowTime.Add(5 * time.Minute)
	fake.mu.Lock()
	callsBeforeA := fake.appViewCalls[postA]
	delete(fake.reposts[postB], "did:example:b1")
	fake.mu.Unlock()
	if err := group.sync(t.Context(), owner, view, srv.URL, 5*time.Minute, 2*time.Hour, now); err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if fake.appViewCalls[postA] != callsBeforeA {
		t.Fatalf("quiet postA was rescanned early: before=%d after=%d", callsBeforeA, fake.appViewCalls[postA])
	}
	delete(want, "did:example:b1")
	if got := fake.memberSet(); !maps.Equal(got, want) {
		t.Fatalf("pass 3 members = %v, want %v", got, want)
	}

	// Pass 4 (+10m): postA fails discovery, postB removes b2 and adds b3, and owner follows a1.
	// Partial failure must preserve unverified members (b2 stays), add b3, and STILL exclude owner-followed a1.
	nowTime = nowTime.Add(10 * time.Minute)
	fake.mu.Lock()
	fake.failPosts[postA] = true
	delete(fake.reposts[postB], "did:example:b2")
	fake.reposts[postB]["did:example:b3"] = true
	fake.follows["did:example:a1"] = true
	fake.mu.Unlock()
	if err := group.sync(t.Context(), owner, view, srv.URL, 5*time.Minute, 2*time.Hour, now); err == nil {
		t.Fatal("pass 4 expected discovery error for failing postA")
	}
	wantPartial := map[string]bool{"did:example:shared": true, "did:example:b2": true, "did:example:b3": true}
	if got := fake.memberSet(); !maps.Equal(got, wantPartial) {
		t.Fatalf("pass 4 members = %v, want %v", got, wantPartial)
	}

	// Pass 5 (+5m): postA recovers; now b2 is cleanly removed.
	nowTime = nowTime.Add(5 * time.Minute)
	fake.mu.Lock()
	fake.failPosts[postA] = false
	fake.mu.Unlock()
	if err := group.sync(t.Context(), owner, view, srv.URL, 5*time.Minute, 2*time.Hour, now); err != nil {
		t.Fatalf("pass 5: %v", err)
	}
	delete(wantPartial, "did:example:b2")
	if got := fake.memberSet(); !maps.Equal(got, wantPartial) {
		t.Fatalf("pass 5 members = %v, want %v", got, wantPartial)
	}
}

func TestRunEmbeddedAdoptsSinglePostListForGroup(t *testing.T) {
	const (
		ownerDID = "did:example:owner"
		postA    = "at://did:example:author/app.bsky.feed.post/post-a"
		postB    = "at://did:example:author/app.bsky.feed.post/post-b"
		listURI  = "at://" + ownerDID + "/app.bsky.graph.list/255rssuvqxgdi"
	)

	fake := newMultiPostFake(ownerDID, listURI)
	purpose := "app.bsky.graph.defs#modlist"
	oldDesc := "Users who liked or reposted https://bsky.app/profile/did:example:author/post/post-a"
	fake.listRecord = &bsky.GraphList{
		LexiconTypeID: palustre.ListCollection,
		Name:          palustre.ListTitle(listURI),
		Description:   &oldDesc,
		Purpose:       &purpose,
		CreatedAt:     "2026-01-01T00:00:00Z",
	}
	// Pre-existing member from postA should NOT be rewritten.
	fake.items["existing-1"] = "did:example:existing"
	fake.likes[postA] = map[string]bool{"did:example:existing": true}
	fake.likes[postB] = map[string]bool{"did:example:newcomer": true}

	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	session := &palustre.Session{
		Config: palustre.Config{Slingshot: srv.URL, WriteInterval: time.Nanosecond},
		HTTP:   srv.Client(),
		Client: &xrpc.Client{
			Host:   srv.URL,
			Client: srv.Client(),
			Auth:   &xrpc.AuthInfo{Did: ownerDID, AccessJwt: "access", RefreshJwt: "refresh"},
		},
	}

	err := RunEmbedded(ctx, EmbeddedConfig{
		Session:       session,
		AppView:       srv.URL,
		Constellation: srv.URL,
		PostGroups: []PostGroup{{
			ID:      "reactions",
			Posts:   []string{postA, postB},
			ListURI: listURI,
		}},
		Pause: func(context.Context, time.Duration) bool {
			cancel()
			return false
		},
	})
	if err != nil {
		t.Fatalf("RunEmbedded: %v", err)
	}
	want := map[string]bool{"did:example:existing": true, "did:example:newcomer": true}
	if got := fake.memberSet(); !maps.Equal(got, want) {
		t.Fatalf("members = %v, want %v", got, want)
	}
	if fake.createCalls != 1 {
		t.Fatalf("createCalls = %d, want 1 (only newcomer should be added)", fake.createCalls)
	}
	if fake.listRecord == nil || fake.listRecord.Description == nil || !strings.Contains(*fake.listRecord.Description, "watched posts") {
		t.Fatalf("expected adopted group description, got %+v", fake.listRecord)
	}
}

type handlerTransport struct{ handler http.Handler }

func (tr handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	tr.handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func FuzzPostGroupReconciliation(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7})
	f.Add([]byte{1, 14, 2, 15, 3, 12, 4, 13})
	f.Fuzz(func(t *testing.T, history []byte) {
		const (
			ownerDID = "did:example:owner"
			postA    = "at://did:example:author/app.bsky.feed.post/a"
			postB    = "at://did:example:author/app.bsky.feed.post/b"
			listURI  = "at://" + ownerDID + "/app.bsky.graph.list/fuzz"
			baseURL  = "https://fake.test"
		)
		posts := []string{postA, postB}
		actors := []string{"did:example:u0", "did:example:u1", "did:example:u2", "did:example:u3"}

		fake := newMultiPostFake(ownerDID, listURI)
		for _, p := range posts {
			fake.likes[p] = map[string]bool{}
			fake.reposts[p] = map[string]bool{}
		}
		client := &http.Client{Transport: handlerTransport{handler: fake.handler(t)}}

		session := &palustre.Session{
			Config: palustre.Config{Slingshot: baseURL, WriteInterval: time.Nanosecond},
			HTTP:   client,
			Client: &xrpc.Client{
				Host:   baseURL,
				Client: client,
				Auth:   &xrpc.AuthInfo{Did: ownerDID, AccessJwt: "access", RefreshJwt: "refresh"},
			},
		}
		owner := &ownerSession{Session: session}
		view := &xrpc.Client{Host: baseURL, Client: client}
		group := newPostGroupScan("fuzz", listURI, posts)

		nowTime := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
		now := func() time.Time { return nowTime }

		// Independent model state matching the fake repository.
		modelLikes := map[string]map[string]bool{postA: {}, postB: {}}
		modelReposts := map[string]map[string]bool{postA: {}, postB: {}}
		modelFollows := map[string]bool{}

		limit := min(len(history), 24)
		for _, op := range history[:limit] {
			actor := actors[op&3]
			p := posts[(op>>2)&1]
			switch (op >> 3) % 6 {
			case 0: // toggle like
				if modelLikes[p][actor] {
					delete(modelLikes[p], actor)
					delete(fake.likes[p], actor)
				} else {
					modelLikes[p][actor] = true
					fake.likes[p][actor] = true
				}
			case 1: // toggle repost
				if modelReposts[p][actor] {
					delete(modelReposts[p], actor)
					delete(fake.reposts[p], actor)
				} else {
					modelReposts[p][actor] = true
					fake.reposts[p][actor] = true
				}
			case 2: // toggle owner follow
				if modelFollows[actor] {
					delete(modelFollows, actor)
					delete(fake.follows, actor)
				} else {
					modelFollows[actor] = true
					fake.follows[actor] = true
				}
			case 3: // inject transient single-post failure and sync when posts are due
				nowTime = nowTime.Add(3 * time.Hour)
				fake.failPosts[p] = true
				before := fake.memberSet()
				_ = group.sync(t.Context(), owner, view, baseURL, 5*time.Minute, 2*time.Hour, now)
				after := fake.memberSet()
				for d := range before {
					if !modelFollows[d] && d != ownerDID && !after[d] {
						t.Fatalf("removed non-excluded member %s during partial failure of %s", d, p)
					}
				}
				for d := range modelFollows {
					if after[d] {
						t.Fatalf("failed to exclude owner-followed %s during partial failure", d)
					}
				}
				fake.failPosts[p] = false
			case 4: // advance clock past max backoff and run clean sync
				nowTime = nowTime.Add(3 * time.Hour)
				if err := group.sync(t.Context(), owner, view, baseURL, 5*time.Minute, 2*time.Hour, now); err != nil {
					t.Fatalf("clean sync failed: %v", err)
				}
				want := map[string]bool{}
				for _, pp := range posts {
					for d := range modelLikes[pp] {
						if !modelFollows[d] && d != ownerDID {
							want[d] = true
						}
					}
					for d := range modelReposts[pp] {
						if !modelFollows[d] && d != ownerDID {
							want[d] = true
						}
					}
				}
				if got := fake.memberSet(); !maps.Equal(got, want) {
					t.Fatalf("clean sync mismatch: got=%v want=%v", got, want)
				}
			case 5: // advance by 5m (tests quiet post cache preservation)
				nowTime = nowTime.Add(5 * time.Minute)
				if err := group.sync(t.Context(), owner, view, baseURL, 5*time.Minute, 2*time.Hour, now); err != nil {
					t.Fatalf("5m sync failed: %v", err)
				}
			}
		}

		// Final clean convergence after advancing past max backoff.
		nowTime = nowTime.Add(3 * time.Hour)
		if err := group.sync(t.Context(), owner, view, baseURL, 5*time.Minute, 2*time.Hour, now); err != nil {
			t.Fatalf("final sync failed: %v", err)
		}
		want := map[string]bool{}
		for _, pp := range posts {
			for d := range modelLikes[pp] {
				if !modelFollows[d] && d != ownerDID {
					want[d] = true
				}
			}
			for d := range modelReposts[pp] {
				if !modelFollows[d] && d != ownerDID {
					want[d] = true
				}
			}
		}
		if got := fake.memberSet(); !maps.Equal(got, want) {
			t.Fatalf("final convergence mismatch: got=%v want=%v", got, want)
		}
	})
}
