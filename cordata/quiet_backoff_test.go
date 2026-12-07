package cordata

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/xrpc"
)

func TestQuietPostDelayProgression(t *testing.T) {
	base := 5 * time.Minute
	want := []time.Duration{
		5 * time.Minute,
		10 * time.Minute,
		20 * time.Minute,
		40 * time.Minute,
		80 * time.Minute,
		2 * time.Hour,
		2 * time.Hour,
	}
	for pass, expected := range want {
		if got := quietPostDelay(base, 0, pass); got != expected {
			t.Fatalf("pass %d: got %s, want %s", pass, got, expected)
		}
	}
	if got := quietPostDelay(5*time.Minute, 15*time.Minute, 5); got != 15*time.Minute {
		t.Fatalf("custom cap: got %s, want 15m", got)
	}
	if got := quietPostDelay(10*time.Minute, 5*time.Minute, 3); got != 10*time.Minute {
		t.Fatalf("cap below base: got %s, want 10m", got)
	}
}

func TestQuietBackoffAndConfirmedAbsentBacklinks(t *testing.T) {
	const (
		ownerDID   = "did:example:owner"
		postURI    = "at://did:example:author/app.bsky.feed.post/quiet"
		listURI    = "at://" + ownerDID + "/app.bsky.graph.list/list1"
		liker1     = "did:example:liker1"
		liker2     = "did:example:liker2"
		deletedDID = "did:example:deleted"
		inactive   = "did:example:inactive"
		mismatched = "did:example:mismatched"
	)

	var (
		mu              sync.Mutex
		appViewLikes    = []string{liker1}
		listItems       = map[string]string{} // rkey -> subject
		nextItemKey     = 0
		getRecordCalls  = map[string]int{}
		repoStatusCalls = map[string]int{}
	)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/xrpc/blue.microcosm.identity.resolveMiniDoc":
			did := r.URL.Query().Get("identifier")
			fmt.Fprintf(w, `{"did":%q,"handle":"user.example","pds":%q}`, did, srv.URL)
		case "/xrpc/app.bsky.feed.getLikes":
			mu.Lock()
			likes := make([]map[string]any, 0, len(appViewLikes))
			for _, d := range appViewLikes {
				likes = append(likes, map[string]any{"actor": map[string]any{"did": d}})
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"uri": postURI, "likes": likes})
		case "/xrpc/app.bsky.feed.getRepostedBy":
			_ = json.NewEncoder(w).Encode(map[string]any{"uri": postURI, "repostedBy": []any{}})
		case "/xrpc/blue.microcosm.links.getBacklinks":
			if r.URL.Query().Get("source") != likeCollection+":subject.uri" {
				fmt.Fprint(w, `{"records":[]}`)
				return
			}
			fmt.Fprintf(w, `{"records":[
				{"did":%q,"collection":%q,"rkey":"r-del"},
				{"did":%q,"collection":%q,"rkey":"r-inact"},
				{"did":%q,"collection":%q,"rkey":"r-mis"}
			]}`, deletedDID, likeCollection, inactive, likeCollection, mismatched, likeCollection)
		case "/xrpc/com.atproto.repo.getRecord":
			repo := r.URL.Query().Get("repo")
			rkey := r.URL.Query().Get("rkey")
			if repo == ownerDID {
				mu.Lock()
				subj, ok := listItems[rkey]
				mu.Unlock()
				if !ok {
					http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
					return
				}
				fmt.Fprintf(w, `{"uri":"at://%s/%s/%s","cid":"bafy","value":{"$type":%q,"list":%q,"subject":%q,"createdAt":"2026-01-01T00:00:00Z"}}`,
					ownerDID, palustre.ItemCollection, rkey, palustre.ItemCollection, listURI, subj)
				return
			}
			mu.Lock()
			getRecordCalls[repo]++
			mu.Unlock()
			switch repo {
			case deletedDID:
				http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
			case inactive:
				http.Error(w, `{"error":"RepoDeactivated"}`, http.StatusBadRequest)
			case mismatched:
				fmt.Fprintf(w, `{"uri":"at://%s/%s/%s","value":{"$type":"app.bsky.feed.like","subject":{"uri":"at://did:example:author/app.bsky.feed.post/other","cid":"bafy"},"createdAt":"2026-01-01T00:00:00Z"}}`, repo, likeCollection, rkey)
			default:
				http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
			}
		case "/xrpc/com.atproto.sync.getRepoStatus":
			did := r.URL.Query().Get("did")
			mu.Lock()
			repoStatusCalls[did]++
			mu.Unlock()
			fmt.Fprintf(w, `{"did":%q,"active":false,"status":"deactivated"}`, did)
		case "/xrpc/com.atproto.repo.listRecords":
			col := r.URL.Query().Get("collection")
			if col == palustre.FollowCollection {
				fmt.Fprint(w, `{"records":[]}`)
				return
			}
			mu.Lock()
			records := make([]map[string]any, 0, len(listItems))
			for k, subj := range listItems {
				records = append(records, map[string]any{
					"uri": "at://" + ownerDID + "/" + "app.bsky.graph.listitem" + "/" + k,
					"value": map[string]any{
						"$type":     "app.bsky.graph.listitem",
						"list":      listURI,
						"subject":   subj,
						"createdAt": "2026-01-01T00:00:00Z",
					},
				})
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"records": records})
		case "/xrpc/com.atproto.server.refreshSession":
			fmt.Fprintf(w, `{"did":%q,"handle":"owner.example","accessJwt":"access","refreshJwt":"refresh"}`, ownerDID)
		case "/xrpc/com.atproto.repo.createRecord":
			var in struct {
				Record struct {
					Subject string `json:"subject"`
				} `json:"record"`
			}
			_ = json.NewDecoder(r.Body).Decode(&in)
			mu.Lock()
			nextItemKey++
			key := fmt.Sprintf("item-%d", nextItemKey)
			listItems[key] = in.Record.Subject
			mu.Unlock()
			fmt.Fprintf(w, `{"uri":"at://%s/%s/%s","cid":"bafy"}`, ownerDID, "app.bsky.graph.listitem", key)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.Error(w, "unexpected", http.StatusNotFound)
		}
	}))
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

	nowTime := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	now := func() time.Time { return nowTime }
	scan := postScan{post: postURI, list: listURI, absentTTL: defaultAbsentBacklinkTTL}

	// Pass 1: adds liker1 and verifies all three Constellation-only backlinks.
	if err := scan.sync(t.Context(), owner, view, srv.URL, now); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if scan.quietPasses != 0 {
		t.Fatalf("pass 1 quietPasses = %d, want 0 (added liker1)", scan.quietPasses)
	}
	mu.Lock()
	if getRecordCalls[deletedDID] != 1 || getRecordCalls[inactive] != 1 || getRecordCalls[mismatched] != 1 {
		t.Fatalf("pass 1 getRecordCalls = %v, want 1 each", getRecordCalls)
	}
	if repoStatusCalls[inactive] != 1 {
		t.Fatalf("pass 1 repoStatusCalls = %v, want 1 for inactive", repoStatusCalls)
	}
	mu.Unlock()

	// Pass 2 (10 minutes later): unchanged post; confirmed-absent records are skipped,
	// live mismatched record is still rechecked, and quietPasses increments.
	nowTime = nowTime.Add(10 * time.Minute)
	if err := scan.sync(t.Context(), owner, view, srv.URL, now); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if scan.quietPasses != 1 {
		t.Fatalf("pass 2 quietPasses = %d, want 1", scan.quietPasses)
	}
	mu.Lock()
	if getRecordCalls[deletedDID] != 1 || getRecordCalls[inactive] != 1 {
		t.Fatalf("pass 2 rechecked confirmed-absent backlinks: %v", getRecordCalls)
	}
	if repoStatusCalls[inactive] != 1 {
		t.Fatalf("pass 2 rechecked inactive repo status: %v", repoStatusCalls)
	}
	if getRecordCalls[mismatched] != 2 {
		t.Fatalf("pass 2 did not recheck live mismatched record: %v", getRecordCalls)
	}
	mu.Unlock()

	// Pass 3 (7 hours later, past absentTTL): bounded audit rechecks absent backlinks once.
	nowTime = nowTime.Add(7 * time.Hour)
	if err := scan.sync(t.Context(), owner, view, srv.URL, now); err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if scan.quietPasses != 2 {
		t.Fatalf("pass 3 quietPasses = %d, want 2", scan.quietPasses)
	}
	mu.Lock()
	if getRecordCalls[deletedDID] != 2 || getRecordCalls[inactive] != 2 {
		t.Fatalf("pass 3 did not re-audit expired absent backlinks: %v", getRecordCalls)
	}
	mu.Unlock()

	// Pass 4: a new liker arrives; quietPasses resets immediately to 0.
	mu.Lock()
	appViewLikes = append(appViewLikes, liker2)
	mu.Unlock()
	nowTime = nowTime.Add(5 * time.Minute)
	if err := scan.sync(t.Context(), owner, view, srv.URL, now); err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if scan.quietPasses != 0 {
		t.Fatalf("pass 4 quietPasses = %d, want 0 after new member", scan.quietPasses)
	}
}

func TestRunEmbeddedSharesSessionAndOwnerFollows(t *testing.T) {
	const (
		ownerDID   = "did:example:owner"
		followedID = "did:example:followed"
		likerDID   = "did:example:liker"
		postURI    = "at://did:example:author/app.bsky.feed.post/embed"
	)

	var ownerFollowWalks atomic.Int64
	var writeHookCalls atomic.Int64
	var addedSubject atomic.Value
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/xrpc/com.atproto.repo.getRecord":
			http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
		case "/xrpc/app.bsky.feed.getLikes":
			fmt.Fprintf(w, `{"uri":%q,"likes":[{"actor":{"did":%q}},{"actor":{"did":%q}}]}`, postURI, followedID, likerDID)
		case "/xrpc/app.bsky.feed.getRepostedBy":
			fmt.Fprintf(w, `{"uri":%q,"repostedBy":[]}`, postURI)
		case "/xrpc/blue.microcosm.links.getBacklinks":
			fmt.Fprint(w, `{"records":[]}`)
		case "/xrpc/com.atproto.repo.listRecords":
			if r.URL.Query().Get("collection") == palustre.FollowCollection {
				ownerFollowWalks.Add(1)
			}
			fmt.Fprint(w, `{"records":[]}`)
		case "/xrpc/com.atproto.repo.createRecord":
			var in struct {
				Collection string `json:"collection"`
				Record     struct {
					Subject string `json:"subject"`
				} `json:"record"`
			}
			_ = json.NewDecoder(r.Body).Decode(&in)
			if in.Collection == "app.bsky.graph.listitem" {
				addedSubject.Store(in.Record.Subject)
			}
			fmt.Fprint(w, `{"uri":"at://did:example:owner/app.bsky.graph.listitem/1","cid":"bafy"}`)
		case "/xrpc/com.atproto.repo.uploadBlob":
			fmt.Fprint(w, `{"blob":{"$type":"blob","ref":{"$link":"bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"},"mimeType":"image/png","size":1}}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.Error(w, "unexpected", http.StatusNotFound)
		}
	}))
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

	err := RunEmbedded(ctx, EmbeddedConfig{
		Session:       session,
		AppView:       srv.URL,
		Constellation: srv.URL,
		Posts:         []string{postURI},
		Write: func(ctx context.Context, fn func() error) error {
			writeHookCalls.Add(1)
			return fn()
		},
		ReadOwnerFollows: func(context.Context, *xrpc.Client) (map[string]bool, error) {
			return map[string]bool{followedID: true}, nil
		},
		Pause: func(context.Context, time.Duration) bool {
			cancel()
			return false
		},
	})
	if err != nil {
		t.Fatalf("RunEmbedded: %v", err)
	}
	if ownerFollowWalks.Load() != 0 {
		t.Fatalf("expected 0 owner follow listRecords walks when ReadOwnerFollows is supplied, got %d", ownerFollowWalks.Load())
	}
	if writeHookCalls.Load() == 0 {
		t.Fatal("expected Write hook to be invoked")
	}
	if got, _ := addedSubject.Load().(string); got != likerDID {
		t.Fatalf("added subject = %q, want %q (followed account should be excluded)", got, likerDID)
	}
}
