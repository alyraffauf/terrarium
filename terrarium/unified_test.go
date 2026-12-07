package terrarium

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/alyraffauf/terrarium/terrarium/storage"
	"github.com/bluesky-social/indigo/xrpc"
)

type fakeListRecord struct {
	Name        string
	Description string
}

type fakeNetwork struct {
	mu           sync.Mutex
	ownerDID     string
	follows      map[string]map[string]string            // actor -> rkey -> target
	lists        map[string]fakeListRecord               // listURI -> record
	listItems    map[string]map[string]string            // listURI -> rkey -> subject
	pdsRepos     map[string][]fakePDSRepo                // pds -> repos
	actorPDS     map[string]string                       // did -> pds (defaults to srv.URL)
	unresolvable map[string]bool                         // dids whose Slingshot lookup fails
	failList     string                                  // optional listURI whose createRecord fails
	failPDSPage  bool                                    // fail page 2 of listRepos
	getRecCalls  atomic.Int64                            // actor getRecord count (excluding owner list checks)
	listRecCalls atomic.Int64                            // actor listRecords count (excluding owner)
	listRepoPage atomic.Int64                            // listRepos page count
	writeOps     atomic.Int64                            // createRecord + deleteRecord on listitems
	writeOrder   []string                                // recorded "add:<list>:<did>" or "del:<list>:<did>"
	srv          *httptest.Server
}

type fakePDSRepo struct {
	DID    string
	Active bool
	Status string
}

func newFakeNetwork(t *testing.T, ownerDID string) *fakeNetwork {
	t.Helper()
	net := &fakeNetwork{
		ownerDID:     ownerDID,
		follows:      map[string]map[string]string{},
		lists:        map[string]fakeListRecord{},
		listItems:    map[string]map[string]string{},
		pdsRepos:     map[string][]fakePDSRepo{},
		actorPDS:     map[string]string{},
		unresolvable: map[string]bool{},
	}
	net.srv = httptest.NewServer(http.HandlerFunc(net.handle))
	t.Cleanup(net.srv.Close)
	return net
}

func (n *fakeNetwork) setFollow(actor, rkey, target string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.follows[actor] == nil {
		n.follows[actor] = map[string]string{}
	}
	n.follows[actor][rkey] = target
}

func (n *fakeNetwork) delFollow(actor, rkey string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.follows[actor], rkey)
}

func (n *fakeNetwork) membersOf(listURI string) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	seen := map[string]bool{}
	for _, subj := range n.listItems[listURI] {
		seen[subj] = true
	}
	out := make([]string, 0, len(seen))
	for did := range seen {
		out = append(out, did)
	}
	slices.Sort(out)
	return out
}

func (n *fakeNetwork) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/xrpc/com.atproto.server.refreshSession", "/xrpc/com.atproto.server.createSession":
		fmt.Fprintf(w, `{"did":%q,"handle":"owner.example","accessJwt":"access","refreshJwt":"refresh"}`, n.ownerDID)
	case "/xrpc/blue.microcosm.identity.resolveMiniDoc":
		id := r.URL.Query().Get("identifier")
		n.mu.Lock()
		unresolvable := n.unresolvable[id]
		pds := n.actorPDS[id]
		if pds == "" {
			pds = n.srv.URL
		}
		n.mu.Unlock()
		if unresolvable {
			http.Error(w, `{"error":"ActorNotFound","message":"Actor not found"}`, http.StatusBadRequest)
			return
		}
		handle := strings.TrimPrefix(id, "did:example:") + ".example"
		fmt.Fprintf(w, `{"did":%q,"handle":%q,"pds":%q}`, id, handle, pds)
	case "/xrpc/com.atproto.sync.getRepoStatus":
		did := r.URL.Query().Get("did")
		n.mu.Lock()
		active := true
		status := ""
		if repos, ok := n.pdsRepos[n.srv.URL]; ok {
			found := false
			for _, repo := range repos {
				if repo.DID == did {
					found = true
					active = repo.Active
					status = repo.Status
					break
				}
			}
			if !found && strings.HasPrefix(did, "did:example:pds-") {
				n.mu.Unlock()
				http.Error(w, `{"error":"RepoNotFound"}`, http.StatusBadRequest)
				return
			}
		}
		n.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"did": did, "active": active, "status": status})
	case "/xrpc/com.atproto.sync.listRepos":
		n.listRepoPage.Add(1)
		cursor := r.URL.Query().Get("cursor")
		n.mu.Lock()
		repos := slices.Clone(n.pdsRepos[n.srv.URL])
		failPage := n.failPDSPage
		n.mu.Unlock()
		const pageSize = 50
		start := 0
		if cursor != "" {
			fmt.Sscanf(cursor, "p%d", &start)
			if failPage {
				http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
				return
			}
		}
		end := min(len(repos), start+pageSize)
		out := make([]map[string]any, 0, end-start)
		for _, repo := range repos[start:end] {
			row := map[string]any{"did": repo.DID, "head": "bafy", "rev": "1", "active": repo.Active}
			if repo.Status != "" {
				row["status"] = repo.Status
			}
			out = append(out, row)
		}
		resp := map[string]any{"repos": out}
		if end < len(repos) {
			resp["cursor"] = fmt.Sprintf("p%d", end)
		}
		_ = json.NewEncoder(w).Encode(resp)
	case "/xrpc/com.atproto.repo.getRecord":
		repo := r.URL.Query().Get("repo")
		col := r.URL.Query().Get("collection")
		rkey := r.URL.Query().Get("rkey")
		n.mu.Lock()
		defer n.mu.Unlock()
		if repo == n.ownerDID && col == palustre.ListCollection {
			uri := fmt.Sprintf("at://%s/%s/%s", n.ownerDID, col, rkey)
			rec, ok := n.lists[uri]
			if !ok {
				http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"uri": uri,
				"cid": "bafy",
				"value": map[string]any{
					"$type":       col,
					"purpose":     "app.bsky.graph.defs#modlist",
					"name":        rec.Name,
					"description": rec.Description,
					"createdAt":   "2026-01-01T00:00:00Z",
				},
			})
			return
		}
		if repo == n.ownerDID && col == palustre.ItemCollection {
			for listURI, items := range n.listItems {
				if subj, ok := items[rkey]; ok {
					fmt.Fprintf(w, `{"uri":"at://%s/%s/%s","cid":"bafy","value":{"$type":%q,"list":%q,"subject":%q,"createdAt":"2026-01-01T00:00:00Z"}}`,
						n.ownerDID, col, rkey, col, listURI, subj)
					return
				}
			}
			http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
			return
		}
		if col == palustre.FollowCollection {
			if repo != n.ownerDID {
				n.getRecCalls.Add(1)
			}
			subj, ok := n.follows[repo][rkey]
			if !ok {
				http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
				return
			}
			fmt.Fprintf(w, `{"uri":"at://%s/%s/%s","cid":"bafy","value":{"$type":%q,"subject":%q,"createdAt":"2026-01-01T00:00:00Z"}}`,
				repo, col, rkey, col, subj)
			return
		}
		http.Error(w, `{"error":"RecordNotFound"}`, http.StatusBadRequest)
	case "/xrpc/com.atproto.repo.listRecords":
		repo := r.URL.Query().Get("repo")
		col := r.URL.Query().Get("collection")
		n.mu.Lock()
		defer n.mu.Unlock()
		if col == palustre.FollowCollection {
			if repo != n.ownerDID {
				n.listRecCalls.Add(1)
			}
			records := []map[string]any{}
			for rkey, subj := range n.follows[repo] {
				records = append(records, map[string]any{
					"uri": fmt.Sprintf("at://%s/%s/%s", repo, col, rkey),
					"cid": "bafy",
					"value": map[string]any{
						"$type":     col,
						"subject":   subj,
						"createdAt": "2026-01-01T00:00:00Z",
					},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"records": records})
			return
		}
		if repo == n.ownerDID && col == palustre.ItemCollection {
			records := []map[string]any{}
			for listURI, items := range n.listItems {
				for rkey, subj := range items {
					records = append(records, map[string]any{
						"uri": fmt.Sprintf("at://%s/%s/%s", n.ownerDID, col, rkey),
						"cid": "bafy",
						"value": map[string]any{
							"$type":     col,
							"list":      listURI,
							"subject":   subj,
							"createdAt": "2026-01-01T00:00:00Z",
						},
					})
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"records": records})
			return
		}
		fmt.Fprint(w, `{"records":[]}`)
	case "/xrpc/com.atproto.repo.createRecord":
		var in struct {
			Collection string `json:"collection"`
			Rkey       string `json:"rkey"`
			Record     struct {
				Name        string `json:"name"`
				Description string `json:"description"`
				List        string `json:"list"`
				Subject     string `json:"subject"`
			} `json:"record"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		n.mu.Lock()
		defer n.mu.Unlock()
		if in.Collection == palustre.ListCollection {
			uri := fmt.Sprintf("at://%s/%s/%s", n.ownerDID, in.Collection, in.Rkey)
			n.lists[uri] = fakeListRecord{Name: in.Record.Name, Description: in.Record.Description}
			fmt.Fprintf(w, `{"uri":%q,"cid":"bafy"}`, uri)
			return
		}
		if in.Collection == palustre.ItemCollection {
			if n.failList != "" && in.Record.List == n.failList {
				http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
				return
			}
			if n.listItems[in.Record.List] == nil {
				n.listItems[in.Record.List] = map[string]string{}
			}
			rkey := in.Rkey
			if rkey == "" {
				rkey = fmt.Sprintf("k%d", n.writeOps.Load()+1)
			}
			n.listItems[in.Record.List][rkey] = in.Record.Subject
			n.writeOps.Add(1)
			n.writeOrder = append(n.writeOrder, "add:"+in.Record.List+":"+in.Record.Subject)
			fmt.Fprintf(w, `{"uri":"at://%s/%s/%s","cid":"bafy"}`, n.ownerDID, in.Collection, rkey)
			return
		}
		fmt.Fprint(w, `{"uri":"at://example/other/1","cid":"bafy"}`)
	case "/xrpc/com.atproto.repo.putRecord":
		var in struct {
			Collection string `json:"collection"`
			Rkey       string `json:"rkey"`
			Record     struct {
				Name        string `json:"name"`
				Description string `json:"description"`
			} `json:"record"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		n.mu.Lock()
		uri := fmt.Sprintf("at://%s/%s/%s", n.ownerDID, in.Collection, in.Rkey)
		if in.Collection == palustre.ListCollection {
			n.lists[uri] = fakeListRecord{Name: in.Record.Name, Description: in.Record.Description}
		}
		n.mu.Unlock()
		fmt.Fprintf(w, `{"uri":%q,"cid":"bafy"}`, uri)
	case "/xrpc/com.atproto.repo.deleteRecord":
		var in struct {
			Collection string `json:"collection"`
			Rkey       string `json:"rkey"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		n.mu.Lock()
		defer n.mu.Unlock()
		if in.Collection == palustre.ItemCollection {
			for listURI, items := range n.listItems {
				if subj, ok := items[in.Rkey]; ok {
					delete(items, in.Rkey)
					n.writeOps.Add(1)
					n.writeOrder = append(n.writeOrder, "del:"+listURI+":"+subj)
					break
				}
			}
		}
		fmt.Fprint(w, `{}`)
	case "/xrpc/com.atproto.repo.uploadBlob":
		fmt.Fprint(w, `{"blob":{"$type":"blob","ref":{"$link":"bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"},"mimeType":"image/png","size":1}}`)
	default:
		http.Error(w, "not found", http.StatusNotFound)
	}
}

func openTestService(t *testing.T, net *fakeNetwork, dbPath string, cfg Config) (*Service, []*managedList) {
	t.Helper()
	ctx := t.Context()
	db, err := palustre.OpenSQLite(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := storage.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	readDB, err := palustre.OpenSQLiteReadOnly(ctx, dbPath, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { readDB.Close() })
	api := &palustre.Session{
		HTTP: net.srv.Client(),
		Config: palustre.Config{
			Identifier:    net.ownerDID,
			Password:      "pw",
			Slingshot:     net.srv.URL,
			WriteInterval: time.Nanosecond,
		},
		Client: &xrpc.Client{
			Host:   net.srv.URL,
			Client: net.srv.Client(),
			Auth:   &xrpc.AuthInfo{Did: net.ownerDID, AccessJwt: "access", RefreshJwt: "refresh"},
		},
	}
	writeTx := &atomic.Uint64{}
	svc := &Service{
		store:             store{DB: db, readDB: readDB, pacer: &palustre.WritePacer{}, writeTxCount: writeTx},
		api:               api,
		owner:             net.ownerDID,
		stream:            "wss://jetstream.example/subscribe",
		constellation:     net.srv.URL,
		appView:           net.srv.URL,
		http:              net.srv.Client(),
		followTargets:     map[string]bool{},
		pdsTargets:        map[string]bool{},
		wakeBackfill:      make(chan struct{}, 1),
		wakePDSScan:       make(chan struct{}, 1),
		pageBurst:         4,
		rescanInterval:    24 * time.Hour,
		pdsRescanInterval: time.Hour,
		pdsAuditInterval:  7 * 24 * time.Hour,
		streamFrames:      &atomic.Uint64{},
	}
	lists, err := svc.setupLists(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Mark list metadata validated so unit tests focus on membership & verification mechanics,
	// while still creating the lists via ensureMetadata on first publish.
	return svc, lists
}

func drainVerifyAndPublish(t *testing.T, svc *Service, lists []*managedList, pdses []string) {
	t.Helper()
	ctx := t.Context()
	// Drain follow verifications (owner scan + hints + scans).
	for i := 0; i < 200; i++ {
		if err := svc.verify(ctx, hintLane); errors.Is(err, sql.ErrNoRows) {
			break
		} else if err != nil {
			t.Fatalf("verify: %v", err)
		}
	}
	// Drain Capensis PDS checks.
	for i := 0; i < 200; i++ {
		if err := svc.verifyPDSCheck(ctx, pdses); errors.Is(err, sql.ErrNoRows) {
			break
		} else if err != nil {
			t.Fatalf("verifyPDSCheck: %v", err)
		}
	}
	// Drain publications.
	rr := 0
	for i := 0; i < 200; i++ {
		if !svc.publishStep(ctx, lists, &rr) {
			break
		}
	}
}

func jetstreamFollowFrame(seq int64, actor, op, rkey, subject string) []byte {
	payload := map[string]any{
		"$type":      "network.bsky.jetstream.subscribeEvents#commit",
		"seq":        seq,
		"time":       time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC).Add(time.Duration(seq) * time.Second).Format(time.RFC3339),
		"collection": palustre.FollowCollection,
		"did":        actor,
		"rkey":       rkey,
		"operation":  op,
	}
	if op != "delete" {
		payload["record"] = map[string]any{
			"$type":     palustre.FollowCollection,
			"subject":   subject,
			"createdAt": "2026-12-07T00:00:00Z",
		}
	}
	raw, _ := json.Marshal(map[string]any{
		"$type":   "message",
		"payload": payload,
	})
	return raw
}

func TestSharedFollowVerifierServesHelixAndTrifolium(t *testing.T) {
	const (
		owner = "did:example:owner"
		tX    = "did:example:targetx"
		tY    = "did:example:targety"
		alice = "did:example:alice"
		bob   = "did:example:bob"
	)
	net := newFakeNetwork(t, owner)
	dbPath := filepath.Join(t.TempDir(), "terrarium.sqlite")
	cfg := Config{
		Helix: []HelixTarget{{Actor: tX}, {Actor: tY}},
		Clusters: map[string]ClusterConfig{
			"overlap": {Accounts: []string{tX, tY}, Threshold: 2},
		},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)

	helixXURI := HelixListURI(owner, tX)
	helixYURI := HelixListURI(owner, tY)
	trifoliumURI := TrifoliumListURI(owner, "overlap")

	// Alice follows X and Y; Bob follows X and Y.
	net.setFollow(alice, "r1", tX)
	net.setFollow(alice, "r2", tY)
	net.setFollow(bob, "r1", tX)
	net.setFollow(bob, "r2", tY)

	// Insert hints as Constellation discovery would.
	for _, h := range [][3]string{
		{alice, "r1", tX},
		{alice, "r2", tY},
		{bob, "r1", tX},
		{bob, "r2", tY},
	} {
		if _, err := svc.ExecContext(t.Context(), "INSERT INTO hints(did,rkey,target) VALUES(?,?,?)", h[0], h[1], h[2]); err != nil {
			t.Fatal(err)
		}
	}

	drainVerifyAndPublish(t, svc, lists, nil)

	// Exactly 4 getRecord calls total (1 per follow fact) served ALL THREE lists!
	if got := net.getRecCalls.Load(); got != 4 {
		t.Fatalf("getRecord calls = %d, want 4 (1 per follow shared across Helix+Trifolium)", got)
	}
	if got := net.listRecCalls.Load(); got != 0 {
		t.Fatalf("actor listRecords calls = %d, want 0", got)
	}

	// Verify exact semantic differences:
	// - Helix(X): {alice, bob} (does NOT include tX itself!)
	// - Helix(Y): {alice, bob} (does NOT include tY itself!)
	// - Trifolium(overlap): {alice, bob, tX, tY} (includes targets!)
	if got := net.membersOf(helixXURI); !slices.Equal(got, []string{alice, bob}) {
		t.Fatalf("Helix(X) = %v, want [%s %s]", got, alice, bob)
	}
	if got := net.membersOf(helixYURI); !slices.Equal(got, []string{alice, bob}) {
		t.Fatalf("Helix(Y) = %v, want [%s %s]", got, alice, bob)
	}
	if got := net.membersOf(trifoliumURI); !slices.Equal(got, []string{alice, bob, tX, tY}) {
		t.Fatalf("Trifolium(overlap) = %v, want [%s %s %s %s]", got, alice, bob, tX, tY)
	}

	// Shared block check: Bob blocks targetX -> ONE row removes Bob from BOTH Helix(X) AND Trifolium(overlap),
	// while keeping Bob on Helix(Y).
	if _, err := svc.ExecContext(t.Context(), "INSERT INTO follower_blocks(target,actor) VALUES(?,?)", tX, bob); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, nil)
	if got := net.membersOf(helixXURI); !slices.Equal(got, []string{alice}) {
		t.Fatalf("Helix(X) after block = %v, want [%s]", got, alice)
	}
	if got := net.membersOf(helixYURI); !slices.Equal(got, []string{alice, bob}) {
		t.Fatalf("Helix(Y) after block = %v, want [%s %s]", got, alice, bob)
	}
	if got := net.membersOf(trifoliumURI); !slices.Equal(got, []string{alice, tX, tY}) {
		t.Fatalf("Trifolium(overlap) after block = %v, want [%s %s %s]", got, alice, tX, tY)
	}

	// Immediate delete invalidation: Alice unfollows X on Jetstream -> removes Alice from BOTH Helix(X) and Trifolium(overlap)!
	net.delFollow(alice, "r1")
	if err := svc.ingest(t.Context(), jetstreamFollowFrame(10, alice, "delete", "r1", "")); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, nil)
	if got := net.membersOf(helixXURI); len(got) != 0 {
		t.Fatalf("Helix(X) after unfollow = %v, want empty", got)
	}
	if got := net.membersOf(helixYURI); !slices.Equal(got, []string{alice, bob}) {
		t.Fatalf("Helix(Y) after unfollow = %v, want [%s %s]", got, alice, bob)
	}
	if got := net.membersOf(trifoliumURI); !slices.Equal(got, []string{tX, tY}) {
		t.Fatalf("Trifolium(overlap) after unfollow = %v, want [%s %s]", got, tX, tY)
	}
}

func TestOwnerFollowExcludesAcrossAllSubsystemsAndPrioritizesRemovals(t *testing.T) {
	const (
		owner   = "did:example:owner"
		tX      = "did:example:targetx"
		alice   = "did:example:pds-alice"
		charlie = "did:example:charlie"
	)
	net := newFakeNetwork(t, owner)
	net.pdsRepos[net.srv.URL] = []fakePDSRepo{{DID: alice, Active: true}}
	dbPath := filepath.Join(t.TempDir(), "terrarium.sqlite")
	cfg := Config{
		PDSes:    []CapensisTarget{{PDS: net.srv.URL}},
		Helix:    []HelixTarget{{Actor: tX}},
		Clusters: map[string]ClusterConfig{"c1": {Accounts: []string{tX}, Threshold: 1}},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)

	// Alice is on the PDS and follows tX.
	net.setFollow(alice, "r1", tX)
	if _, err := svc.scanPDSRoster(t.Context(), net.srv.URL, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := svc.ingest(t.Context(), jetstreamFollowFrame(1, alice, "create", "r1", tX)); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})

	capURI := CapensisListURI(owner, net.srv.URL)
	helURI := HelixListURI(owner, tX)
	triURI := TrifoliumListURI(owner, "c1")
	for _, uri := range []string{capURI, helURI, triURI} {
		if !slices.Contains(net.membersOf(uri), alice) {
			t.Fatalf("expected %s on %s before owner follow, got %v", alice, uri, net.membersOf(uri))
		}
	}

	// Queue a new addition (charlie follows tX) AND owner follows alice simultaneously.
	// Removals for alice MUST execute before charlie's additions across ALL lists,
	// and ownerWake must notify Cordata!
	wakeCh := svc.ownerWake.current()
	net.setFollow(charlie, "r1", tX)
	net.setFollow(owner, "of1", alice)
	if err := svc.ingest(t.Context(), jetstreamFollowFrame(2, charlie, "create", "r1", tX)); err != nil {
		t.Fatal(err)
	}
	if err := svc.ingest(t.Context(), jetstreamFollowFrame(3, owner, "create", "of1", alice)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wakeCh:
	default:
		t.Fatal("expected ownerWake to fire on owner follow event")
	}

	net.mu.Lock()
	net.writeOrder = nil
	net.mu.Unlock()

	drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})

	for _, uri := range []string{capURI, helURI, triURI} {
		if slices.Contains(net.membersOf(uri), alice) {
			t.Fatalf("owner-followed %s still present on %s", alice, uri)
		}
	}
	if !slices.Contains(net.membersOf(helURI), charlie) || !slices.Contains(net.membersOf(triURI), charlie) {
		t.Fatalf("expected %s added to Helix and Trifolium lists", charlie)
	}

	net.mu.Lock()
	order := slices.Clone(net.writeOrder)
	net.mu.Unlock()
	if len(order) < 5 {
		t.Fatalf("expected at least 5 writes (3 removals + 2 additions), got %v", order)
	}
	for i := 0; i < 3; i++ {
		if !strings.HasPrefix(order[i], "del:") {
			t.Fatalf("expected global removal priority before additions, got write order %v", order)
		}
	}
}

func TestIndependentPerListRetriesDoNotStallOtherLists(t *testing.T) {
	const (
		owner = "did:example:owner"
		tX    = "did:example:targetx"
		alice = "did:example:alice"
	)
	net := newFakeNetwork(t, owner)
	helURI := HelixListURI(owner, tX)
	triURI := TrifoliumListURI(owner, "c1")
	net.failList = helURI // Force writes to Helix list to fail!

	dbPath := filepath.Join(t.TempDir(), "terrarium.sqlite")
	cfg := Config{
		Helix:    []HelixTarget{{Actor: tX}},
		Clusters: map[string]ClusterConfig{"c1": {Accounts: []string{tX}, Threshold: 1}},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)

	net.setFollow(alice, "r1", tX)
	if err := svc.ingest(t.Context(), jetstreamFollowFrame(1, alice, "create", "r1", tX)); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, nil)

	// Trifolium list MUST succeed even though Helix list is failing!
	if !slices.Contains(net.membersOf(triURI), alice) {
		t.Fatalf("Trifolium list was stalled by Helix list failure: got %v", net.membersOf(triURI))
	}
	if slices.Contains(net.membersOf(helURI), alice) {
		t.Fatalf("failing Helix list unexpectedly contained %s", alice)
	}
}

func TestCapensisPDSRosterDiffZeroWorkAndFailedPageSafety(t *testing.T) {
	const owner = "did:example:owner"
	net := newFakeNetwork(t, owner)
	repos := make([]fakePDSRepo, 100)
	for i := range repos {
		repos[i] = fakePDSRepo{DID: fmt.Sprintf("did:example:pds-%03d", i), Active: true}
	}
	net.pdsRepos[net.srv.URL] = repos

	dbPath := filepath.Join(t.TempDir(), "terrarium.sqlite")
	cfg := Config{PDSes: []CapensisTarget{{PDS: net.srv.URL}}}
	svc, lists := openTestService(t, net, dbPath, cfg)

	t0 := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	queued1, err := svc.scanPDSRoster(t.Context(), net.srv.URL, t0)
	if err != nil {
		t.Fatalf("scan 1: %v", err)
	}
	if queued1 != 100 {
		t.Fatalf("scan 1 queued = %d, want 100", queued1)
	}
	drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})
	if got := len(net.membersOf(CapensisListURI(owner, net.srv.URL))); got != 100 {
		t.Fatalf("members after scan 1 = %d, want 100", got)
	}

	// Reopen DB (simulating restart) and scan the exact same unchanged PDS 1h later:
	// MUST queue 0 checks and perform 0 SQLite write transactions!
	svc2, lists2 := openTestService(t, net, dbPath, cfg)
	txBefore := svc2.writeTxCount.Load()
	queued2, err := svc2.scanPDSRoster(t.Context(), net.srv.URL, t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("scan 2: %v", err)
	}
	txAfter := svc2.writeTxCount.Load()
	if queued2 != 0 {
		t.Fatalf("unchanged second scan queued %d checks, want 0", queued2)
	}
	if txAfter != txBefore {
		t.Fatalf("unchanged second scan executed %d SQLite write tx, want 0", txAfter-txBefore)
	}

	// Fail page 2 on scan 3: missing accounts from page 2 MUST NOT be treated as departures!
	net.mu.Lock()
	net.failPDSPage = true
	net.mu.Unlock()
	if _, err := svc2.scanPDSRoster(t.Context(), net.srv.URL, t0.Add(2*time.Hour)); err == nil {
		t.Fatal("expected scan 3 to fail on page 2")
	}
	drainVerifyAndPublish(t, svc2, lists2, []string{net.srv.URL})
	if got := len(net.membersOf(CapensisListURI(owner, net.srv.URL))); got != 100 {
		t.Fatalf("failed page caused false departures: members = %d, want 100", got)
	}
}

func TestColdStartAuditWaitProtectsExistingMembers(t *testing.T) {
	const (
		owner = "did:example:owner"
		tX    = "did:example:targetx"
		alice = "did:example:alice"
	)
	net := newFakeNetwork(t, owner)
	helURI := HelixListURI(owner, tX)
	net.lists[helURI] = fakeListRecord{Name: palustre.ListTitle(helURI), Description: helixDescription("@targetx.example")}
	net.listItems[helURI] = map[string]string{"existing-key": alice}
	net.setFollow(alice, "f1", tX)

	dbPath := filepath.Join(t.TempDir(), "fresh.sqlite")
	cfg := Config{Helix: []HelixTarget{{Actor: tX}}}
	svc, lists := openTestService(t, net, dbPath, cfg)

	// Audit existing remote list items on a brand-new empty DB.
	if err := svc.auditMembers(t.Context(), lists); err != nil {
		t.Fatalf("auditMembers: %v", err)
	}
	// Publish BEFORE verification runs: audit_wait MUST prevent deleting alice!
	rr := 0
	for range 5 {
		svc.publishStep(t.Context(), lists, &rr)
	}
	if net.writeOps.Load() != 0 {
		t.Fatalf("cold-start audit prematurely wrote %d ops before verification", net.writeOps.Load())
	}

	// Now run verification + publish: alice is confirmed eligible and kept with ZERO listitem writes!
	drainVerifyAndPublish(t, svc, lists, nil)
	if net.writeOps.Load() != 0 {
		t.Fatalf("cold-start migration caused %d unnecessary listitem writes for already-eligible member", net.writeOps.Load())
	}
	if got := net.membersOf(helURI); !slices.Equal(got, []string{alice}) {
		t.Fatalf("Helix list = %v, want [%s]", got, alice)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestScanPDSesLoopRemainsLiveWhileSleeping(t *testing.T) {
	health, err := palustre.StartHealth("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer health.Close()
	health.Ready()

	dbPath := filepath.Join(t.TempDir(), "pds.sqlite")
	db, err := palustre.OpenSQLite(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := storage.Migrate(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	readDB, err := palustre.OpenSQLiteReadOnly(t.Context(), dbPath, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()

	var scans atomic.Int32
	svc := &Service{
		store: store{DB: db, readDB: readDB, pacer: &palustre.WritePacer{}},
		http: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				scans.Add(1)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"repos":[]}`)),
				}, nil
			}),
		},
		wakePDSScan:       make(chan struct{}, 1),
		pdsRescanInterval: time.Hour,
		pdsAuditInterval:  24 * time.Hour,
	}

	synctest.Test(t, func(t *testing.T) {
		svc.wakePDSScan = make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(t.Context())
		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			workerCtx, done := health.Worker(ctx)
			defer done()
			svc.scanPDSesLoop(workerCtx, []string{"https://pds.example"})
		}()

		synctest.Wait()
		if scans.Load() != 1 {
			t.Fatalf("expected 1 initial PDS scan, got %d", scans.Load())
		}

		// Sleep past the 5-minute workerGrace while scanPDSesLoop waits for the next hourly scan.
		time.Sleep(15 * time.Minute)
		rec := httptest.NewRecorder()
		health.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("/livez while scanPDSesLoop sleeps = %d (%q), want 200", rec.Code, strings.TrimSpace(rec.Body.String()))
		}

		cancel()
		synctest.Wait()
		<-doneCh
	})
}

func TestCapensisAndUnresolvableHelixListAdoption(t *testing.T) {
	const (
		owner = "did:example:owner"
		gone  = "did:plc:2e5clfdjvfnnb6v4wookvubb"
	)
	net := newFakeNetwork(t, owner)
	net.unresolvable[gone] = true

	// Existing Capensis list created by standalone Capensis ("Users on <hostname>").
	capURI := CapensisListURI(owner, net.srv.URL)
	net.lists[capURI] = fakeListRecord{
		Name:        palustre.ListTitle(capURI),
		Description: capensisDescription(net.srv.URL),
	}

	// Existing Helix list whose watched DID no longer resolves on Slingshot.
	helURI := HelixListURI(owner, gone)
	net.lists[helURI] = fakeListRecord{
		Name:        palustre.ListTitle(helURI),
		Description: "Followers of @zooey.northsky.social",
	}

	// Unrelated user list at an explicit URI must still be rejected.
	unrelatedURI := "at://" + owner + "/" + palustre.ListCollection + "/unrelated123"
	net.lists[unrelatedURI] = fakeListRecord{
		Name:        palustre.ListTitle(unrelatedURI),
		Description: "Personal curated notes",
	}

	dbPath := filepath.Join(t.TempDir(), "adopt.sqlite")
	cfg := Config{
		PDSes: []CapensisTarget{{PDS: net.srv.URL}},
		Helix: []HelixTarget{{Actor: gone}},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)

	for _, l := range lists {
		if err := l.ensureMetadata(t.Context()); err != nil {
			t.Fatalf("ensureMetadata(%s): %v", l.id, err)
		}
		if !l.listValidated {
			t.Fatalf("list %s was not validated", l.id)
		}
	}

	// Verify an unrelated list with matching generated title but non-Helix description is still rejected.
	unrelated := &managedList{
		svc:         svc,
		id:          "helix:did:plc:other",
		kind:        kindHelix,
		listURI:     unrelatedURI,
		targetActor: "did:plc:other",
	}
	net.unresolvable["did:plc:other"] = true
	if err := unrelated.ensureMetadata(t.Context()); !errors.Is(err, palustre.ErrUnrelatedList) {
		t.Fatalf("unrelated list error = %v, want ErrUnrelatedList", err)
	}
}

func TestSplitPublishQueriesEdgeCases(t *testing.T) {
	const (
		owner = "did:example:owner"
		tA    = "did:example:targeta"
		tB    = "did:example:targetb"
		alice = "did:example:alice"
		bob   = "did:example:bob"
		carol = "did:example:carol"
	)
	net := newFakeNetwork(t, owner)
	dbPath := filepath.Join(t.TempDir(), "queries.sqlite")
	cfg := Config{
		Clusters: map[string]ClusterConfig{
			"default": {Threshold: 2, Accounts: []string{tA, tB}},
		},
		Helix: []HelixTarget{{Actor: tA}},
		PDSes: []CapensisTarget{{PDS: net.srv.URL}},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)

	var trifList, helList, capList *managedList
	for _, l := range lists {
		switch l.kind {
		case kindTrifolium:
			trifList = l
		case kindHelix:
			helList = l
		case kindCapensis:
			capList = l
		}
	}

	// Seed state directly:
	// - alice follows tA & tB (eligible for trifolium + helix)
	// - bob is published on trifolium & capensis, not eligible anywhere, but guarded by audit_wait + active scan/pds_check
	// - carol is published on capensis & helix, NOT eligible, NOT in audit_wait -> must be selected for removal
	// - owner scan is pending -> additions must be blocked, removals must still proceed!
	for _, stmt := range []struct {
		query string
		args  []any
	}{
		{"INSERT INTO edges VALUES(?, 'r1', ?), (?, 'r2', ?)", []any{alice, tA, alice, tB}},
		{"INSERT INTO pds_members VALUES(?, ?)", []any{net.srv.URL, alice}},
		{"INSERT INTO published VALUES(?, ?), (?, ?), (?, ?), (?, ?)", []any{trifList.id, bob, capList.id, bob, capList.id, carol, helList.id, carol}},
		{"INSERT INTO audit_wait VALUES(?, ?), (?, ?)", []any{trifList.id, bob, capList.id, bob}},
		{"INSERT INTO scans(did) VALUES(?), (?)", []any{owner, bob}},
		{"INSERT INTO pds_checks(did) VALUES(?)", []any{bob}},
	} {
		if _, err := svc.ExecContext(t.Context(), stmt.query, stmt.args...); err != nil {
			t.Fatal(err)
		}
	}

	// Removals: carol must be due on capList and helList; bob must be blocked by audit_wait on trifList and capList.
	if did, err := capList.nextDueChange(t.Context(), false); err != nil || did != carol {
		t.Fatalf("capList remove = (%q, %v), want (%q, nil)", did, err, carol)
	}
	if did, err := helList.nextDueChange(t.Context(), false); err != nil || did != carol {
		t.Fatalf("helList remove = (%q, %v), want (%q, nil)", did, err, carol)
	}
	if did, err := trifList.nextDueChange(t.Context(), false); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("trifList remove while bob in audit_wait = (%q, %v), want ErrNoRows", did, err)
	}

	// Additions must be blocked while owner scan is pending.
	for _, l := range []*managedList{trifList, helList, capList} {
		if did, err := l.nextDueChange(t.Context(), true); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("%s add while owner scanning = (%q, %v), want ErrNoRows", l.id, did, err)
		}
	}

	// Clear owner scan: additions must now select eligible accounts (targets first for trifolium, alice for helix & capensis).
	if _, err := svc.ExecContext(t.Context(), "DELETE FROM scans WHERE did=?", owner); err != nil {
		t.Fatal(err)
	}
	if did, err := trifList.nextDueChange(t.Context(), true); err != nil || did != tA {
		t.Fatalf("trifList add = (%q, %v), want target %q first", did, err, tA)
	}
	if did, err := helList.nextDueChange(t.Context(), true); err != nil || did != alice {
		t.Fatalf("helList add = (%q, %v), want (%q, nil)", did, err, alice)
	}
	if did, err := capList.nextDueChange(t.Context(), true); err != nil || did != alice {
		t.Fatalf("capList add = (%q, %v), want (%q, nil)", did, err, alice)
	}

	// Owner following alice must make alice ineligible on all lists (no addition due).
	if _, err := svc.ExecContext(t.Context(), "INSERT INTO edges VALUES(?, 'of1', ?)", owner, alice); err != nil {
		t.Fatal(err)
	}
	if did, err := helList.nextDueChange(t.Context(), true); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("helList add for owner-followed alice = (%q, %v), want ErrNoRows", did, err)
	}
	if did, err := capList.nextDueChange(t.Context(), true); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("capList add for owner-followed alice = (%q, %v), want ErrNoRows", did, err)
	}
}
