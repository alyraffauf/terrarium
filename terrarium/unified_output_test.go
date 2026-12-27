package terrarium

import (
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/alyraffauf/terrarium/terrarium/storage"
	"github.com/pressly/goose/v3"
)

func TestMigrateV2ToV3UnifiedOutput(t *testing.T) {
	ctx := t.Context()
	db, err := palustre.OpenSQLite(ctx, filepath.Join(t.TempDir(), "upgrade_v3.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	provider, err := goose.NewProvider(goose.DialectSQLite3, db, storage.Migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 2); err != nil {
		t.Fatalf("migrate to v2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO edges(actor,rkey,target) VALUES('did:example:alice','r1','did:example:t1')`); err != nil {
		t.Fatal(err)
	}
	if err := storage.Migrate(ctx, db); err != nil {
		t.Fatalf("upgrade v2 -> v3: %v", err)
	}
	for _, table := range []string{"cluster_rules", "post_members", "post_scan_state", "post_uncertain"} {
		var exists bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?)`, table).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if !exists {
			t.Fatalf("expected table %q after v3 migration", table)
		}
	}
	var edgesCount int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM edges`).Scan(&edgesCount); err != nil {
		t.Fatal(err)
	}
	if edgesCount != 1 {
		t.Fatalf("edges count after v3 upgrade = %d, want 1", edgesCount)
	}
}

func TestUnifiedOutputUnionsDistinctClustersAndPostsWithAuditability(t *testing.T) {
	ctx := t.Context()
	const (
		owner = "did:example:owner"
		tA1   = "did:example:ta1"
		tA2   = "did:example:ta2"
		tB1   = "did:example:tb1"
		alice = "did:example:alice"
		bob   = "did:example:bob"
		carol = "did:example:carol"
		post1 = "at://did:example:author/app.bsky.feed.post/3n5post1"
	)

	net := newFakeNetwork(t, owner)
	outURI := "at://" + owner + "/app.bsky.graph.list/255rssuvqxgdi"
	net.lists[outURI] = fakeListRecord{Name: palustre.ListTitle(outURI), Description: "Users who liked or reposted watched posts."}

	dbPath := filepath.Join(t.TempDir(), "unified_out.sqlite")
	cfg := Config{
		OutputList: outURI,
		PDSes:      []CapensisTarget{{PDS: net.srv.URL}},
		Clusters: map[string]ClusterConfig{
			"alpha": {Accounts: []string{tA1, tA2}, Threshold: 2},
			"beta":  {Accounts: []string{tB1}, Threshold: 1},
		},
		PostLists: map[string]PostListConfig{
			"reactions": {Posts: []string{post1}},
		},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)
	if len(lists) != 1 || lists[0].kind != kindUnified || lists[0].listURI != outURI {
		t.Fatalf("expected single unified managedList at %s, got %+v", outURI, lists)
	}

	// alice qualifies via BOTH alpha (tA1+tA2) and beta (tB1) AND post1.
	// bob only follows tA1 (below alpha threshold=2).
	net.setFollow(alice, "r1", tA1)
	net.setFollow(alice, "r2", tA2)
	net.setFollow(alice, "r3", tB1)
	net.setFollow(bob, "r1", tA1)
	if err := svc.ingest(ctx, jetstreamFollowFrame(1, alice, "create", "r1", tA1)); err != nil {
		t.Fatal(err)
	}
	if err := svc.ingest(ctx, jetstreamFollowFrame(2, alice, "create", "r2", tA2)); err != nil {
		t.Fatal(err)
	}
	if err := svc.ingest(ctx, jetstreamFollowFrame(3, alice, "create", "r3", tB1)); err != nil {
		t.Fatal(err)
	}
	if err := svc.ingest(ctx, jetstreamFollowFrame(4, bob, "create", "r1", tA1)); err != nil {
		t.Fatal(err)
	}
	if err := svc.syncPostMembers(ctx, post1, map[string]bool{alice: true, carol: true}, nil, true); err != nil {
		t.Fatal(err)
	}

	drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})

	// All matching accounts appear ONCE on outURI; bob (below threshold) is excluded.
	want := []string{alice, carol, tA1, tA2, tB1}
	slices.Sort(want)
	if got := net.membersOf(outURI); !slices.Equal(got, want) {
		t.Fatalf("unified list members = %v, want %v", got, want)
	}

	// Auditability: explainAccount shows exact distinct clusters, targets, and posts for alice & bob.
	api := analyticsAPI{service: svc, reader: svc.reader()}
	aliceExp, err := api.explainAccount(ctx, alice)
	if err != nil {
		t.Fatal(err)
	}
	if aliceExp.OutputList != outURI || !slices.Equal(aliceExp.PublishedIn, []string{unifiedListID}) {
		t.Fatalf("unexpected alice explanation header: %+v", aliceExp)
	}
	if len(aliceExp.Clusters) != 2 || !aliceExp.Clusters[0].Eligible || !aliceExp.Clusters[1].Eligible {
		t.Fatalf("expected alice eligible in both alpha and beta, got %+v", aliceExp.Clusters)
	}
	if !slices.Equal(aliceExp.Posts, []string{post1}) {
		t.Fatalf("expected alice matched post1, got %+v", aliceExp.Posts)
	}
	bobExp, err := api.explainAccount(ctx, bob)
	if err != nil {
		t.Fatal(err)
	}
	if len(bobExp.Clusters) != 1 || bobExp.Clusters[0].Cluster != "alpha" || bobExp.Clusters[0].Eligible {
		t.Fatalf("expected bob tracked in alpha with eligible=false, got %+v", bobExp.Clusters)
	}
	// Analytics clusters remain distinct for the dashboard.
	if len(svc.analyticsClusters) != 2 {
		t.Fatalf("expected 2 distinct analyticsClusters, got %d", len(svc.analyticsClusters))
	}

	// Removing alice from alpha leaves her eligible via beta + post1 (must stay published).
	net.delFollow(alice, "r1")
	if err := svc.ingest(ctx, jetstreamFollowFrame(5, alice, "delete", "r1", "")); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})
	if !slices.Contains(net.membersOf(outURI), alice) {
		t.Fatalf("alice was prematurely removed while still matching beta and post1")
	}

	// Removing alice from beta and post1 drops her from the unified list.
	net.delFollow(alice, "r3")
	if err := svc.ingest(ctx, jetstreamFollowFrame(6, alice, "delete", "r3", "")); err != nil {
		t.Fatal(err)
	}
	if err := svc.syncPostMembers(ctx, post1, map[string]bool{carol: true}, nil, true); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})
	if slices.Contains(net.membersOf(outURI), alice) {
		t.Fatalf("alice remained on unified list after leaving all rules")
	}
	if !slices.Contains(net.membersOf(outURI), carol) {
		t.Fatalf("carol disappeared unexpectedly")
	}

	// Owner follow immediately removes carol even if a post scan is incomplete.
	if _, err := svc.ExecContext(ctx, "UPDATE post_scan_state SET complete=0 WHERE post_uri=?", post1); err != nil {
		t.Fatal(err)
	}
	net.setFollow(owner, "own1", carol)
	if err := svc.ingest(ctx, jetstreamFollowFrame(7, owner, "create", "own1", carol)); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})
	if slices.Contains(net.membersOf(outURI), carol) {
		t.Fatalf("owner-followed carol was not removed immediately during incomplete post scan")
	}
}

func TestUnifiedOutputAdoptionPreservesExistingMembersUntilPostScansComplete(t *testing.T) {
	ctx := t.Context()
	const (
		owner        = "did:example:owner"
		tA           = "did:example:ta"
		postOnlyUser = "did:example:postonly"
		trifUser     = "did:example:trif"
		newTrifUser  = "did:example:newtrif"
		staleUser    = "did:example:stale"
		post1        = "at://did:example:author/app.bsky.feed.post/3n5adopt"
	)

	net := newFakeNetwork(t, owner)
	outURI := "at://" + owner + "/app.bsky.graph.list/255rssuvqxgdi"
	net.lists[outURI] = fakeListRecord{Name: palustre.ListTitle(outURI), Description: "Users who liked or reposted watched posts."}
	net.listItems[outURI] = map[string]string{
		"k1": postOnlyUser,
		"k2": trifUser,
		"k3": staleUser,
	}
	net.setFollow(trifUser, "f1", tA)
	net.setFollow(newTrifUser, "f1", tA)

	dbPath := filepath.Join(t.TempDir(), "adopt.sqlite")
	cfg := Config{
		OutputList: outURI,
		Clusters:   map[string]ClusterConfig{"alpha": {Accounts: []string{tA}, Threshold: 1}},
		PostLists:  map[string]PostListConfig{"reactions": {Posts: []string{post1}}},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)

	// Seed pre-existing follow graph (like migrating from an existing Terrarium DB).
	if _, err := svc.ExecContext(ctx, "INSERT INTO edges VALUES(?, 'f1', ?), (?, 'f1', ?)", trifUser, tA, newTrifUser, tA); err != nil {
		t.Fatal(err)
	}

	// Audit existing remote list BEFORE Cordata finishes scanning post1.
	if err := svc.auditMembers(ctx, lists); err != nil {
		t.Fatalf("auditMembers: %v", err)
	}
	var scansBefore int
	if err := svc.QueryRowContext(ctx, "SELECT count(*) FROM scans WHERE did<>?", owner).Scan(&scansBefore); err != nil {
		t.Fatal(err)
	}
	if scansBefore != 0 {
		t.Fatalf("auditMembers eagerly queued %d scans before initial post scan completed", scansBefore)
	}

	// Publish BEFORE post1 finishes scanning: newTrifUser + tA should be added,
	// while postOnlyUser and staleUser MUST NOT be removed yet.
	rr := 0
	lastRetry := time.Now().Unix()
	for range 10 {
		didWork, _ := svc.publishDirtyStep(ctx, lists, &rr, &lastRetry)
		if !didWork {
			break
		}
	}
	got := net.membersOf(outURI)
	for _, mustKeep := range []string{postOnlyUser, trifUser, newTrifUser, staleUser, tA} {
		if !slices.Contains(got, mustKeep) {
			t.Fatalf("missing %s before post scan completed; members=%v", mustKeep, got)
		}
	}
	// Only newTrifUser and tA should have caused listitem writes (NOT re-writing existing members!).
	if ops := net.writeOps.Load(); ops != 2 {
		t.Fatalf("writeOps during adoption = %d, want 2 (only newTrifUser and tA)", ops)
	}

	// Now Cordata completes post1 confirming postOnlyUser (not staleUser).
	if err := svc.syncPostMembers(ctx, post1, map[string]bool{postOnlyUser: true}, nil, true); err != nil {
		t.Fatal(err)
	}
	// postOnlyUser and trifUser must NOT be queued in scans; ONLY staleUser should be verified.
	var scanDIDs []string
	rows, err := svc.QueryContext(ctx, "SELECT did FROM scans WHERE did<>? ORDER BY did", owner)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			t.Fatal(err)
		}
		scanDIDs = append(scanDIDs, d)
	}
	rows.Close()
	if !slices.Equal(scanDIDs, []string{staleUser}) {
		t.Fatalf("queued scans after post completion = %v, want [%s]", scanDIDs, staleUser)
	}

	// Drain verification + publish: staleUser is verified empty and removed; postOnlyUser stays untouched.
	drainVerifyAndPublish(t, svc, lists, nil)
	want := []string{newTrifUser, postOnlyUser, tA, trifUser}
	if got := net.membersOf(outURI); !slices.Equal(got, want) {
		t.Fatalf("final unified members = %v, want %v", got, want)
	}
}

func TestUnifiedOutputPartialPostScanAndUncertainGuard(t *testing.T) {
	ctx := t.Context()
	const (
		owner = "did:example:owner"
		carol = "did:example:carol"
		dave  = "did:example:dave"
		post1 = "at://did:example:author/app.bsky.feed.post/3n5partial"
	)
	net := newFakeNetwork(t, owner)
	outURI := "at://" + owner + "/app.bsky.graph.list/255rssuvqxgdi"
	net.lists[outURI] = fakeListRecord{Name: palustre.ListTitle(outURI), Description: unifiedListDescription}

	svc, lists := openTestService(t, net, filepath.Join(t.TempDir(), "partial.sqlite"), Config{
		OutputList: outURI,
		Posts:      []string{post1},
	})

	// Initial clean scan adds carol.
	if err := svc.syncPostMembers(ctx, post1, map[string]bool{carol: true}, nil, true); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, nil)
	if got := net.membersOf(outURI); !slices.Equal(got, []string{carol}) {
		t.Fatalf("members after initial scan = %v, want [%s]", got, carol)
	}

	// Partial failure (complete=false) omits carol but adds dave: carol MUST stay, dave MUST be added.
	if err := svc.syncPostMembers(ctx, post1, map[string]bool{dave: true}, nil, false); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, nil)
	if got := net.membersOf(outURI); !slices.Equal(got, []string{carol, dave}) {
		t.Fatalf("members after partial scan = %v, want [%s %s]", got, carol, dave)
	}

	// Clean scan with carol uncertain: carol MUST stay protected by post_uncertain.
	if err := svc.syncPostMembers(ctx, post1, map[string]bool{dave: true}, map[string]bool{carol: true}, true); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, nil)
	if got := net.membersOf(outURI); !slices.Equal(got, []string{carol, dave}) {
		t.Fatalf("members with uncertain carol = %v, want [%s %s]", got, carol, dave)
	}

	// Clean scan confirming carol gone removes carol.
	if err := svc.syncPostMembers(ctx, post1, map[string]bool{dave: true}, nil, true); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, svc, lists, nil)
	if got := net.membersOf(outURI); !slices.Equal(got, []string{dave}) {
		t.Fatalf("members after confirmed removal = %v, want [%s]", got, dave)
	}
}

func FuzzUnifiedOutputModel(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11})
	f.Add([]byte{2, 6, 7, 3, 1, 8, 9, 4, 5, 0})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) == 0 || len(ops) > 36 {
			return
		}
		const (
			owner = "did:example:owner"
			tA1   = "did:example:ta1"
			tA2   = "did:example:ta2"
			tB1   = "did:example:tb1"
			post1 = "at://did:example:author/app.bsky.feed.post/3n5fuzz"
		)
		actors := []string{"did:example:pds-a", "did:example:pds-b", "did:example:pds-c", tA1, tB1}
		targets := []string{tA1, tA2, tB1}
		outURI := "at://" + owner + "/app.bsky.graph.list/255rssuvqxgdi"

		net := newFakeNetwork(t, owner)
		net.lists[outURI] = fakeListRecord{Name: palustre.ListTitle(outURI), Description: unifiedListDescription}
		dbPath := filepath.Join(t.TempDir(), "fuzz_unified.sqlite")
		cfg := Config{
			OutputList: outURI,
			PDSes:      []CapensisTarget{{PDS: net.srv.URL}},
			Clusters: map[string]ClusterConfig{
				"alpha": {Accounts: []string{tA1, tA2}, Threshold: 2},
				"beta":  {Accounts: []string{tB1}, Threshold: 1},
			},
			Posts: []string{post1},
		}
		svc, lists := openTestService(t, net, dbPath, cfg)

		refFollows := map[string]map[string]bool{}
		refOwnerFollows := map[string]bool{}
		refBlocks := map[[2]string]bool{}
		refPDS := map[string]bool{}
		refPost := map[string]bool{}
		for _, a := range actors {
			refFollows[a] = map[string]bool{}
		}

		var seq int64
		now := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)

		syncPDSRepos := func() {
			var repos []fakePDSRepo
			for _, a := range actors {
				if refPDS[a] {
					repos = append(repos, fakePDSRepo{DID: a, Active: true})
				}
			}
			net.mu.Lock()
			net.pdsRepos[net.srv.URL] = repos
			net.mu.Unlock()
		}

		for _, b := range ops {
			action := b % 10
			actorIdx := int(b/10) % len(actors)
			targetIdx := int(b/50) % len(targets)
			actor := actors[actorIdx]
			target := targets[targetIdx]
			rkey := []string{"rka1", "rka2", "rkb1"}[targetIdx]
			ownerKey := []string{"own0", "own1", "own2", "own3", "own4"}[actorIdx]

			switch action {
			case 0: // Follow target
				seq++
				refFollows[actor][target] = true
				net.setFollow(actor, rkey, target)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, actor, "create", rkey, target)); err != nil {
					t.Fatal(err)
				}
			case 1: // Unfollow target
				seq++
				delete(refFollows[actor], target)
				net.delFollow(actor, rkey)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, actor, "delete", rkey, "")); err != nil {
					t.Fatal(err)
				}
			case 2: // Owner follow
				seq++
				refOwnerFollows[actor] = true
				net.setFollow(owner, ownerKey, actor)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, owner, "create", ownerKey, actor)); err != nil {
					t.Fatal(err)
				}
			case 3: // Owner unfollow
				seq++
				delete(refOwnerFollows, actor)
				net.delFollow(owner, ownerKey)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, owner, "delete", ownerKey, "")); err != nil {
					t.Fatal(err)
				}
			case 4: // Block target
				refBlocks[[2]string{target, actor}] = true
				if _, err := svc.ExecContext(t.Context(), "INSERT OR IGNORE INTO follower_blocks(target,actor) VALUES(?,?)", target, actor); err != nil {
					t.Fatal(err)
				}
			case 5: // Unblock target
				delete(refBlocks, [2]string{target, actor})
				if _, err := svc.ExecContext(t.Context(), "DELETE FROM follower_blocks WHERE target=? AND actor=?", target, actor); err != nil {
					t.Fatal(err)
				}
			case 6: // Toggle Capensis PDS membership
				refPDS[actor] = !refPDS[actor]
				syncPDSRepos()
				now = now.Add(time.Hour)
				if _, err := svc.scanPDSRoster(t.Context(), net.srv.URL, now); err != nil {
					t.Fatal(err)
				}
			case 7: // Toggle Cordata post reaction (complete scan)
				refPost[actor] = !refPost[actor]
				if err := svc.syncPostMembers(t.Context(), post1, refPost, nil, true); err != nil {
					t.Fatal(err)
				}
			case 8: // Partial Cordata scan (must not drop existing)
				if err := svc.syncPostMembers(t.Context(), post1, map[string]bool{}, nil, false); err != nil {
					t.Fatal(err)
				}
			case 9: // Restart (reopen DB + auditMembers)
				if err := svc.syncPostMembers(t.Context(), post1, refPost, nil, true); err != nil {
					t.Fatal(err)
				}
				drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})
				svc, lists = openTestService(t, net, dbPath, cfg)
				if err := svc.auditMembers(t.Context(), lists); err != nil {
					t.Fatal(err)
				}
			}
		}

		// Final complete post scan + full drain.
		if err := svc.syncPostMembers(t.Context(), post1, refPost, nil, true); err != nil {
			t.Fatal(err)
		}
		drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})

		// Compute expected union membership from independent reference model.
		allCandidates := append(slices.Clone(actors), tA2)
		var expected []string
		for _, a := range allCandidates {
			if a == owner || refOwnerFollows[a] {
				continue
			}
			alphaCount := 0
			for _, tgt := range []string{tA1, tA2} {
				if refFollows[a][tgt] && !refBlocks[[2]string{tgt, a}] {
					alphaCount++
				}
			}
			betaQual := refFollows[a][tB1] && !refBlocks[[2]string{tB1, a}]
			eligible := a == tA1 || a == tA2 || a == tB1 || alphaCount >= 2 || betaQual || refPDS[a] || refPost[a]
			if eligible {
				expected = append(expected, a)
			}
		}
		slices.Sort(expected)

		if got := net.membersOf(outURI); !slices.Equal(got, expected) {
			t.Fatalf("unified output mismatch:\ngot:  %v\nwant: %v", got, expected)
		}
		// Ensure drain left no pending work.
		if err := svc.verify(t.Context(), freshLane); !errors.Is(err, sql.ErrNoRows) && err != nil {
			t.Fatalf("unexpected verify err: %v", err)
		}
	})
}
