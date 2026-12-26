package terrarium

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/alyraffauf/terrarium/terrarium/storage"
	"github.com/pressly/goose/v3"
)

func TestMigrateV1ToV2PublishIndexes(t *testing.T) {
	ctx := t.Context()
	db, err := palustre.OpenSQLite(ctx, filepath.Join(t.TempDir(), "upgrade.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	provider, err := goose.NewProvider(goose.DialectSQLite3, db, storage.Migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 1); err != nil {
		t.Fatalf("migrate to v1: %v", err)
	}

	if _, err := db.ExecContext(ctx, `
INSERT INTO edges(actor, rkey, target) VALUES ('did:example:alice', 'r1', 'did:example:target1');
INSERT INTO retries(cluster, did, due, attempts) VALUES ('default', 'did:example:alice', 1700000000, 1);
`); err != nil {
		t.Fatalf("seed v1 rows: %v", err)
	}

	if err := storage.Migrate(ctx, db); err != nil {
		t.Fatalf("upgrade v1 -> v2: %v", err)
	}

	for _, name := range []string{"edges_by_actor_target", "retries_by_due"} {
		var exists bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name=?)`, name).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if !exists {
			t.Fatalf("expected index %q after v2 migration", name)
		}
	}

	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM edges WHERE actor='did:example:alice' AND target='did:example:target1'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("edges count after upgrade = %d, want 1", count)
	}

	rows, err := db.QueryContext(ctx, `EXPLAIN QUERY PLAN SELECT count(DISTINCT e.target) FROM qualifying_follows e JOIN cluster_targets t USING(target) WHERE t.cluster='default' AND e.actor='did:example:alice'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(detail)
		plan.WriteByte('\n')
	}
	if !strings.Contains(plan.String(), "edges_by_actor_target") {
		t.Fatalf("expected query plan to use edges_by_actor_target, got:\n%s", plan.String())
	}
}

func TestPublishDirtyTrackingIsolatesClustersAndSkipsNoOps(t *testing.T) {
	ctx := t.Context()
	const (
		owner    = "did:example:owner"
		tAlpha   = "did:example:talpha"
		tBeta    = "did:example:tbeta"
		alice    = "did:example:alice"
		stranger = "did:example:stranger"
	)

	net := newFakeNetwork(t, owner)
	dbPath := filepath.Join(t.TempDir(), "dirty.sqlite")
	cfg := Config{
		PDSes: []CapensisTarget{{PDS: net.srv.URL}},
		Clusters: map[string]ClusterConfig{
			"alpha": {Accounts: []string{tAlpha}, Threshold: 1},
			"beta":  {Accounts: []string{tBeta}, Threshold: 1},
		},
	}
	svc, lists := openTestService(t, net, dbPath, cfg)
	capID := capensisListID(net.srv.URL)

	// Drain initial setup (all lists start dirty on startup).
	rr := 0
	lastRetry := time.Now().Unix()
	for range 20 {
		didWork, hadErr := svc.publishDirtyStep(ctx, lists, &rr, &lastRetry)
		if hadErr {
			t.Fatalf("initial publishDirtyStep returned unexpected error")
		}
		if !didWork {
			break
		}
	}
	if got := svc.publish.dirtySnapshot(); len(got) != 0 {
		t.Fatalf("expected all lists clean after drain, got %v", got)
	}

	// Unrelated Jetstream follow & unfollow must not dirty any list.
	if err := svc.ingest(ctx, jetstreamFollowFrame(1, stranger, "create", "rk0", "did:example:other")); err != nil {
		t.Fatal(err)
	}
	if err := svc.ingest(ctx, jetstreamFollowFrame(2, stranger, "delete", "rk0", "")); err != nil {
		t.Fatal(err)
	}
	if got := svc.publish.dirtySnapshot(); len(got) != 0 {
		t.Fatalf("unrelated Jetstream events dirtied lists: %v", got)
	}

	// Follow for tAlpha must dirty ONLY "alpha".
	net.setFollow(alice, "rka", tAlpha)
	if err := svc.ingest(ctx, jetstreamFollowFrame(3, alice, "create", "rka", tAlpha)); err != nil {
		t.Fatal(err)
	}
	dirty := svc.publish.dirtySnapshot()
	if len(dirty) != 1 || dirty["alpha"] == 0 {
		t.Fatalf("expected only alpha dirty after tAlpha follow, got %v", dirty)
	}
	// Drain alpha publish -> alice added to alpha and alpha becomes clean again.
	for range 10 {
		didWork, _ := svc.publishDirtyStep(ctx, lists, &rr, &lastRetry)
		if !didWork {
			break
		}
	}
	if got := svc.publish.dirtySnapshot(); len(got) != 0 {
		t.Fatalf("expected clean after publishing alpha, got %v", got)
	}
	if got := net.membersOf(TrifoliumListURI(owner, "alpha")); !slices.Contains(got, alice) {
		t.Fatalf("alpha members = %v, want %s included", got, alice)
	}

	// Re-verifying an already-existing hint must NOT dirty any list.
	if _, err := svc.ExecContext(ctx, "INSERT INTO hints(did,rkey,target) VALUES(?,?,?)", alice, "rka", tAlpha); err != nil {
		t.Fatal(err)
	}
	if err := svc.verify(ctx, hintLane); err != nil {
		t.Fatalf("verify hint: %v", err)
	}
	if got := svc.publish.dirtySnapshot(); len(got) != 0 {
		t.Fatalf("no-op hint re-verification dirtied lists: %v", got)
	}

	// Full rescan of alice with identical follows must NOT dirty any list.
	if _, err := svc.ExecContext(ctx, "INSERT INTO scans(did) VALUES(?)", alice); err != nil {
		t.Fatal(err)
	}
	if err := svc.verify(ctx, freshLane); err != nil {
		t.Fatalf("verify scan: %v", err)
	}
	if got := svc.publish.dirtySnapshot(); len(got) != 0 {
		t.Fatalf("unchanged follow inventory rescan dirtied lists: %v", got)
	}

	// Deleting follow during rescan must dirty ONLY "alpha".
	net.delFollow(alice, "rka")
	if _, err := svc.ExecContext(ctx, "INSERT INTO scans(did) VALUES(?)", alice); err != nil {
		t.Fatal(err)
	}
	if err := svc.verify(ctx, freshLane); err != nil {
		t.Fatalf("verify scan after unfollow: %v", err)
	}
	dirty = svc.publish.dirtySnapshot()
	if len(dirty) != 1 || dirty["alpha"] == 0 {
		t.Fatalf("expected only alpha dirty after rescan unfollow, got %v", dirty)
	}
	for range 10 {
		didWork, _ := svc.publishDirtyStep(ctx, lists, &rr, &lastRetry)
		if !didWork {
			break
		}
	}

	// Capensis PDS membership change must dirty ONLY the Capensis list.
	net.mu.Lock()
	net.pdsRepos[net.srv.URL] = []fakePDSRepo{{DID: alice, Active: true}}
	net.mu.Unlock()
	if _, err := svc.scanPDSRoster(ctx, net.srv.URL, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := svc.verifyPDSCheck(ctx, []string{net.srv.URL}); err != nil {
		t.Fatal(err)
	}
	dirty = svc.publish.dirtySnapshot()
	if len(dirty) != 1 || dirty[capID] == 0 {
		t.Fatalf("expected only capensis list %q dirty, got %v", capID, dirty)
	}
	for range 10 {
		didWork, _ := svc.publishDirtyStep(ctx, lists, &rr, &lastRetry)
		if !didWork {
			break
		}
	}

	// Re-checking unchanged PDS membership must NOT dirty any list.
	if _, err := svc.ExecContext(ctx, "INSERT INTO pds_checks(did) VALUES(?)", alice); err != nil {
		t.Fatal(err)
	}
	if err := svc.verifyPDSCheck(ctx, []string{net.srv.URL}); err != nil {
		t.Fatal(err)
	}
	if got := svc.publish.dirtySnapshot(); len(got) != 0 {
		t.Fatalf("unchanged PDS re-check dirtied lists: %v", got)
	}

	// Owner follow must dirty ALL lists.
	net.setFollow(owner, "own1", alice)
	if err := svc.ingest(ctx, jetstreamFollowFrame(4, owner, "create", "own1", alice)); err != nil {
		t.Fatal(err)
	}
	dirty = svc.publish.dirtySnapshot()
	if len(dirty) != len(lists) {
		t.Fatalf("expected all %d lists dirty after owner follow, got %v", len(lists), dirty)
	}
}

func TestNextPublishWaitHonorsRetriesWithoutSpinning(t *testing.T) {
	ctx := t.Context()
	const (
		owner  = "did:example:owner"
		tAlpha = "did:example:talpha"
	)
	net := newFakeNetwork(t, owner)
	svc, lists := openTestService(t, net, filepath.Join(t.TempDir(), "retries.sqlite"), Config{
		Clusters: map[string]ClusterConfig{
			"alpha": {Accounts: []string{tAlpha}, Threshold: 1},
		},
	})
	now := time.Unix(2_000_000_000, 0)
	nextAudit := now.Add(time.Hour)
	for _, l := range lists {
		l.nextDescription = now.Add(5 * time.Minute)
	}

	// Stale expired retry (due <= lastRetryUnix) must NOT cause a 0-wait busy spin.
	if _, err := svc.ExecContext(ctx, "INSERT INTO retries(cluster,did,due,attempts) VALUES('alpha','did:example:stale',?,1)", now.Unix()-10); err != nil {
		t.Fatal(err)
	}
	if wait := svc.nextPublishWait(ctx, lists, now, nextAudit, now.Unix()); wait != time.Minute {
		t.Fatalf("wait with only stale retry = %v, want %v", wait, time.Minute)
	}

	// Future retry due in 5s must clamp the sleep to 5s.
	if _, err := svc.ExecContext(ctx, "INSERT INTO retries(cluster,did,due,attempts) VALUES('alpha','did:example:soon',?,1)", now.Unix()+5); err != nil {
		t.Fatal(err)
	}
	if wait := svc.nextPublishWait(ctx, lists, now, nextAudit, now.Unix()); wait != 5*time.Second {
		t.Fatalf("wait with retry due in 5s = %v, want 5s", wait)
	}
}

func TestPublishLoopWakesImmediatelyOnEdgeChange(t *testing.T) {
	const (
		owner  = "did:example:owner"
		tAlpha = "did:example:talpha"
		alice  = "did:example:alice"
	)
	net := newFakeNetwork(t, owner)
	svc, lists := openTestService(t, net, filepath.Join(t.TempDir(), "loop.sqlite"), Config{
		Clusters: map[string]ClusterConfig{
			"alpha": {Accounts: []string{tAlpha}, Threshold: 1},
		},
	})
	svc.rescanInterval = time.Hour

	loopCtx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.publishLoop(loopCtx, lists)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// Wait until initial startup pass has validated and settled (tAlpha added, all lists clean).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(svc.publish.dirtySnapshot()) == 0 && slices.Contains(net.membersOf(TrifoliumListURI(owner, "alpha")), tAlpha) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(svc.publish.dirtySnapshot()) != 0 {
		t.Fatalf("publishLoop did not settle to clean state")
	}

	// Ingest a new follow while publishLoop is sleeping on its 60s idle timeout.
	net.setFollow(alice, "rk1", tAlpha)
	start := time.Now()
	if err := svc.ingest(t.Context(), jetstreamFollowFrame(1, alice, "create", "rk1", tAlpha)); err != nil {
		t.Fatal(err)
	}

	// Must wake and publish promptly without waiting for the 60s fallback.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Contains(net.membersOf(TrifoliumListURI(owner, "alpha")), alice) {
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("publishLoop took too long to wake: %v", elapsed)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("publishLoop did not wake and publish %s within 2s (members=%v)", alice, net.membersOf(TrifoliumListURI(owner, "alpha")))
}
