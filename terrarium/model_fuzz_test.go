package terrarium

import (
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// FuzzUnifiedMembershipModel drives arbitrary sequences of follow events,
// owner follows, follower blocks, PDS joins/departures, and DB restarts
// against the unified Terrarium engine and asserts exact equivalence with an
// independent pure-Go reference model across Helix, Trifolium, and Capensis.
func FuzzUnifiedMembershipModel(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11})
	f.Add([]byte{1, 1, 5, 2, 7, 0, 3, 6, 4, 8})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) == 0 || len(ops) > 40 {
			return
		}
		const (
			owner = "did:example:owner"
			tX    = "did:example:targetx"
			tY    = "did:example:targety"
		)
		actors := []string{"did:example:pds-a", "did:example:pds-b", "did:example:pds-c", tX, tY}
		targets := []string{tX, tY}

		net := newFakeNetwork(t, owner)
		dbPath := filepath.Join(t.TempDir(), "fuzz.sqlite")
		cfg := Config{
			PDSes: []CapensisTarget{{PDS: net.srv.URL}},
			Helix: []HelixTarget{{Actor: tX}, {Actor: tY}},
			Clusters: map[string]ClusterConfig{
				"overlap": {Accounts: []string{tX, tY}, Threshold: 2},
			},
		}
		svc, lists := openTestService(t, net, dbPath, cfg)

		// Independent reference model state.
		refFollows := map[string]map[string]bool{} // actor -> target -> true
		refOwnerFollows := map[string]bool{}
		refBlocks := map[[2]string]bool{} // [target, actor] -> true
		refPDS := map[string]bool{}       // actor -> active on PDS
		for _, a := range actors {
			refFollows[a] = map[string]bool{}
		}

		var seq int64
		now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)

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
			action := b % 8
			actorIdx := int(b/8) % len(actors)
			targetIdx := int(b/32) % len(targets)
			actor := actors[actorIdx]
			target := targets[targetIdx]
			rkey := []string{"rktx", "rkty"}[targetIdx]
			ownerKey := []string{"own0", "own1", "own2", "own3", "own4"}[actorIdx]

			switch action {
			case 0: // Actor follows target via Jetstream.
				seq++
				refFollows[actor][target] = true
				net.setFollow(actor, rkey, target)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, actor, "create", rkey, target)); err != nil {
					t.Fatal(err)
				}
			case 1: // Actor unfollows target via Jetstream.
				seq++
				delete(refFollows[actor], target)
				net.delFollow(actor, rkey)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, actor, "delete", rkey, "")); err != nil {
					t.Fatal(err)
				}
			case 2: // Owner follows actor.
				seq++
				refOwnerFollows[actor] = true
				net.setFollow(owner, ownerKey, actor)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, owner, "create", ownerKey, actor)); err != nil {
					t.Fatal(err)
				}
			case 3: // Owner unfollows actor.
				seq++
				delete(refOwnerFollows, actor)
				net.delFollow(owner, ownerKey)
				if err := svc.ingest(t.Context(), jetstreamFollowFrame(seq, owner, "delete", ownerKey, "")); err != nil {
					t.Fatal(err)
				}
			case 4: // Actor blocks target.
				refBlocks[[2]string{target, actor}] = true
				if _, err := svc.ExecContext(t.Context(), "INSERT OR IGNORE INTO follower_blocks(target,actor) VALUES(?,?)", target, actor); err != nil {
					t.Fatal(err)
				}
			case 5: // Actor unblocks target.
				delete(refBlocks, [2]string{target, actor})
				if _, err := svc.ExecContext(t.Context(), "DELETE FROM follower_blocks WHERE target=? AND actor=?", target, actor); err != nil {
					t.Fatal(err)
				}
			case 6: // Toggle actor membership on watched PDS.
				refPDS[actor] = !refPDS[actor]
				syncPDSRepos()
				now = now.Add(time.Hour)
				if _, err := svc.scanPDSRoster(t.Context(), net.srv.URL, now); err != nil {
					t.Fatal(err)
				}
			case 7: // Simulated restart (reopen DB).
				drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})
				svc, lists = openTestService(t, net, dbPath, cfg)
			}
		}

		// Final drain after all operations.
		drainVerifyAndPublish(t, svc, lists, []string{net.srv.URL})

		// Compute expected membership from independent reference model.
		expectedHelix := map[string][]string{tX: nil, tY: nil}
		var expectedTrifolium []string
		var expectedCapensis []string

		for _, a := range actors {
			if a == owner || refOwnerFollows[a] {
				continue
			}
			if refPDS[a] {
				expectedCapensis = append(expectedCapensis, a)
			}
			qualCount := 0
			for _, tgt := range targets {
				if refFollows[a][tgt] && !refBlocks[[2]string{tgt, a}] {
					qualCount++
					if a != tgt {
						expectedHelix[tgt] = append(expectedHelix[tgt], a)
					}
				}
			}
			if a == tX || a == tY || qualCount >= 2 {
				expectedTrifolium = append(expectedTrifolium, a)
			}
		}
		slices.Sort(expectedHelix[tX])
		slices.Sort(expectedHelix[tY])
		slices.Sort(expectedTrifolium)
		slices.Sort(expectedCapensis)

		if got := net.membersOf(HelixListURI(owner, tX)); !slices.Equal(got, expectedHelix[tX]) {
			t.Fatalf("Helix(X) mismatch:\ngot:  %v\nwant: %v", got, expectedHelix[tX])
		}
		if got := net.membersOf(HelixListURI(owner, tY)); !slices.Equal(got, expectedHelix[tY]) {
			t.Fatalf("Helix(Y) mismatch:\ngot:  %v\nwant: %v", got, expectedHelix[tY])
		}
		if got := net.membersOf(TrifoliumListURI(owner, "overlap")); !slices.Equal(got, expectedTrifolium) {
			t.Fatalf("Trifolium(overlap) mismatch:\ngot:  %v\nwant: %v", got, expectedTrifolium)
		}
		if got := net.membersOf(CapensisListURI(owner, net.srv.URL)); !slices.Equal(got, expectedCapensis) {
			t.Fatalf("Capensis(PDS) mismatch:\ngot:  %v\nwant: %v", got, expectedCapensis)
		}
	})
}
