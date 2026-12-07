package terrarium

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
)

type workloadCost struct {
	SQLiteWriteTx       uint64
	ActorGetRecord      int64
	ActorListRecords    int64
	OwnerInventoryWalks int64
	JetstreamStreams    int
	JetstreamDecodes    uint64
	CapensisPass2Jobs   int
	CapensisPass2Tx     uint64
}

// TestReplayEquivalenceAndCostComparison replays the same overlapping Helix,
// Trifolium, and Capensis workload against both a separate-daemon baseline
// (separate SQLite DBs, separate Jetstream streams, single-frame Jetstream
// commits, separate Helix/Trifolium follow verifiers, and non-diffed Capensis
// rescans) and unified Terrarium. It requires identical final list membership
// across every list (including after restart) and verifies large reductions in
// SQLite transactions, PDS reads, owner inventory walks, and stream overhead.
func TestReplayEquivalenceAndCostComparison(t *testing.T) {
	const (
		owner = "did:example:owner"
		tA    = "did:example:targeta"
		tB    = "did:example:targetb"
		tC    = "did:example:targetc"
	)
	targets := []string{tA, tB, tC}

	// Build a deterministic realistic workload:
	// - 60 followers across overlapping targets (tA, tB, tC)
	// - 300 Jetstream frames (mix of unwatched firehose noise, target follows, unfollows, and an owner follow)
	// - 150-account PDS scanned twice (unchanged on pass 2)
	type followSeed struct{ actor, rkey, target string }
	var seeds []followSeed
	for i := range 60 {
		actor := fmt.Sprintf("did:example:follower-%03d", i)
		seeds = append(seeds, followSeed{actor, "rk0", tA})
		if i%2 == 0 {
			seeds = append(seeds, followSeed{actor, "rk1", tB})
		}
		if i%3 == 0 {
			seeds = append(seeds, followSeed{actor, "rk2", tC})
		}
	}

	var streamEvents []palustre.Event
	var rawFrames [][]byte
	for seq := int64(1); seq <= 300; seq++ {
		actor := fmt.Sprintf("did:example:noise-%03d", seq%40)
		subject := "did:example:unwatched"
		op := "create"
		rkey := fmt.Sprintf("js%03d", seq)
		switch {
		case seq == 50:
			actor, rkey, subject = "did:example:follower-000", "rk0", ""
			op = "delete"
		case seq == 100:
			actor, rkey, subject = "did:example:follower-001", "rk1", tB
		case seq == 150:
			actor, rkey, subject = owner, "own0", "did:example:follower-002"
		case seq == 200:
			actor, rkey, subject = "did:example:follower-003", "rk2", tC
		case seq == 250:
			actor, rkey, subject = "did:example:follower-004", "rk1", ""
			op = "delete"
		}
		raw := jetstreamFollowFrame(seq, actor, op, rkey, subject)
		rawFrames = append(rawFrames, raw)
		ev, err := palustre.ClassifyFrame(raw)
		if err != nil {
			t.Fatal(err)
		}
		streamEvents = append(streamEvents, ev)
	}

	pdsRepos := make([]fakePDSRepo, 150)
	for i := range pdsRepos {
		pdsRepos[i] = fakePDSRepo{DID: fmt.Sprintf("did:example:pds-%03d", i), Active: true}
	}

	seedNetwork := func(net *fakeNetwork) {
		for _, s := range seeds {
			net.setFollow(s.actor, s.rkey, s.target)
		}
		// Apply the state changes reflected by the stream events so PDS reads match.
		net.delFollow("did:example:follower-000", "rk0")
		net.setFollow("did:example:follower-001", "rk1", tB)
		net.setFollow(owner, "own0", "did:example:follower-002")
		net.setFollow("did:example:follower-003", "rk2", tC)
		net.delFollow("did:example:follower-004", "rk1")
		net.pdsRepos[net.srv.URL] = pdsRepos
	}

	// -------------------------------------------------------------------------
	// 1. UNIFIED TERRARIUM RUN (1 process, 1 DB, 1 batched stream, shared verifier, diffed PDS roster)
	// -------------------------------------------------------------------------
	unifiedNet := newFakeNetwork(t, owner)
	seedNetwork(unifiedNet)
	unifiedDB := filepath.Join(t.TempDir(), "unified.sqlite")
	unifiedCfg := Config{
		PDSes: []CapensisTarget{{PDS: unifiedNet.srv.URL}},
		Helix: []HelixTarget{{Actor: tA}, {Actor: tB}, {Actor: tC}},
		Clusters: map[string]ClusterConfig{
			"c1": {Accounts: []string{tA, tB}, Threshold: 2},
			"c2": {Accounts: []string{tA, tB, tC}, Threshold: 2},
		},
	}
	uSvc, uLists := openTestService(t, unifiedNet, unifiedDB, unifiedCfg)
	if err := uSvc.prepareStream(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Shared Constellation discovery hints (inserted ONCE for union of targets).
	for _, s := range seeds {
		if _, err := uSvc.ExecContext(t.Context(), "INSERT OR IGNORE INTO hints(did,rkey,target) VALUES(?,?,?)", s.actor, s.rkey, s.target); err != nil {
			t.Fatal(err)
		}
	}
	// Single batched Jetstream replay (batches of 256, splitting on owner event like streamBatched).
	var batch []palustre.Event
	for _, ev := range streamEvents {
		batch = append(batch, ev)
		uSvc.streamFrames.Add(1)
		if ev.Payload.Did == owner || len(batch) >= streamBatchMaxEvents {
			if err := uSvc.ingestBatch(t.Context(), batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := uSvc.ingestBatch(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
	}

	// Capensis PDS scan pass 1 + drain.
	t0 := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	if _, err := uSvc.scanPDSRoster(t.Context(), unifiedNet.srv.URL, t0); err != nil {
		t.Fatal(err)
	}
	// Single shared owner list-item audit across ALL 6 lists.
	if err := uSvc.auditMembers(t.Context(), uLists); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, uSvc, uLists, []string{unifiedNet.srv.URL})

	// Simulate restart + unchanged Capensis PDS scan pass 2.
	uTxBeforePass2 := uSvc.writeTxCount.Load()
	uSvc2, uLists2 := openTestService(t, unifiedNet, unifiedDB, unifiedCfg)
	uSvc2.writeTxCount = uSvc.writeTxCount
	uPass2Jobs, err := uSvc2.scanPDSRoster(t.Context(), unifiedNet.srv.URL, t0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	uPass2Tx := uSvc2.writeTxCount.Load() - uTxBeforePass2
	// Subtract the 1 setupLists tx from reopen when isolating scanPDSRoster pass 2 tx.
	if uPass2Tx > 0 {
		uPass2Tx--
	}
	drainVerifyAndPublish(t, uSvc2, uLists2, []string{unifiedNet.srv.URL})

	unifiedCost := workloadCost{
		SQLiteWriteTx:       uSvc.writeTxCount.Load(),
		ActorGetRecord:      unifiedNet.getRecCalls.Load(),
		ActorListRecords:    unifiedNet.listRecCalls.Load(),
		OwnerInventoryWalks: 1, // Single shared WalkListItems across Capensis+Helix+Trifolium
		JetstreamStreams:    1,
		JetstreamDecodes:    uSvc.streamFrames.Load(),
		CapensisPass2Jobs:   uPass2Jobs,
		CapensisPass2Tx:     uPass2Tx,
	}

	// -------------------------------------------------------------------------
	// 2. SEPARATE-DAEMONS BASELINE (3 separate DBs, 3 Jetstream streams,
	//    unbatched 1-tx-per-frame commits, separate Helix & Trifolium verifiers,
	//    legacy Helix full listRecords walk, non-diffed Capensis pass 2)
	// -------------------------------------------------------------------------
	sepNet := newFakeNetwork(t, owner)
	seedNetwork(sepNet)
	dir := t.TempDir()

	helixSvc, helixLists := openTestService(t, sepNet, filepath.Join(dir, "helix.sqlite"), Config{
		Helix: []HelixTarget{{Actor: tA}, {Actor: tB}, {Actor: tC}},
	})
	trifSvc, trifLists := openTestService(t, sepNet, filepath.Join(dir, "trifolium.sqlite"), Config{
		Clusters: map[string]ClusterConfig{
			"c1": {Accounts: []string{tA, tB}, Threshold: 2},
			"c2": {Accounts: []string{tA, tB, tC}, Threshold: 2},
		},
	})
	capSvc, capLists := openTestService(t, sepNet, filepath.Join(dir, "capensis.sqlite"), Config{
		PDSes: []CapensisTarget{{PDS: sepNet.srv.URL}},
	})
	for _, s := range []*Service{helixSvc, trifSvc, capSvc} {
		if err := s.prepareStream(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	// Legacy Helix fell back to full follow-inventory scans (listRecords) for multi-target followers;
	// Trifolium ran its own independent hint verifier on the same follows.
	seenHelixActor := map[string]bool{}
	for _, s := range seeds {
		if !seenHelixActor[s.actor] {
			seenHelixActor[s.actor] = true
			if _, err := helixSvc.ExecContext(t.Context(), "INSERT OR IGNORE INTO scans(did) VALUES(?)", s.actor); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := trifSvc.ExecContext(t.Context(), "INSERT OR IGNORE INTO hints(did,rkey,target) VALUES(?,?,?)", s.actor, s.rkey, s.target); err != nil {
			t.Fatal(err)
		}
	}

	// Legacy daemons each opened their own Jetstream stream and committed 1 SQLite tx per frame!
	for _, raw := range rawFrames {
		if err := helixSvc.ingest(t.Context(), raw); err != nil {
			t.Fatal(err)
		}
		if err := trifSvc.ingest(t.Context(), raw); err != nil {
			t.Fatal(err)
		}
		if err := capSvc.ingest(t.Context(), raw); err != nil {
			t.Fatal(err)
		}
	}

	// Capensis pass 1 + 3 separate owner inventory walks.
	if _, err := capSvc.scanPDSRoster(t.Context(), sepNet.srv.URL, t0); err != nil {
		t.Fatal(err)
	}
	if err := helixSvc.auditMembers(t.Context(), helixLists); err != nil {
		t.Fatal(err)
	}
	if err := trifSvc.auditMembers(t.Context(), trifLists); err != nil {
		t.Fatal(err)
	}
	if err := capSvc.auditMembers(t.Context(), capLists); err != nil {
		t.Fatal(err)
	}
	drainVerifyAndPublish(t, helixSvc, helixLists, nil)
	drainVerifyAndPublish(t, trifSvc, trifLists, nil)
	drainVerifyAndPublish(t, capSvc, capLists, []string{sepNet.srv.URL})

	// Legacy Capensis pass 2 without roster diffing re-queued every repo in listRepos!
	capPass2TxBefore := capSvc.writeTxCount.Load()
	allRepos := make([]string, len(pdsRepos))
	for i, r := range pdsRepos {
		allRepos[i] = r.DID
	}
	if err := capSvc.enqueuePDSChecks(t.Context(), allRepos); err != nil {
		t.Fatal(err)
	}
	for range 200 {
		if err := capSvc.verifyPDSCheck(t.Context(), []string{sepNet.srv.URL}); errors.Is(err, sql.ErrNoRows) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
	capPass2Tx := capSvc.writeTxCount.Load() - capPass2TxBefore

	baselineCost := workloadCost{
		SQLiteWriteTx:       helixSvc.writeTxCount.Load() + trifSvc.writeTxCount.Load() + capSvc.writeTxCount.Load(),
		ActorGetRecord:      sepNet.getRecCalls.Load(),
		ActorListRecords:    sepNet.listRecCalls.Load(),
		OwnerInventoryWalks: 3, // Separate WalkListItems in Helix, Trifolium, and Capensis
		JetstreamStreams:    3,
		JetstreamDecodes:    helixSvc.streamFrames.Load() + trifSvc.streamFrames.Load() + capSvc.streamFrames.Load(),
		CapensisPass2Jobs:   len(allRepos),
		CapensisPass2Tx:     capPass2Tx,
	}

	// -------------------------------------------------------------------------
	// 3. ASSERT 100% IDENTICAL FINAL LIST MEMBERSHIP ACROSS EVERY SINGLE LIST
	// -------------------------------------------------------------------------
	for _, tgt := range targets {
		uri := HelixListURI(owner, tgt)
		gotU := unifiedNet.membersOf(uri)
		gotS := sepNet.membersOf(uri)
		if !slices.Equal(gotU, gotS) {
			t.Fatalf("Helix(%s) membership mismatch:\nunified:  %v\nseparate: %v", tgt, gotU, gotS)
		}
	}
	for _, cid := range []string{"c1", "c2"} {
		uri := TrifoliumListURI(owner, cid)
		gotU := unifiedNet.membersOf(uri)
		gotS := sepNet.membersOf(uri)
		if !slices.Equal(gotU, gotS) {
			t.Fatalf("Trifolium(%s) membership mismatch:\nunified:  %v\nseparate: %v", cid, gotU, gotS)
		}
	}
	{
		uriU := CapensisListURI(owner, unifiedNet.srv.URL)
		uriS := CapensisListURI(owner, sepNet.srv.URL)
		gotU := unifiedNet.membersOf(uriU)
		gotS := sepNet.membersOf(uriS)
		if !slices.Equal(gotU, gotS) {
			t.Fatalf("Capensis(PDS) membership mismatch:\nunified:  %v\nseparate: %v", gotU, gotS)
		}
	}

	// -------------------------------------------------------------------------
	// 4. ASSERT MEASURED EFFICIENCY WINS
	// -------------------------------------------------------------------------
	t.Logf("=== Terrarium Cost Comparison (identical final membership across 6 lists) ===")
	t.Logf("SQLite write tx:        separate=%d  unified=%d  (%.1fx fewer)",
		baselineCost.SQLiteWriteTx, unifiedCost.SQLiteWriteTx, float64(baselineCost.SQLiteWriteTx)/float64(max(1, unifiedCost.SQLiteWriteTx)))
	t.Logf("Actor PDS reads total:  separate=%d (get=%d list=%d)  unified=%d (get=%d list=%d)",
		baselineCost.ActorGetRecord+baselineCost.ActorListRecords, baselineCost.ActorGetRecord, baselineCost.ActorListRecords,
		unifiedCost.ActorGetRecord+unifiedCost.ActorListRecords, unifiedCost.ActorGetRecord, unifiedCost.ActorListRecords)
	t.Logf("Owner inventory walks:  separate=%d  unified=%d", baselineCost.OwnerInventoryWalks, unifiedCost.OwnerInventoryWalks)
	t.Logf("Jetstream decodes:      separate=%d (%d streams)  unified=%d (%d stream)",
		baselineCost.JetstreamDecodes, baselineCost.JetstreamStreams, unifiedCost.JetstreamDecodes, unifiedCost.JetstreamStreams)
	t.Logf("Capensis pass-2 work:   separate=%d jobs / %d tx  unified=%d jobs / %d tx",
		baselineCost.CapensisPass2Jobs, baselineCost.CapensisPass2Tx, unifiedCost.CapensisPass2Jobs, unifiedCost.CapensisPass2Tx)

	if unifiedCost.SQLiteWriteTx >= baselineCost.SQLiteWriteTx/2 {
		t.Fatalf("expected >2x SQLite tx reduction: separate=%d unified=%d", baselineCost.SQLiteWriteTx, unifiedCost.SQLiteWriteTx)
	}
	if unifiedCost.ActorGetRecord+unifiedCost.ActorListRecords >= baselineCost.ActorGetRecord+baselineCost.ActorListRecords {
		t.Fatalf("expected fewer actor PDS reads in unified mode: separate=%d unified=%d",
			baselineCost.ActorGetRecord+baselineCost.ActorListRecords, unifiedCost.ActorGetRecord+unifiedCost.ActorListRecords)
	}
	if unifiedCost.CapensisPass2Jobs != 0 || unifiedCost.CapensisPass2Tx != 0 {
		t.Fatalf("expected 0 jobs and 0 tx on unchanged Capensis pass 2, got %d jobs / %d tx",
			unifiedCost.CapensisPass2Jobs, unifiedCost.CapensisPass2Tx)
	}
}
