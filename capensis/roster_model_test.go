package capensis

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	m "github.com/alyraffauf/terrarium/internal/syncmodel"
	"github.com/bluesky-social/indigo/xrpc"
)

type fakeRepo struct {
	DID    string `json:"did"`
	Active bool   `json:"active"`
	Status string `json:"status,omitempty"`
}

func drainPending(t *testing.T, db *store) []string {
	t.Helper()
	ctx := t.Context()
	var queued []string
	for {
		work, err := db.next(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			slices.Sort(queued)
			return queued
		}
		if err != nil {
			t.Fatal(err)
		}
		queued = append(queued, work.DID)
		if err := db.finish(ctx, work); err != nil {
			t.Fatal(err)
		}
	}
}

func newRosterServer(t *testing.T, pages func() ([][]fakeRepo, int)) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		allPages, failAt := pages()
		pageIndex := 0
		if cursor := r.URL.Query().Get("cursor"); cursor != "" {
			var err error
			pageIndex, err = strconv.Atoi(cursor)
			if err != nil || pageIndex < 0 || pageIndex >= len(allPages) {
				http.Error(w, "invalid cursor", http.StatusBadRequest)
				return
			}
		}
		if failAt >= 0 && pageIndex == failAt {
			http.Error(w, "temporary failure", http.StatusInternalServerError)
			return
		}
		out := map[string]any{"repos": allPages[pageIndex]}
		if pageIndex+1 < len(allPages) {
			out["cursor"] = strconv.Itoa(pageIndex + 1)
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
}

func TestUnchangedSecondScanDoesZeroWork(t *testing.T) {
	const totalAccounts = 250
	var page1, page2 []fakeRepo
	for i := range totalAccounts {
		repo := fakeRepo{DID: fmt.Sprintf("did:plc:acct%020d", i), Active: true}
		if i < 125 {
			page1 = append(page1, repo)
		} else {
			page2 = append(page2, repo)
		}
	}
	srv := newRosterServer(t, func() ([][]fakeRepo, int) {
		return [][]fakeRepo{page1, page2}, -1
	})
	defer srv.Close()

	path := t.TempDir() + "/capensis.sqlite"
	db, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	now := time.Unix(1_800_000_000, 0)
	target := &listTarget{
		pds:            m.Hosts[0],
		rescanInterval: 6 * time.Hour,
		auditInterval:  7 * 24 * time.Hour,
		session:        newSession(Config{}, srv.Client(), nil),
		target:         &xrpc.Client{Host: srv.URL, Client: srv.Client()},
	}

	if err := target.backfillAt(ctx, db, now); err != nil {
		t.Fatalf("first scan failed: %v", err)
	}
	firstQueued := drainPending(t, db)
	if len(firstQueued) != totalAccounts {
		t.Fatalf("first scan queued %d accounts, want %d", len(firstQueued), totalAccounts)
	}
	// Mark every account as a current member and record the same inventory page twice.
	entries := make([]inventoryEntry, 0, totalAccounts)
	for i, did := range firstQueued {
		entries = append(entries, inventoryEntry{pds: target.pds, did: did, key: fmt.Sprintf("rkey%04d", i)})
	}
	if err := db.recordInventoryPage(ctx, entries); err != nil {
		t.Fatal(err)
	}
	_ = drainPending(t, db)

	// Reopen to prove persistence across restarts.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	writesBefore := db.writeTxCount.Load()
	if err := target.backfillAt(ctx, db, now.Add(6*time.Hour)); err != nil {
		t.Fatalf("second scan failed: %v", err)
	}
	if err := db.recordInventoryPage(ctx, entries); err != nil {
		t.Fatalf("second inventory page failed: %v", err)
	}
	writesAfter := db.writeTxCount.Load()
	secondQueued := drainPending(t, db)
	if len(secondQueued) != 0 {
		t.Fatalf("unchanged second scan queued %d jobs, want 0", len(secondQueued))
	}
	if writesAfter != writesBefore {
		t.Fatalf("unchanged second scan performed %d write transactions, want 0", writesAfter-writesBefore)
	}
}

var rosterTestActors = []string{
	"did:plc:rosteractor000000000000a",
	"did:plc:rosteractor000000000000b",
	"did:plc:rosteractor000000000000c",
	"did:plc:rosteractor000000000000d",
}

func TestFailedPageNeverTreatsMissingAccountsAsDepartures(t *testing.T) {
	pages := [][]fakeRepo{
		{{DID: rosterTestActors[0], Active: true}, {DID: rosterTestActors[1], Active: true}},
		{{DID: rosterTestActors[2], Active: true}},
	}
	failAt := -1
	srv := newRosterServer(t, func() ([][]fakeRepo, int) { return pages, failAt })
	defer srv.Close()

	db, err := openStore(t.TempDir() + "/capensis.sqlite")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	now := time.Unix(1_800_000_000, 0)
	target := &listTarget{
		pds:            m.Hosts[0],
		rescanInterval: 6 * time.Hour,
		auditInterval:  7 * 24 * time.Hour,
		session:        newSession(Config{}, srv.Client(), nil),
		target:         &xrpc.Client{Host: srv.URL, Client: srv.Client()},
	}

	if err := target.backfillAt(ctx, db, now); err != nil {
		t.Fatal(err)
	}
	_ = drainPending(t, db)

	// Add a new arrival on page 0 and fail page 1.
	pages = [][]fakeRepo{
		{{DID: rosterTestActors[0], Active: true}, {DID: rosterTestActors[3], Active: true}},
		{{DID: rosterTestActors[2], Active: true}},
	}
	failAt = 1
	if err := target.backfillAt(ctx, db, now.Add(time.Hour)); err == nil {
		t.Fatal("expected error from failed page 1")
	}
	queued := drainPending(t, db)
	if !slices.Equal(queued, []string{rosterTestActors[3]}) {
		t.Fatalf("failed scan queued %v, want only arrival [%s]", queued, rosterTestActors[3])
	}
	// Persisted roster must still retain Actors[1] and Actors[2] until a complete scan succeeds.
	roster, err := db.rosterByPDS(ctx, target.pds)
	if err != nil {
		t.Fatal(err)
	}
	for _, did := range []string{rosterTestActors[0], rosterTestActors[1], rosterTestActors[2]} {
		if _, ok := roster[did]; !ok {
			t.Fatalf("failed scan dropped %s from persisted roster", did)
		}
	}
	if _, ok := roster[rosterTestActors[3]]; ok {
		t.Fatalf("failed scan prematurely persisted %s into roster", rosterTestActors[3])
	}
}

func TestUpgradeFromV5ToRoster(t *testing.T) {
	path := t.TempDir() + "/v5.sqlite"
	db, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := db.conn.ExecContext(ctx, `DROP TABLE pds_roster; DELETE FROM goose_db_version WHERE version_id >= 6;`); err != nil {
		t.Fatal(err)
	}
	if err := db.RememberMember(ctx, m.Hosts[0], m.Actors[0], "k0"); err != nil {
		t.Fatal(err)
	}
	if err := db.RememberMember(ctx, m.Hosts[0], m.Actors[1], "k1"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = openStore(path)
	if err != nil {
		t.Fatalf("reopen upgrading v5->v6 failed: %v", err)
	}
	defer db.Close()

	srv := newRosterServer(t, func() ([][]fakeRepo, int) {
		return [][]fakeRepo{{{DID: m.Actors[0], Active: true}}}, -1
	})
	defer srv.Close()
	target := &listTarget{
		pds:            m.Hosts[0],
		rescanInterval: time.Hour,
		auditInterval:  24 * time.Hour,
		session:        newSession(Config{}, srv.Client(), nil),
		target:         &xrpc.Client{Host: srv.URL, Client: srv.Client()},
	}
	now := time.Unix(1_800_000_000, 0)
	if err := target.backfillAt(ctx, db, now); err != nil {
		t.Fatal(err)
	}
	// First scan after upgrade must queue both present member and departed member.
	got := drainPending(t, db)
	want := []string{m.Actors[0], m.Actors[1]}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("post-upgrade scan queued %v, want %v", got, want)
	}
	// Remove departed member from list_members as worker would.
	if err := db.ForgetMember(ctx, m.Hosts[0], "k1"); err != nil {
		t.Fatal(err)
	}
	writesBefore := db.writeTxCount.Load()
	if err := target.backfillAt(ctx, db, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := drainPending(t, db); len(got) != 0 {
		t.Fatalf("unchanged post-upgrade rescan queued %v, want empty", got)
	}
	if db.writeTxCount.Load() != writesBefore {
		t.Fatalf("unchanged post-upgrade rescan wrote %d tx, want 0", db.writeTxCount.Load()-writesBefore)
	}
}

func FuzzRosterDiffModel(f *testing.F) {
	f.Add([]byte{0x0f, 0x0f, 0x07, 0x15, 0x2a, 0x00, 0x33})
	f.Add([]byte{0x01, 0x81, 0x41, 0x02, 0xc2})
	f.Fuzz(func(t *testing.T, ops []byte) {
		path := t.TempDir() + "/fuzz.sqlite"
		db, err := openStore(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		const auditInterval = 100 * time.Second
		pds := m.Hosts[0]
		actors := rosterTestActors
		var currentPages [][]fakeRepo
		failAt := -1
		srv := newRosterServer(t, func() ([][]fakeRepo, int) { return currentPages, failAt })
		defer srv.Close()

		target := &listTarget{
			pds:            pds,
			rescanInterval: 10 * time.Second,
			auditInterval:  auditInterval,
			session:        newSession(Config{}, srv.Client(), nil),
			target:         &xrpc.Client{Host: srv.URL, Client: srv.Client()},
		}

		// Independent reference model of persisted roster and members.
		modelRoster := map[string]rosterEntry{}
		modelMembers := map[string]bool{}
		now := time.Unix(1_800_000_000, 0)

		for step, op := range ops[:min(len(ops), 24)] {
			ctx := t.Context()
			// Bit 7: restart DB.
			if op&0x80 != 0 {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db, err = openStore(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			// Advance time: either small (5s, within audit window) or large (120s, past audit window).
			if op&0x40 != 0 {
				now = now.Add(120 * time.Second)
			} else {
				now = now.Add(5 * time.Second)
			}
			// Build 2 pages from bits 0..3 (presence) and bits 4..5 (status/active mutations & failure).
			p0, p1 := []fakeRepo{}, []fakeRepo{}
			scanned := map[string]rosterEntry{}
			for i, did := range actors {
				if op&(1<<i) == 0 {
					continue
				}
				active := (op>>4)&1 == 0 || i%2 == 0
				status := ""
				if !active {
					status = "deactivated"
				}
				repo := fakeRepo{DID: did, Active: active, Status: status}
				if i < 2 {
					p0 = append(p0, repo)
				} else {
					p1 = append(p1, repo)
				}
				scanned[did] = rosterEntry{Active: active, Status: status}
			}
			currentPages = [][]fakeRepo{p0, p1}
			failPage1 := (op>>5)&1 == 1
			if failPage1 {
				failAt = 1
			} else {
				failAt = -1
			}

			// Compute expected queued DIDs from the independent model.
			expectedQueued := map[string]bool{}
			for did := range modelMembers {
				if _, ok := modelRoster[did]; !ok {
					expectedQueued[did] = true
				}
			}
			checkVisible := func(repos []fakeRepo) {
				for _, r := range repos {
					prev, ok := modelRoster[r.DID]
					if !ok || prev.Active != r.Active || prev.Status != r.Status || prev.AuditDue <= now.Unix() {
						expectedQueued[r.DID] = true
					}
				}
			}
			checkVisible(p0)
			if !failPage1 {
				checkVisible(p1)
				for did := range modelRoster {
					if _, present := scanned[did]; !present {
						expectedQueued[did] = true
					}
				}
				for did := range modelMembers {
					if _, present := scanned[did]; !present {
						expectedQueued[did] = true
					}
				}
			}

			writesBefore := db.writeTxCount.Load()
			scanErr := target.backfillAt(ctx, db, now)
			if (scanErr != nil) != failPage1 {
				t.Fatalf("step %d: scanErr=%v failPage1=%t", step, scanErr, failPage1)
			}
			gotQueued := drainPending(t, db)
			var wantQueued []string
			for did := range expectedQueued {
				wantQueued = append(wantQueued, did)
			}
			slices.Sort(wantQueued)
			if !slices.Equal(gotQueued, wantQueued) {
				t.Fatalf("step %d: queued %v want %v", step, gotQueued, wantQueued)
			}
			// If scan succeeded and nothing changed, assert 0 write transactions!
			if !failPage1 && len(wantQueued) == 0 {
				if gotWrites := db.writeTxCount.Load() - writesBefore; gotWrites != 0 {
					t.Fatalf("step %d: unchanged scan wrote %d transactions, want 0", step, gotWrites)
				}
			}
			if !failPage1 {
				// Update model roster identically to a complete scan.
				for did, entry := range scanned {
					prev, ok := modelRoster[did]
					if !ok || prev.Active != entry.Active || prev.Status != entry.Status || prev.AuditDue <= now.Unix() {
						entry.AuditDue = nextAuditDue(pds, did, now, auditInterval)
						modelRoster[did] = entry
					}
				}
				for did := range modelRoster {
					if _, present := scanned[did]; !present {
						delete(modelRoster, did)
					}
				}
				// Reconcile modelMembers to match active scanned accounts (simulating worker completion).
				for _, did := range actors {
					shouldBeMember := scanned[did].Active
					if shouldBeMember && !modelMembers[did] {
						if err := db.RememberMember(ctx, pds, did, "rkey-"+did); err != nil {
							t.Fatal(err)
						}
						modelMembers[did] = true
					} else if !shouldBeMember && modelMembers[did] {
						if err := db.ForgetMember(ctx, pds, "rkey-"+did); err != nil {
							t.Fatal(err)
						}
						delete(modelMembers, did)
					}
				}
			}
			// Verify persisted roster matches modelRoster exactly.
			gotRoster, err := db.rosterByPDS(ctx, pds)
			if err != nil {
				t.Fatal(err)
			}
			if len(gotRoster) != len(modelRoster) {
				t.Fatalf("step %d: roster size %d want %d", step, len(gotRoster), len(modelRoster))
			}
			for did, wantEntry := range modelRoster {
				if gotEntry, ok := gotRoster[did]; !ok || gotEntry != wantEntry {
					t.Fatalf("step %d: roster[%s]=%+v want %+v", step, did, gotEntry, wantEntry)
				}
			}
		}
	})
}
