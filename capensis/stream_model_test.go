package capensis

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/alyraffauf/terrarium/internal/followers"
	m "github.com/alyraffauf/terrarium/internal/syncmodel"
)

func FuzzStreamRouting(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 19, 35, 67})
	f.Fuzz(func(t *testing.T, history []byte) {
		db, err := openStore(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		ctx := t.Context()
		target := &listTarget{}
		recent := map[string]bool{m.Subject: true}
		target.inventory.Store(&recent)
		var cursor, version int64
		for i, b := range history[:min(len(history), 48)] {
			kind := []string{"sync", "account", "identity", "commit", "commit", "commit", "commit", "broken"}[b%8]
			did := m.Subject
			if b&16 != 0 {
				did = m.Owner
			}
			subject := m.Actors[0]
			if b%8 == 4 {
				subject = m.Actors[1]
			}
			if b%8 == 5 {
				subject = "bad"
			}
			collection := "app.bsky.graph.follow"
			if b%8 == 6 {
				collection = "app.bsky.feed.post"
			}
			payload := []byte(fmt.Sprintf(`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#%s","did":%q,"seq":%d,"time":"2026-01-01T00:00:00Z","collection":%q,"operation":"create","rkey":"ok","record":{"$type":"app.bsky.graph.follow","subject":%q}}}`, kind, did, i+1, collection, subject))
			save := b&32 != 0
			collector := followers.Collector{Store: db, Endpoint: "wss://jet.example", SelectCandidate: db.targetEvents([]*listTarget{target})}
			err = collector.IngestFrame(ctx, m.Owner, payload, save)
			queued := did == m.Subject && (kind == "sync" || kind == "account" || kind == "identity" || b%8 == 5)
			if err != nil {
				t.Fatal(err)
			}
			dirty := did == m.Owner && (kind == "sync" || kind == "commit" && collection == "app.bsky.graph.follow")
			if dirty || kind == "broken" {
				version++
			}
			if queued || dirty || save || kind == "broken" {
				cursor = int64(i + 1)
			}
			if got, err := db.ResumeCursor(ctx, "wss://jet.example"); err != nil || got != cursor {
				t.Fatalf("frame %d cursor %d want %d %v", i, got, cursor, err)
			}
			if got, _, err := db.FollowVersions(ctx); err != nil || got != version {
				t.Fatalf("frame %d version %d want %d %v", i, got, version, err)
			}
			work, err := db.next(ctx)
			if queued {
				if err != nil || work.DID != did {
					t.Fatalf("frame %d work %+v %v", i, work, err)
				}
				if err := db.finish(ctx, work); err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("frame %d unexpected work %+v %v", i, work, err)
			}
			rescan, err := db.takeRescan(ctx)
			if err != nil || rescan != (kind == "broken") {
				t.Fatalf("frame %d rescan %t %v", i, rescan, err)
			}
		}
	})
}

func FuzzReplayBatch(f *testing.F) {
	f.Add([]byte{1, 3, 2, 3}, true)
	f.Add([]byte{2, 3, 3, 1}, false)
	f.Fuzz(func(t *testing.T, history []byte, interrupt bool) {
		db, err := openStore(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		ctx := t.Context()
		const endpoint = "wss://jet.example"
		var batch []followers.StreamWrite
		queued := map[string]bool{}
		var version, seq int64
		for i, op := range history[:min(len(history), 128)] {
			var did string
			if op&1 != 0 {
				did = m.Actors[i%len(m.Actors)]
				queued[did] = true
			}
			changed := op&2 != 0
			if changed {
				version++
			}
			cursor := int64(op) + 1
			seq = max(seq, cursor)
			batch = append(batch, followers.StreamWrite{Candidate: did, Position: followers.Checkpoint{Endpoint: endpoint, Seq: cursor}, FollowChanged: changed})
		}
		if len(batch) == 0 {
			return
		}
		if interrupt {
			_, err := db.conn.Exec("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF stream_seq ON sync_state BEGIN SELECT RAISE(ABORT,'interrupted'); END")
			if err != nil {
				t.Fatal(err)
			}
			if db.ingestBatch(ctx, batch) == nil {
				t.Fatal("expected checkpoint failure")
			}
			if _, err := db.next(ctx); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("partial queue: %v", err)
			}
			if got, err := db.ResumeCursor(ctx, endpoint); err != nil || got != 0 {
				t.Fatalf("partial cursor %d: %v", got, err)
			}
			if _, err = db.conn.Exec("DROP TRIGGER fail_checkpoint"); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.ingestBatch(ctx, batch); err != nil {
			t.Fatal(err)
		}
		if got, err := db.ResumeCursor(ctx, endpoint); err != nil || got != seq {
			t.Fatalf("cursor %d want %d: %v", got, seq, err)
		}
		if got, _, err := db.FollowVersions(ctx); err != nil || got != version {
			t.Fatalf("version %d want %d: %v", got, version, err)
		}
		for {
			work, err := db.next(ctx)
			if errors.Is(err, sql.ErrNoRows) {
				break
			}
			if err != nil || !queued[work.DID] {
				t.Fatalf("unexpected job %+v: %v", work, err)
			}
			delete(queued, work.DID)
			if err := db.finish(ctx, work); err != nil {
				t.Fatal(err)
			}
		}
		if len(queued) > 0 {
			t.Fatalf("missing jobs %v", queued)
		}
	})
}
