package main

import (
	"fmt"
	"maps"
	"sync/atomic"
	"testing"

	"github.com/alyraffauf/terrarium/palustre"
)

func TestIngestBatchEquivalenceAndTransactionReduction(t *testing.T) {
	var singleWrites, batchWrites atomic.Uint64
	single := openStore(t, t.TempDir()+"/single.sqlite")
	single.writeTxCount = &singleWrites
	configure(t, single)

	batched := openStore(t, t.TempDir()+"/batch.sqlite")
	batched.writeTxCount = &batchWrites
	configure(t, batched)

	var rawFrames [][]byte
	var events []palustre.Event
	for seq := 1; seq <= 200; seq++ {
		did := actor
		subject := "did:example:unwatched"
		op := "create"
		rkey := fmt.Sprintf("rk%03d", seq%17)
		switch {
		case seq%19 == 0:
			subject = targets[0]
		case seq%23 == 0:
			subject = targets[1]
		case seq%29 == 0:
			op = "delete"
		case seq%37 == 0:
			did = owner
			subject = actor
		}
		raw := []byte(fmt.Sprintf(
			`{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#commit","seq":%d,"time":"2026-01-01T00:00:%02dZ","collection":"app.bsky.graph.follow","did":%q,"rkey":%q,"operation":%q,"record":{"$type":"app.bsky.graph.follow","subject":%q}}}`,
			seq, seq%60, did, rkey, op, subject,
		))
		rawFrames = append(rawFrames, raw)
		ev, err := palustre.ClassifyFrame(raw)
		requireOK(t, err)
		events = append(events, ev)
	}

	singleWrites.Store(0)
	for _, raw := range rawFrames {
		requireOK(t, single.ingest(t.Context(), raw))
	}
	batchWrites.Store(0)
	requireOK(t, batched.ingestBatch(t.Context(), events))

	if singleWrites.Load() != 200 {
		t.Fatalf("single ingestion used %d tx, want 200", singleWrites.Load())
	}
	if batchWrites.Load() != 1 {
		t.Fatalf("batched ingestion used %d tx, want 1", batchWrites.Load())
	}

	for _, did := range []string{actor, owner} {
		want := pairs(t, single, "SELECT rkey,target FROM edges WHERE actor=?", did)
		got := pairs(t, batched, "SELECT rkey,target FROM edges WHERE actor=?", did)
		if !maps.Equal(got, want) {
			t.Fatalf("edges mismatch for %s: batched=%v single=%v", did, got, want)
		}
	}
	var seqSingle, seqBatched int64
	requireOK(t, single.QueryRow("SELECT seq FROM cursor WHERE endpoint=?", single.stream).Scan(&seqSingle))
	requireOK(t, batched.QueryRow("SELECT seq FROM cursor WHERE endpoint=?", batched.stream).Scan(&seqBatched))
	if seqSingle != seqBatched || seqBatched != 200 {
		t.Fatalf("cursor mismatch single=%d batched=%d want 200", seqSingle, seqBatched)
	}
}
