package capensis

import (
	"fmt"
	"testing"

	"github.com/alyraffauf/terrarium/capensis/storage"
)

func FuzzPendingLanePromotion(f *testing.F) {
	f.Add([]byte{0, 2, 1, 2, 2, 0})
	f.Fuzz(func(t *testing.T, ops []byte) {
		db, err := openStore(t.TempDir() + "/queue")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		ctx := t.Context()
		local := map[string]bool{}
		for _, op := range ops[:min(64, len(ops))] {
			did := fmt.Sprint((op / 2) % 8)
			if op%2 == 1 {
				err = db.queries.QueueScan(ctx, did)
				local[did] = true
			} else {
				_, err = db.conn.ExecContext(ctx, "INSERT OR IGNORE INTO pending(did,local_work) VALUES(?,0)", did)
				local[did] = local[did]
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := db.queries.PruneNetworkJobs(ctx); err != nil {
			t.Fatal(err)
		}
		for d, keep := range local {
			if !keep {
				delete(local, d)
			}
		}
		for lane := range int64(2) {
			jobs, err := db.queries.ReadyJobs(ctx, storage.ReadyJobsParams{LocalWork: lane, MaxJobs: 8})
			if err != nil {
				t.Fatal(err)
			}
			for _, j := range jobs {
				want, exists := local[j.Did]
				if !exists || want != (lane == 1) {
					t.Fatalf("wrong lane %d for %s", lane, j.Did)
				}
				delete(local, j.Did)
			}
		}
		if len(local) > 0 {
			t.Fatal("missing jobs", local)
		}
	})
}
