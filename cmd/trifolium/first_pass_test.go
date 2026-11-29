package main

import (
	"fmt"
	"testing"
)

func FuzzFirstPassMilestone(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 128, 129})
	f.Add([]byte{0, 1, 2, 3, 4, 5, 128, 129, 6, 7})
	f.Fuzz(func(t *testing.T, history []byte) {
		a := openStore(t, ":memory:")
		configure(t, a)
		target := targets[0]
		execute(t, a, `WITH RECURSIVE seed(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seed WHERE i<96)
INSERT INTO edges SELECT printf('initial-%d',i),'first',? FROM seed`, target)

		follows := map[int]map[int]bool{}
		reached := false
		for _, op := range history[:min(32, len(history))] {
			actor, key := int(op%8)/2, int(op%2)
			if follows[actor] == nil {
				follows[actor] = map[int]bool{}
			}
			if op&128 == 0 {
				follows[actor][key] = true
				execute(t, a, "INSERT OR REPLACE INTO edges VALUES(?,?,?)", fmt.Sprint(actor), fmt.Sprint(key), target)
			} else {
				delete(follows[actor], key)
				execute(t, a, "DELETE FROM edges WHERE actor=? AND rkey=?", fmt.Sprint(actor), fmt.Sprint(key))
			}
			followers := 96
			for _, keys := range follows {
				if len(keys) > 0 {
					followers++
				}
			}
			reached = reached || followers >= 100
			var measured bool
			requireOK(t, a.QueryRow("SELECT completed IS NOT NULL FROM verification_first_pass WHERE target=?", target).Scan(&measured))
			if measured != reached {
				t.Fatalf("followers=%d milestone=%t want=%t", followers, measured, reached)
			}
		}
	})
}

func TestFirstPassWorkerBorrowsAfterMilestone(t *testing.T) {
	a := openStore(t, ":memory:")
	configure(t, a)
	target := targets[0]
	execute(t, a, "INSERT INTO hints(did,rkey,target) VALUES('older','key','established'),('busy','key',?),('known','key',?),('new','key',?)", target, target, target)
	execute(t, a, "INSERT INTO scanning VALUES('busy')")
	execute(t, a, "INSERT INTO edges VALUES('known','old-key',?)", target)
	execute(t, a, "INSERT INTO scans(did) VALUES(?)", a.owner)
	check := func(expected string) {
		t.Helper()
		job, err := a.claim(t.Context(), workerLane(3))
		requireOK(t, err)
		if job.did != expected {
			t.Fatalf("claimed %q, want %q", job.did, expected)
		}
	}
	check(a.owner)
	check("new")
	execute(t, a, `WITH RECURSIVE seed(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seed WHERE i<99)
INSERT INTO edges SELECT printf('initial-%d',i),'first',? FROM seed`, target)
	execute(t, a, "INSERT INTO hints(did,rkey,target) VALUES('another','key',?)", target)
	check("older")
}
