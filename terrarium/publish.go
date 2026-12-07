package terrarium

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
)

// Follow list change selection supporting both Trifolium (include_targets=1)
// and Helix (include_targets=0). When ?5=1, only removals (include=0) are
// returned so global removal priority runs across every list before additions.
const nextFollowChange = `
WITH watched AS (SELECT target FROM cluster_targets WHERE cluster=?1),
eligible(did) AS (
    SELECT target FROM watched WHERE ?4=1 AND target<>?3 AND target NOT IN (SELECT target FROM edges WHERE actor=?3)
    UNION
    SELECT actor AS did FROM qualifying_follows JOIN cluster_targets USING(target)
    WHERE cluster=?1 AND actor<>?3 AND actor NOT IN (SELECT target FROM edges WHERE actor=?3)
      AND (?4=1 OR actor NOT IN (SELECT target FROM watched))
    GROUP BY actor HAVING count(DISTINCT target)>=?2
),
changes AS (
    SELECT did FROM (SELECT did FROM published WHERE cluster=?1 EXCEPT SELECT did FROM eligible)
    UNION ALL SELECT did FROM (SELECT did FROM eligible EXCEPT SELECT did FROM published WHERE cluster=?1)
    UNION ALL SELECT did FROM pending WHERE cluster=?1
)
SELECT did, did IN (SELECT did FROM eligible) AS include FROM changes
WHERE did NOT IN (SELECT did FROM retries WHERE cluster=?1 AND due>unixepoch())
  AND (did NOT IN (SELECT did FROM eligible) OR NOT EXISTS (SELECT 1 FROM scans WHERE did=?3))
  AND NOT EXISTS (SELECT 1 FROM audit_wait w JOIN scans s ON s.did=w.did WHERE w.cluster=?1 AND w.did=changes.did)
  AND (?5=0 OR did NOT IN (SELECT did FROM eligible))
ORDER BY include, (did IN (SELECT target FROM watched)) DESC, did LIMIT 1`

const nextCapensisChange = `
WITH eligible(did) AS (
    SELECT did FROM pds_members
    WHERE pds=?1 AND did<>?3 AND did NOT IN (SELECT target FROM edges WHERE actor=?3)
),
changes AS (
    SELECT did FROM (SELECT did FROM published WHERE cluster=?2 EXCEPT SELECT did FROM eligible)
    UNION ALL SELECT did FROM (SELECT did FROM eligible EXCEPT SELECT did FROM published WHERE cluster=?2)
    UNION ALL SELECT did FROM pending WHERE cluster=?2
)
SELECT did, did IN (SELECT did FROM eligible) AS include FROM changes
WHERE did NOT IN (SELECT did FROM retries WHERE cluster=?2 AND due>unixepoch())
  AND (did NOT IN (SELECT did FROM eligible) OR NOT EXISTS (SELECT 1 FROM scans WHERE did=?3))
  AND NOT EXISTS (SELECT 1 FROM audit_wait w JOIN pds_checks c ON c.did=w.did WHERE w.cluster=?2 AND w.did=changes.did)
  AND (?4=0 OR did NOT IN (SELECT did FROM eligible))
ORDER BY include, did LIMIT 1`

// auditMembers performs ONE owner app.bsky.graph.listitem walk across ALL
// managed Capensis, Helix, and Trifolium lists and updates local items,
// pending reconciliation rows, and audit_wait verification guards atomically.
func (a *Service) auditMembers(ctx context.Context, lists []*managedList) error {
	if len(lists) == 0 {
		return nil
	}
	client, err := a.ownerReader(ctx)
	if err != nil {
		return err
	}
	byURI := map[string]*managedList{}
	for _, l := range lists {
		byURI[l.listURI] = l
	}
	type item struct{ cluster, did, key string }
	var items []item
	err = palustre.WalkListItems(ctx, client, func(listURI, did, key string) error {
		if l, ok := byURI[listURI]; ok {
			items = append(items, item{l.id, did, key})
		}
		return nil
	})
	if err != nil {
		return err
	}
	return a.transaction(ctx, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`CREATE TEMP TABLE observed_items(cluster TEXT,did TEXT,rkey TEXT,PRIMARY KEY(cluster,rkey));
CREATE INDEX observed_by_did ON observed_items(cluster,did)`); err != nil {
			return err
		}
		stmt, err := tx.Prepare("INSERT INTO observed_items VALUES(?,?,?)")
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i, v := range items {
			if i%1000 == 0 {
				palustre.HealthProgress(ctx)
			}
			if _, err := stmt.Exec(v.cluster, v.did, v.key); err != nil {
				return err
			}
		}
		for _, l := range lists {
			// Guard existing remote members not yet in published so a fresh/restored DB
			// verifies eligibility before deciding whether to remove them.
			if _, err := tx.Exec(`INSERT OR IGNORE INTO audit_wait
SELECT DISTINCT cluster,did FROM observed_items WHERE cluster=?
EXCEPT SELECT cluster,did FROM published
EXCEPT SELECT cluster,did FROM pending`, l.id); err != nil {
				return err
			}
			if l.kind == kindCapensis {
				if _, err := tx.Exec(`INSERT OR IGNORE INTO pds_checks(did)
SELECT w.did FROM audit_wait w WHERE w.cluster=?
AND NOT EXISTS (SELECT 1 FROM pending p WHERE p.cluster=w.cluster AND p.did=w.did)`, l.id); err != nil {
					return err
				}
			} else {
				if _, err := tx.Exec(`INSERT OR IGNORE INTO scans(did)
SELECT w.did FROM audit_wait w WHERE w.cluster=?
AND NOT EXISTS (SELECT 1 FROM pending p WHERE p.cluster=w.cluster AND p.did=w.did)`, l.id); err != nil {
					return err
				}
			}
			for _, query := range []string{
				`INSERT OR IGNORE INTO pending
SELECT o.cluster,o.did FROM observed_items o WHERE o.cluster=? AND
(NOT EXISTS (SELECT 1 FROM items i WHERE i.cluster=o.cluster AND i.rkey=o.rkey AND i.did=o.did)
 OR NOT EXISTS (SELECT 1 FROM published p WHERE p.cluster=o.cluster AND p.did=o.did))`,
				`INSERT OR IGNORE INTO pending
SELECT i.cluster,i.did FROM items i WHERE i.cluster=? AND NOT EXISTS
(SELECT 1 FROM observed_items o WHERE o.cluster=i.cluster AND o.rkey=i.rkey AND o.did=i.did)`,
				`INSERT OR IGNORE INTO pending
SELECT cluster,did FROM published WHERE cluster=? EXCEPT SELECT cluster,did FROM observed_items`,
				`DELETE FROM items WHERE cluster=? AND NOT EXISTS
(SELECT 1 FROM observed_items o WHERE o.cluster=items.cluster AND o.rkey=items.rkey AND o.did=items.did)`,
				`INSERT OR IGNORE INTO items(cluster,did,rkey) SELECT cluster,did,rkey FROM observed_items WHERE cluster=?`,
			} {
				if _, err := tx.Exec(query, l.id); err != nil {
					return err
				}
			}
		}
		_, err = tx.Exec("DROP TABLE observed_items")
		return err
	})
}

func (l *managedList) nextDueChange(ctx context.Context, removalsOnly bool) (did string, include bool, err error) {
	remFlag := 0
	if removalsOnly {
		remFlag = 1
	}
	if l.kind == kindCapensis {
		err = l.svc.QueryRowContext(ctx, nextCapensisChange, l.targetPDS, l.id, l.svc.owner, remFlag).Scan(&did, &include)
		return did, include, err
	}
	incTargets := 0
	if l.includeTargets {
		incTargets = 1
	}
	err = l.svc.QueryRowContext(ctx, nextFollowChange, l.id, l.threshold, l.svc.owner, incTargets, remFlag).Scan(&did, &include)
	return did, include, err
}

func (l *managedList) publishOne(ctx context.Context, removalsOnly bool) error {
	if err := l.ensureMetadata(ctx); err != nil {
		return err
	}
	if !l.listValidated {
		return sql.ErrNoRows
	}
	did, include, err := l.nextDueChange(ctx, removalsOnly)
	if err != nil {
		return err
	}
	if _, err = l.svc.ExecContext(ctx, "INSERT OR IGNORE INTO pending VALUES(?,?)", l.id, did); err != nil {
		return err
	}

	check := func(ctx context.Context) error {
		var eligible, ownerScanning bool
		if l.kind == kindCapensis {
			err := l.svc.QueryRowContext(ctx, `SELECT ?1<>?2
AND NOT EXISTS(SELECT 1 FROM edges WHERE actor=?2 AND target=?1)
AND EXISTS(SELECT 1 FROM pds_members WHERE pds=?3 AND did=?1),
EXISTS(SELECT 1 FROM scans WHERE did=?2)`, did, l.svc.owner, l.targetPDS).Scan(&eligible, &ownerScanning)
			if err != nil {
				return err
			}
			if eligible != include || (include && ownerScanning) {
				return sql.ErrNoRows
			}
			return nil
		}
		incTargets := 0
		if l.includeTargets {
			incTargets = 1
		}
		err := l.svc.QueryRowContext(ctx, `SELECT ?1<>?2
AND NOT EXISTS(SELECT 1 FROM edges WHERE actor=?2 AND target=?1)
AND (
    (?5=1 AND EXISTS(SELECT 1 FROM cluster_targets WHERE cluster=?3 AND target=?1))
    OR ((?5=1 OR NOT EXISTS(SELECT 1 FROM cluster_targets WHERE cluster=?3 AND target=?1))
        AND (SELECT count(DISTINCT e.target) FROM qualifying_follows e JOIN cluster_targets c USING(target)
             WHERE c.cluster=?3 AND e.actor=?1)>=?4)
),
EXISTS(SELECT 1 FROM scans WHERE did=?2)`, did, l.svc.owner, l.id, l.threshold, incTargets).Scan(&eligible, &ownerScanning)
		if err != nil {
			return err
		}
		if eligible != include || (include && ownerScanning) {
			return sql.ErrNoRows
		}
		return nil
	}

	err = l.svc.withOwnerWrite(ctx, func() error {
		return l.svc.api.Reconcile(ctx, l.svc.store, palustre.Membership{
			Target:      l.id,
			ListURI:     l.listURI,
			DID:         did,
			Include:     include,
			BeforeWrite: check,
		})
	})
	if errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err != nil {
		retryErr := l.svc.transaction(ctx, func(tx *sql.Tx) error {
			var attempts int
			err := tx.QueryRow("SELECT attempts FROM retries WHERE cluster=? AND did=?", l.id, did).Scan(&attempts)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			_, err = tx.Exec("INSERT OR REPLACE INTO retries(cluster,did,due,attempts) VALUES(?,?,unixepoch()+?,?)",
				l.id, did, int64(palustre.MembershipRetryDelay(attempts).Seconds()), min(16, attempts+1))
			return err
		})
		return errors.Join(err, retryErr)
	}
	return l.svc.transaction(ctx, func(tx *sql.Tx) error {
		query := "DELETE FROM published WHERE cluster=? AND did=?"
		if include {
			query = "INSERT OR IGNORE INTO published VALUES(?,?)"
		}
		if _, err := tx.Exec(query, l.id, did); err != nil {
			return err
		}
		if _, err := tx.Exec("DELETE FROM retries WHERE cluster=? AND did=?", l.id, did); err != nil {
			return err
		}
		if _, err := tx.Exec("DELETE FROM audit_wait WHERE cluster=? AND did=?", l.id, did); err != nil {
			return err
		}
		_, err := tx.Exec("DELETE FROM pending WHERE cluster=? AND did=?", l.id, did)
		return err
	})
}

// publishStep enforces global removal priority across ALL managed lists:
// 1. First, drain any due removal (owner exclusion, unfollow, block, PDS departure) from any list.
// 2. Only when no list has a due removal, publish one addition in round-robin order.
func (a *Service) publishStep(ctx context.Context, lists []*managedList, rrCursor *int) (didWork bool) {
	if len(lists) == 0 {
		return false
	}
	// Pass 1: Global priority for removals across every list.
	for _, l := range lists {
		err := l.publishOne(ctx, true)
		if err == nil {
			return true
		}
		if !errors.Is(err, sql.ErrNoRows) {
			slog.Warn("list removal failed", "list", l.id, "kind", l.kind, "error", err)
		}
	}
	// Pass 2: Round-robin additions across lists so one large list never starves others.
	n := len(lists)
	start := *rrCursor % n
	for offset := 0; offset < n; offset++ {
		idx := (start + offset) % n
		l := lists[idx]
		err := l.publishOne(ctx, false)
		if err == nil {
			*rrCursor = (idx + 1) % n
			return true
		}
		if !errors.Is(err, sql.ErrNoRows) {
			slog.Warn("list reconciliation failed", "list", l.id, "kind", l.kind, "error", err)
		}
	}
	return false
}

func (a *Service) publishLoop(ctx context.Context, lists []*managedList) {
	if len(lists) == 0 {
		return
	}
	var nextAudit time.Time
	var auditDelay time.Duration
	rrCursor := 0
	for ctx.Err() == nil {
		palustre.HealthProgress(ctx)
		if !time.Now().Before(nextAudit) {
			if err := a.auditMembers(ctx, lists); err != nil {
				slog.Warn("list-item inventory", "error", err)
				auditDelay = palustre.ScanRetryDelay(auditDelay, a.rescanInterval)
				nextAudit = time.Now().Add(auditDelay)
			} else {
				auditDelay = 0
				nextAudit = time.Now().Add(a.rescanInterval)
			}
		}
		if !a.publishStep(ctx, lists, &rrCursor) {
			palustre.Pause(ctx, time.Second)
		}
	}
}

func (a *Service) describeError(err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprint(err)
}
