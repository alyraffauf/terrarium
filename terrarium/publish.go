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
// and Helix (include_targets=0). Removals and additions use separate queries so
// global removal priority avoids computing full eligible sets across all lists.
const nextFollowRemove = `
WITH candidates(did) AS (
    SELECT did FROM published WHERE cluster=?1
    UNION
    SELECT did FROM pending WHERE cluster=?1
),
unblocked(did) AS (
    SELECT did FROM candidates
    EXCEPT
    SELECT w.did FROM audit_wait w JOIN scans s ON s.did=w.did WHERE w.cluster=?1
)
SELECT c.did FROM unblocked c
WHERE (c.did=?3
       OR EXISTS (SELECT 1 FROM edges e WHERE e.target=c.did AND e.actor=?3)
       OR NOT (
           (?4=1 AND EXISTS (SELECT 1 FROM cluster_targets t WHERE t.cluster=?1 AND t.target=c.did))
           OR ((?4=1 OR NOT EXISTS (SELECT 1 FROM cluster_targets t WHERE t.cluster=?1 AND t.target=c.did))
               AND (SELECT count(DISTINCT e.target) FROM qualifying_follows e JOIN cluster_targets t USING(target)
                    WHERE t.cluster=?1 AND e.actor=c.did) >= ?2)
       ))
  AND NOT EXISTS (SELECT 1 FROM retries r WHERE r.cluster=?1 AND r.did=c.did AND r.due>unixepoch())
ORDER BY (EXISTS (SELECT 1 FROM cluster_targets t WHERE t.cluster=?1 AND t.target=c.did)) DESC, c.did LIMIT 1`

const nextFollowAdd = `
WITH watched(target) AS (SELECT target FROM cluster_targets WHERE cluster=?1),
eligible(did) AS (
    SELECT target FROM watched WHERE ?4=1 AND target<>?3
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.target=watched.target AND e.actor=?3)
    UNION
    SELECT q.actor AS did FROM qualifying_follows q JOIN cluster_targets t USING(target)
    WHERE t.cluster=?1 AND q.actor<>?3
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.target=q.actor AND e.actor=?3)
      AND (?4=1 OR NOT EXISTS (SELECT 1 FROM cluster_targets w WHERE w.cluster=?1 AND w.target=q.actor))
    GROUP BY q.actor HAVING count(DISTINCT q.target)>=?2
),
candidates(did) AS (
    SELECT did FROM eligible WHERE NOT EXISTS (SELECT 1 FROM published p WHERE p.cluster=?1 AND p.did=eligible.did)
    UNION
    SELECT p.did FROM pending p WHERE p.cluster=?1 AND p.did IN (SELECT did FROM eligible)
)
SELECT c.did FROM candidates c
WHERE NOT EXISTS (SELECT 1 FROM scans WHERE did=?3)
  AND NOT EXISTS (SELECT 1 FROM retries r WHERE r.cluster=?1 AND r.did=c.did AND r.due>unixepoch())
  AND NOT EXISTS (SELECT 1 FROM audit_wait w JOIN scans s ON s.did=w.did WHERE w.cluster=?1 AND w.did=c.did)
ORDER BY (EXISTS (SELECT 1 FROM cluster_targets t WHERE t.cluster=?1 AND t.target=c.did)) DESC, c.did LIMIT 1`

const nextCapensisRemove = `
WITH candidates(did) AS (
    SELECT did FROM published WHERE cluster=?2
    UNION
    SELECT did FROM pending WHERE cluster=?2
),
unblocked(did) AS (
    SELECT did FROM candidates
    EXCEPT
    SELECT w.did FROM audit_wait w JOIN pds_checks pc ON pc.did=w.did WHERE w.cluster=?2
)
SELECT c.did FROM unblocked c
WHERE (c.did=?3
       OR EXISTS (SELECT 1 FROM edges e WHERE e.target=c.did AND e.actor=?3)
       OR NOT EXISTS (SELECT 1 FROM pds_members m WHERE m.pds=?1 AND m.did=c.did))
  AND NOT EXISTS (SELECT 1 FROM retries r WHERE r.cluster=?2 AND r.did=c.did AND r.due>unixepoch())
ORDER BY c.did LIMIT 1`

const nextCapensisAdd = `
SELECT c.did FROM (
    SELECT m.did FROM pds_members m
    WHERE m.pds=?1 AND m.did<>?3
      AND NOT EXISTS (SELECT 1 FROM published p WHERE p.cluster=?2 AND p.did=m.did)
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.target=m.did AND e.actor=?3)
    UNION
    SELECT p.did FROM pending p
    WHERE p.cluster=?2 AND p.did<>?3
      AND EXISTS (SELECT 1 FROM pds_members m WHERE m.pds=?1 AND m.did=p.did)
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.target=p.did AND e.actor=?3)
) c
WHERE NOT EXISTS (SELECT 1 FROM scans WHERE did=?3)
  AND NOT EXISTS (SELECT 1 FROM retries r WHERE r.cluster=?2 AND r.did=c.did AND r.due>unixepoch())
  AND NOT EXISTS (SELECT 1 FROM audit_wait w JOIN pds_checks pc ON pc.did=w.did WHERE w.cluster=?2 AND w.did=c.did)
ORDER BY c.did LIMIT 1`

const unifiedEligibleCheck = `(
    EXISTS (SELECT 1 FROM cluster_rules r JOIN cluster_targets t USING(cluster) WHERE r.include_targets=1 AND t.target=%[1]s)
    OR EXISTS (
        SELECT 1 FROM cluster_rules r
        WHERE r.kind IN ('trifolium','helix')
          AND (r.include_targets=1 OR NOT EXISTS (SELECT 1 FROM cluster_targets w WHERE w.cluster=r.cluster AND w.target=%[1]s))
          AND (SELECT count(DISTINCT e.target) FROM qualifying_follows e JOIN cluster_targets t USING(target)
               WHERE t.cluster=r.cluster AND e.actor=%[1]s) >= r.threshold
    )
    OR EXISTS (SELECT 1 FROM cluster_rules r JOIN pds_members m ON m.pds=r.target_pds WHERE r.kind='capensis' AND m.did=%[1]s)
    OR EXISTS (SELECT 1 FROM post_members pm WHERE pm.did=%[1]s)
)`

var (
	nextUnifiedRemove = fmt.Sprintf(`
WITH candidates(did) AS (
    SELECT did FROM published WHERE cluster=?2
    UNION
    SELECT did FROM pending WHERE cluster=?2
)
SELECT c.did FROM candidates c
WHERE (
    c.did=?1
    OR EXISTS (SELECT 1 FROM edges e WHERE e.actor=?1 AND e.target=c.did)
    OR (
        NOT EXISTS (SELECT 1 FROM audit_wait w JOIN scans s ON s.did=w.did WHERE w.cluster=?2 AND w.did=c.did)
        AND NOT EXISTS (SELECT 1 FROM audit_wait w JOIN pds_checks pc ON pc.did=w.did WHERE w.cluster=?2 AND w.did=c.did)
        AND NOT EXISTS (SELECT 1 FROM post_scan_state WHERE complete=0)
        AND NOT EXISTS (SELECT 1 FROM post_uncertain u WHERE u.did=c.did)
        AND NOT %s
    )
)
  AND NOT EXISTS (SELECT 1 FROM retries r WHERE r.cluster=?2 AND r.did=c.did AND r.due>unixepoch())
ORDER BY (c.did=?1 OR EXISTS (SELECT 1 FROM edges e WHERE e.actor=?1 AND e.target=c.did)) DESC, c.did LIMIT 1`,
		fmt.Sprintf(unifiedEligibleCheck, "c.did"))

	unifiedBeforeWriteCheck = fmt.Sprintf(`SELECT ?1<>?2
AND NOT EXISTS (SELECT 1 FROM edges WHERE actor=?2 AND target=?1)
AND %s,
EXISTS (SELECT 1 FROM scans WHERE did=?2)`, fmt.Sprintf(unifiedEligibleCheck, "?1"))

	clearEligibleUnifiedAuditWait = fmt.Sprintf(`DELETE FROM audit_wait
WHERE cluster=?2
  AND did<>?1
  AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.actor=?1 AND e.target=audit_wait.did)
  AND %s`, fmt.Sprintf(unifiedEligibleCheck, "audit_wait.did"))
)

const nextUnifiedAdd = `
WITH eligible(did) AS (
    SELECT t.target AS did
    FROM cluster_rules r JOIN cluster_targets t USING(cluster)
    WHERE r.include_targets=1 AND t.target<>?1
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.actor=?1 AND e.target=t.target)
    UNION
    SELECT q.actor AS did
    FROM cluster_rules r
    JOIN cluster_targets t USING(cluster)
    JOIN qualifying_follows q USING(target)
    WHERE r.kind IN ('trifolium','helix') AND q.actor<>?1
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.actor=?1 AND e.target=q.actor)
      AND (r.include_targets=1 OR NOT EXISTS (SELECT 1 FROM cluster_targets w WHERE w.cluster=r.cluster AND w.target=q.actor))
    GROUP BY r.cluster, q.actor
    HAVING count(DISTINCT q.target) >= r.threshold
    UNION
    SELECT m.did
    FROM cluster_rules r JOIN pds_members m ON m.pds=r.target_pds
    WHERE r.kind='capensis' AND m.did<>?1
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.actor=?1 AND e.target=m.did)
    UNION
    SELECT pm.did
    FROM post_members pm
    WHERE pm.did<>?1
      AND NOT EXISTS (SELECT 1 FROM edges e WHERE e.actor=?1 AND e.target=pm.did)
),
candidates(did) AS (
    SELECT did FROM eligible WHERE NOT EXISTS (SELECT 1 FROM published p WHERE p.cluster=?2 AND p.did=eligible.did)
    UNION
    SELECT p.did FROM pending p WHERE p.cluster=?2 AND p.did IN (SELECT did FROM eligible)
)
SELECT c.did FROM candidates c
WHERE NOT EXISTS (SELECT 1 FROM scans WHERE did=?1)
  AND NOT EXISTS (SELECT 1 FROM retries r WHERE r.cluster=?2 AND r.did=c.did AND r.due>unixepoch())
  AND NOT EXISTS (SELECT 1 FROM audit_wait w JOIN scans s ON s.did=w.did WHERE w.cluster=?2 AND w.did=c.did)
  AND NOT EXISTS (SELECT 1 FROM audit_wait w JOIN pds_checks pc ON pc.did=w.did WHERE w.cluster=?2 AND w.did=c.did)
ORDER BY (EXISTS (SELECT 1 FROM cluster_rules r JOIN cluster_targets t USING(cluster) WHERE r.include_targets=1 AND t.target=c.did)) DESC, c.did LIMIT 1`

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
			if l.kind == kindUnified {
				if err := a.auditUnifiedList(tx, l.id); err != nil {
					return err
				}
				continue
			}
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

func (a *Service) auditUnifiedList(tx *sql.Tx, listID string) error {
	// Guard newly observed remote members until eligibility is verified across all rules.
	if _, err := tx.Exec(`INSERT OR IGNORE INTO audit_wait
SELECT DISTINCT cluster,did FROM observed_items WHERE cluster=?
EXCEPT SELECT cluster,did FROM published
EXCEPT SELECT cluster,did FROM pending`, listID); err != nil {
		return err
	}
	// Mark single-copy remote items confirmed present on the owner's PDS as
	// published directly so adopting a large list avoids thousands of redundant
	// per-item getRecord round-trips; multi-copy duplicates still go to pending.
	if _, err := tx.Exec(`INSERT OR IGNORE INTO published(cluster,did)
SELECT cluster,did FROM observed_items WHERE cluster=?
GROUP BY cluster,did HAVING count(*)=1`, listID); err != nil {
		return err
	}
	for _, query := range []string{
		`INSERT OR IGNORE INTO pending
SELECT cluster,did FROM observed_items WHERE cluster=?
GROUP BY cluster,did HAVING count(*)>1`,
		`INSERT OR IGNORE INTO pending
SELECT cluster,did FROM published WHERE cluster=? EXCEPT SELECT cluster,did FROM observed_items`,
		`DELETE FROM items WHERE cluster=? AND NOT EXISTS
(SELECT 1 FROM observed_items o WHERE o.cluster=items.cluster AND o.rkey=items.rkey AND o.did=items.did)`,
		`INSERT OR IGNORE INTO items(cluster,did,rkey) SELECT cluster,did,rkey FROM observed_items WHERE cluster=?`,
	} {
		if _, err := tx.Exec(query, listID); err != nil {
			return err
		}
	}
	_, err := a.reconcileUnifiedAuditWait(tx)
	return err
}

func (a *Service) reconcileUnifiedAuditWait(tx *sql.Tx) (bool, error) {
	var incompletePosts bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM post_scan_state WHERE complete=0)").Scan(&incompletePosts); err != nil {
		return false, err
	}
	if incompletePosts {
		return false, nil
	}
	res, err := tx.Exec(clearEligibleUnifiedAuditWait, a.owner, unifiedListID)
	if err != nil {
		return false, err
	}
	changed, _ := res.RowsAffected()
	if len(a.followTargets) > 0 {
		res, err := tx.Exec(`INSERT OR IGNORE INTO scans(did)
SELECT w.did FROM audit_wait w WHERE w.cluster=?
  AND NOT EXISTS (SELECT 1 FROM pending p WHERE p.cluster=w.cluster AND p.did=w.did)`, unifiedListID)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			changed += n
		}
	}
	if len(a.pdsTargets) > 0 {
		res, err := tx.Exec(`INSERT OR IGNORE INTO pds_checks(did)
SELECT w.did FROM audit_wait w WHERE w.cluster=?
  AND NOT EXISTS (SELECT 1 FROM pending p WHERE p.cluster=w.cluster AND p.did=w.did)`, unifiedListID)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			changed += n
		}
	}
	if len(a.followTargets) == 0 && len(a.pdsTargets) == 0 {
		res, err := tx.Exec("DELETE FROM audit_wait WHERE cluster=?", unifiedListID)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			changed += n
		}
	}
	return changed > 0, nil
}

// syncPostMembers persists one Cordata post's verified reactor snapshot into
// SQLite when Terrarium is publishing to a single unified output list.
func (a *Service) syncPostMembers(ctx context.Context, postURI string, members, uncertain map[string]bool, complete bool) error {
	dirty := false
	err := a.transaction(ctx, func(tx *sql.Tx) error {
		var tracked bool
		if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM post_scan_state WHERE post_uri=?)", postURI).Scan(&tracked); err != nil || !tracked {
			return err
		}
		for did := range members {
			res, err := tx.Exec("INSERT OR IGNORE INTO post_members(post_uri,did) VALUES(?,?)", postURI, did)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				dirty = true
			}
		}
		if complete {
			existing, err := queryStringSet(tx, "SELECT did FROM post_members WHERE post_uri=?", postURI)
			if err != nil {
				return err
			}
			for did := range existing {
				if !members[did] && !uncertain[did] {
					if _, err := tx.Exec("DELETE FROM post_members WHERE post_uri=? AND did=?", postURI, did); err != nil {
						return err
					}
					dirty = true
				}
			}
		}
		prevUncertain, err := queryStringSet(tx, "SELECT did FROM post_uncertain WHERE post_uri=?", postURI)
		if err != nil {
			return err
		}
		for did := range prevUncertain {
			if !uncertain[did] {
				if _, err := tx.Exec("DELETE FROM post_uncertain WHERE post_uri=? AND did=?", postURI, did); err != nil {
					return err
				}
				dirty = true
			}
		}
		for did := range uncertain {
			if !prevUncertain[did] {
				if _, err := tx.Exec("INSERT OR IGNORE INTO post_uncertain(post_uri,did) VALUES(?,?)", postURI, did); err != nil {
					return err
				}
				dirty = true
			}
		}
		if complete {
			res, err := tx.Exec("UPDATE post_scan_state SET complete=1 WHERE post_uri=? AND complete=0", postURI)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				dirty = true
			}
		}
		auditChanged, err := a.reconcileUnifiedAuditWait(tx)
		if err != nil {
			return err
		}
		if auditChanged {
			dirty = true
		}
		return nil
	})
	if err == nil && dirty {
		a.markClusterPublishDirty(unifiedListID)
	}
	return err
}

func (a *Service) markAllPublishDirty() {
	a.publish.markAll()
}

func (a *Service) markTargetPublishDirty(target string) {
	a.publish.markLists(a.targetClusters[target]...)
}

func (a *Service) markPDSPublishDirty(pds string) {
	a.publish.markLists(a.pdsClusters[pds]...)
}

func (a *Service) markClusterPublishDirty(clusterID string) {
	a.publish.markLists(clusterID)
}

func (l *managedList) nextDueChange(ctx context.Context, include bool) (did string, err error) {
	if l.kind == kindUnified {
		query := nextUnifiedRemove
		if include {
			query = nextUnifiedAdd
		}
		err = l.svc.reader().QueryRowContext(ctx, query, l.svc.owner, l.id).Scan(&did)
		return did, err
	}
	if l.kind == kindCapensis {
		query := nextCapensisRemove
		if include {
			query = nextCapensisAdd
		}
		err = l.svc.reader().QueryRowContext(ctx, query, l.targetPDS, l.id, l.svc.owner).Scan(&did)
		return did, err
	}
	incTargets := 0
	if l.includeTargets {
		incTargets = 1
	}
	query := nextFollowRemove
	if include {
		query = nextFollowAdd
	}
	err = l.svc.reader().QueryRowContext(ctx, query, l.id, l.threshold, l.svc.owner, incTargets).Scan(&did)
	return did, err
}

func (l *managedList) publishOne(ctx context.Context, include bool) error {
	if err := l.ensureMetadata(ctx); err != nil {
		return err
	}
	if !l.listValidated {
		return sql.ErrNoRows
	}
	did, err := l.nextDueChange(ctx, include)
	if err != nil {
		return err
	}
	if _, err = l.svc.ExecContext(ctx, "INSERT OR IGNORE INTO pending VALUES(?,?)", l.id, did); err != nil {
		return err
	}

	check := func(ctx context.Context) error {
		var eligible, ownerScanning bool
		if l.kind == kindUnified {
			err := l.svc.reader().QueryRowContext(ctx, unifiedBeforeWriteCheck, did, l.svc.owner).Scan(&eligible, &ownerScanning)
			if err != nil {
				return err
			}
			if eligible != include || (include && ownerScanning) {
				return sql.ErrNoRows
			}
			return nil
		}
		if l.kind == kindCapensis {
			err := l.svc.reader().QueryRowContext(ctx, `SELECT ?1<>?2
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
		err := l.svc.reader().QueryRowContext(ctx, `SELECT ?1<>?2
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
	didWork, _ = a.publishLists(ctx, lists, rrCursor, nil)
	return didWork
}

func (a *Service) publishLists(ctx context.Context, lists []*managedList, rrCursor *int, dirty map[string]uint64) (didWork, hadError bool) {
	if len(lists) == 0 {
		return false, false
	}
	failed := make(map[string]bool)
	// Pass 1: Global priority for removals across every eligible list.
	for _, l := range lists {
		if dirty != nil {
			if _, ok := dirty[l.id]; !ok {
				continue
			}
		}
		err := l.publishOne(ctx, false)
		if err == nil {
			return true, false
		}
		if !errors.Is(err, sql.ErrNoRows) {
			slog.Warn("list removal failed", "list", l.id, "kind", l.kind, "error", err)
			failed[l.id] = true
			hadError = true
		}
	}
	// Pass 2: Round-robin additions across lists so one large list never starves others.
	n := len(lists)
	start := *rrCursor % n
	for offset := 0; offset < n; offset++ {
		idx := (start + offset) % n
		l := lists[idx]
		if dirty != nil {
			if _, ok := dirty[l.id]; !ok {
				continue
			}
		}
		err := l.publishOne(ctx, true)
		if err == nil {
			*rrCursor = (idx + 1) % n
			return true, false
		}
		if !errors.Is(err, sql.ErrNoRows) {
			slog.Warn("list reconciliation failed", "list", l.id, "kind", l.kind, "error", err)
			failed[l.id] = true
			hadError = true
		}
	}
	if dirty != nil {
		for _, l := range lists {
			gen, ok := dirty[l.id]
			if !ok {
				continue
			}
			// If ensureMetadata failed, l.nextDescription was backed off so the
			// loop will re-dirty this list when the metadata retry window expires.
			if !failed[l.id] || !l.listValidated {
				a.publish.markClean(l.id, gen)
			}
		}
	}
	return false, hadError
}

func (a *Service) markDueMetadataAndRetries(ctx context.Context, lists []*managedList, now time.Time, lastRetryUnix *int64) {
	for _, l := range lists {
		if !now.Before(l.nextDescription) {
			a.markClusterPublishDirty(l.id)
		}
	}
	nowUnix := now.Unix()
	if nowUnix <= *lastRetryUnix {
		return
	}
	rows, err := a.reader().QueryContext(ctx, "SELECT DISTINCT cluster FROM retries WHERE due>? AND due<=?", *lastRetryUnix, nowUnix)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("check due publish retries", "error", err)
		}
		return
	}
	defer rows.Close()
	for rows.Next() {
		var cluster string
		if err := rows.Scan(&cluster); err != nil {
			return
		}
		a.markClusterPublishDirty(cluster)
	}
	if rows.Err() == nil {
		*lastRetryUnix = nowUnix
	}
}

func (a *Service) publishDirtyStep(ctx context.Context, lists []*managedList, rrCursor *int, lastRetryUnix *int64) (didWork, hadError bool) {
	a.markDueMetadataAndRetries(ctx, lists, time.Now(), lastRetryUnix)
	dirty := a.publish.dirtySnapshot()
	if len(dirty) == 0 {
		return false, false
	}
	return a.publishLists(ctx, lists, rrCursor, dirty)
}

func (a *Service) nextPublishWait(ctx context.Context, lists []*managedList, now, nextAudit time.Time, lastRetryUnix int64) time.Duration {
	const maxIdleWait = time.Minute
	wait := maxIdleWait
	clamp := func(until time.Time) {
		if until.IsZero() {
			return
		}
		d := until.Sub(now)
		if d < wait {
			wait = d
		}
	}
	clamp(nextAudit)
	for _, l := range lists {
		clamp(l.nextDescription)
	}
	var nextRetry sql.NullInt64
	if err := a.reader().QueryRowContext(ctx, "SELECT min(due) FROM retries WHERE due>?", lastRetryUnix).Scan(&nextRetry); err == nil && nextRetry.Valid {
		clamp(time.Unix(nextRetry.Int64, 0))
	}
	if wait < 0 {
		return 0
	}
	return wait
}

func (a *Service) publishLoop(ctx context.Context, lists []*managedList) {
	if len(lists) == 0 {
		return
	}
	var nextAudit time.Time
	var auditDelay time.Duration
	lastRetryUnix := time.Now().Unix()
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
				a.markAllPublishDirty()
			}
		}
		didWork, hadError := a.publishDirtyStep(ctx, lists, &rrCursor, &lastRetryUnix)
		if didWork {
			continue
		}
		if hadError {
			palustre.Pause(ctx, time.Second)
			continue
		}
		wait := a.nextPublishWait(ctx, lists, time.Now(), nextAudit, lastRetryUnix)
		a.publish.wait(ctx, wait)
	}
}

func (a *Service) describeError(err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprint(err)
}
