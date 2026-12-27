package terrarium

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/xrpc"
)

type pdsRosterEntry struct {
	Active   bool
	Status   string
	AuditDue int64
}

type pdsRosterChange struct {
	DID      string
	Active   bool
	Status   string
	AuditDue int64
}

type pdsRosterDiff struct {
	Upserts    []pdsRosterChange
	Removals   []string
	Departures []string
}

func (diff pdsRosterDiff) empty() bool {
	return len(diff.Upserts) == 0 && len(diff.Removals) == 0 && len(diff.Departures) == 0
}

func needsPDSRosterCheck(previous map[string]pdsRosterEntry, did string, active bool, status string, nowUnix int64) bool {
	prev, exists := previous[did]
	if !exists {
		return true
	}
	return prev.Active != active || prev.Status != status || prev.AuditDue <= nowUnix
}

func nextPDSAuditDue(pds, did string, now time.Time, interval time.Duration) int64 {
	if interval <= 0 {
		interval = defaultPDSAuditInterval
	}
	seconds := max(int64(1), int64(interval/time.Second))
	base := seconds / 2
	spread := seconds - base
	if spread <= 1 {
		return now.Unix() + seconds
	}
	sum := sha256.Sum256([]byte(pds + "\n" + did))
	offset := int64(binary.BigEndian.Uint64(sum[:8]) % uint64(spread))
	return now.Unix() + base + offset
}

func diffPDSRoster(pds string, previous, scanned map[string]pdsRosterEntry, members []string, now time.Time, auditInterval time.Duration) pdsRosterDiff {
	nowUnix := now.Unix()
	var diff pdsRosterDiff
	for did, current := range scanned {
		if !needsPDSRosterCheck(previous, did, current.Active, current.Status, nowUnix) {
			continue
		}
		diff.Upserts = append(diff.Upserts, pdsRosterChange{
			DID:      did,
			Active:   current.Active,
			Status:   current.Status,
			AuditDue: nextPDSAuditDue(pds, did, now, auditInterval),
		})
	}
	departed := map[string]bool{}
	for did := range previous {
		if _, present := scanned[did]; !present {
			diff.Removals = append(diff.Removals, did)
			departed[did] = true
		}
	}
	for _, did := range members {
		if _, present := scanned[did]; !present {
			departed[did] = true
		}
	}
	for did := range departed {
		diff.Departures = append(diff.Departures, did)
	}
	slices.SortFunc(diff.Upserts, func(a, b pdsRosterChange) int {
		if a.DID < b.DID {
			return -1
		}
		if a.DID > b.DID {
			return 1
		}
		return 0
	})
	slices.Sort(diff.Removals)
	slices.Sort(diff.Departures)
	return diff
}

func (a *Service) signalPDSScan() {
	select {
	case a.wakePDSScan <- struct{}{}:
	default:
	}
}

func (a *Service) loadPDSRoster(ctx context.Context, pds string) (map[string]pdsRosterEntry, error) {
	rows, err := a.reader().QueryContext(ctx, "SELECT did,active,status,audit_due FROM pds_roster WHERE pds=?", pds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	roster := map[string]pdsRosterEntry{}
	for rows.Next() {
		var did, status string
		var active int64
		var auditDue int64
		if err := rows.Scan(&did, &active, &status, &auditDue); err != nil {
			return nil, err
		}
		roster[did] = pdsRosterEntry{Active: active != 0, Status: status, AuditDue: auditDue}
	}
	return roster, rows.Err()
}

func (a *Service) loadPDSMembers(ctx context.Context, pds string) ([]string, error) {
	rows, err := a.reader().QueryContext(ctx, "SELECT did FROM pds_members WHERE pds=?", pds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var members []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, err
		}
		members = append(members, did)
	}
	return members, rows.Err()
}

// scanPDSRoster runs one diff-based listRepos pass for a watched PDS.
// Unchanged rosters produce zero verification jobs and zero SQLite writes.
// A failed page never treats omitted accounts as departures.
func (a *Service) scanPDSRoster(ctx context.Context, pds string, now time.Time) (int, error) {
	previous, err := a.loadPDSRoster(ctx, pds)
	if err != nil {
		return 0, err
	}
	members, err := a.loadPDSMembers(ctx, pds)
	if err != nil {
		return 0, err
	}
	// Ensure any known member not yet in the persisted roster gets queued even if the scan fails mid-way.
	var unrostered []string
	for _, did := range members {
		if _, ok := previous[did]; !ok {
			unrostered = append(unrostered, did)
		}
	}
	queued := 0
	if len(unrostered) > 0 {
		if err := a.enqueuePDSChecks(ctx, unrostered); err != nil {
			return 0, err
		}
		queued += len(unrostered)
	}

	nowUnix := now.Unix()
	scanned := make(map[string]pdsRosterEntry, len(previous))
	client := &xrpc.Client{Host: pds, Client: a.http}
	err = palustre.WalkPages(func(cursor string) (*string, error) {
		if !a.pacer.YieldBackfill(ctx) {
			return nil, ctx.Err()
		}
		palustre.HealthProgress(ctx)
		page, err := atproto.SyncListRepos(ctx, client, cursor, 1000)
		if err != nil {
			return nil, err
		}
		var pageChanged []string
		for _, repo := range page.Repos {
			if repo == nil {
				continue
			}
			active := repo.Active == nil || *repo.Active
			status := ""
			if repo.Status != nil {
				status = *repo.Status
			}
			scanned[repo.Did] = pdsRosterEntry{Active: active, Status: status}
			if needsPDSRosterCheck(previous, repo.Did, active, status, nowUnix) {
				pageChanged = append(pageChanged, repo.Did)
			}
		}
		if len(pageChanged) > 0 {
			if err := a.enqueuePDSChecks(ctx, pageChanged); err != nil {
				return nil, err
			}
			queued += len(pageChanged)
		}
		return page.Cursor, nil
	})
	if err != nil {
		return queued, err
	}

	diff := diffPDSRoster(pds, previous, scanned, members, now, a.pdsAuditInterval)
	if diff.empty() {
		return queued, nil
	}
	err = a.transaction(ctx, func(tx *sql.Tx) error {
		for _, change := range diff.Upserts {
			active := 0
			if change.Active {
				active = 1
			}
			if _, err := tx.Exec(`INSERT OR REPLACE INTO pds_roster(pds,did,active,status,audit_due) VALUES(?,?,?,?,?)`,
				pds, change.DID, active, change.Status, change.AuditDue); err != nil {
				return err
			}
		}
		for _, did := range diff.Removals {
			if _, err := tx.Exec("DELETE FROM pds_roster WHERE pds=? AND did=?", pds, did); err != nil {
				return err
			}
		}
		for _, did := range diff.Departures {
			if _, err := tx.Exec(`INSERT INTO pds_checks(did) VALUES(?) ON CONFLICT(did) DO UPDATE SET version=version+1,attempts=0,due=0`, did); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return queued, err
	}
	return queued + len(diff.Departures), nil
}

func (a *Service) enqueuePDSChecks(ctx context.Context, dids []string) error {
	if len(dids) == 0 {
		return nil
	}
	return a.transaction(ctx, func(tx *sql.Tx) error {
		for _, did := range dids {
			if _, err := tx.Exec(`INSERT INTO pds_checks(did) VALUES(?) ON CONFLICT(did) DO UPDATE SET version=version+1,attempts=0,due=0`, did); err != nil {
				return err
			}
		}
		return nil
	})
}

func (a *Service) scanPDSesLoop(ctx context.Context, pdses []string) {
	if len(pdses) == 0 {
		return
	}
	var retryDelay time.Duration
	for ctx.Err() == nil {
		palustre.HealthProgress(ctx)
		if !a.pacer.YieldBackfill(ctx) {
			return
		}
		failed := false
		for _, pds := range pdses {
			if ctx.Err() != nil {
				return
			}
			queued, err := a.scanPDSRoster(ctx, pds, time.Now())
			if err != nil {
				slog.Warn("PDS roster scan failed", "pds", pds, "error", err)
				failed = true
			} else if queued > 0 {
				slog.Info("PDS roster diff queued checks", "pds", pds, "queued", queued)
			}
		}
		delay := a.pdsRescanInterval
		if failed {
			retryDelay = palustre.ScanRetryDelay(retryDelay, a.pdsRescanInterval)
			delay = retryDelay
		} else {
			retryDelay = 0
		}
		resume := palustre.HealthWait(ctx)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			resume()
			return
		case <-timer.C:
		case <-a.wakePDSScan:
			timer.Stop()
		}
		resume()
	}
}

type pdsCheckJob struct {
	did      string
	version  int64
	attempts int
}

func (a *Service) claimPDSCheck(ctx context.Context) (j pdsCheckJob, err error) {
	err = a.transaction(ctx, func(tx *sql.Tx) error {
		err := tx.QueryRow(`SELECT did,version,attempts FROM pds_checks
WHERE due<=unixepoch() AND did NOT IN (SELECT did FROM pds_checking)
ORDER BY due,rowid LIMIT 1`).Scan(&j.did, &j.version, &j.attempts)
		if err != nil {
			return err
		}
		_, err = tx.Exec("INSERT INTO pds_checking VALUES(?)", j.did)
		return err
	})
	return
}

func (a *Service) verifyPDSCheck(ctx context.Context, pdses []string) error {
	if len(pdses) == 0 {
		return sql.ErrNoRows
	}
	j, err := a.claimPDSCheck(ctx)
	if err != nil {
		return err
	}
	defer a.ExecContext(context.WithoutCancel(ctx), "DELETE FROM pds_checking WHERE did=?", j.did)

	doc, _, resolveErr := a.api.CachedDID(ctx, j.did)
	// Confirm active membership against each watched PDS.
	belongs := map[string]bool{}
	var checkErr error
	for _, pds := range pdses {
		if resolveErr == nil && doc.PDS != pds {
			belongs[pds] = false
			continue
		}
		release := a.acquireHost(pds)
		if release == nil {
			// Host busy/cooling down: retry promptly without incrementing attempts.
			_, retryErr := a.ExecContext(ctx, "UPDATE pds_checks SET due=unixepoch()+2 WHERE did=? AND version=?", j.did, j.version)
			return retryErr
		}
		client := &xrpc.Client{Host: pds, Client: palustre.ObserveRateLimits(a.http, func(until time.Time) { a.coolHost(pds, until) })}
		active, err := palustre.RepoActive(ctx, a.api.PDSVerificationClient(client), j.did)
		release()
		if palustre.XRPCCode(err, "RepoNotFound") || palustre.XRPCCode(err, "RepoDeactivated") || palustre.XRPCCode(err, "RepoTakendown") {
			belongs[pds] = false
			continue
		}
		if err != nil {
			checkErr = errors.Join(checkErr, fmt.Errorf("%s: %w", pds, err))
			continue
		}
		if !active {
			belongs[pds] = false
			continue
		}
		if resolveErr != nil {
			checkErr = errors.Join(checkErr, resolveErr)
			continue
		}
		belongs[pds] = true
	}

	if checkErr != nil {
		delay := int(palustre.VerificationRetryDelay(j.attempts).Seconds())
		_, retryErr := a.ExecContext(ctx, "UPDATE pds_checks SET attempts=min(6,attempts+1),due=unixepoch()+? WHERE did=? AND version=?", delay, j.did, j.version)
		a.api.VerificationDeferred.Add(1)
		slog.Warn("PDS account check deferred", "did", j.did, "retry_seconds", delay, "error", checkErr)
		return retryErr
	}
	if j.attempts > 0 {
		a.api.VerificationRecovered.Add(1)
	}
	pdsChecksCompleted.Inc()
	dirtyPDSes := map[string]bool{}
	dirtyClusters := map[string]bool{}
	err = a.transaction(ctx, func(tx *sql.Tx) error {
		var current int64
		if err := tx.QueryRow("SELECT version FROM pds_checks WHERE did=?", j.did).Scan(&current); err != nil {
			return err
		}
		if current != j.version {
			return nil
		}
		for pds, member := range belongs {
			var res sql.Result
			var err error
			if member {
				res, err = tx.Exec("INSERT OR IGNORE INTO pds_members(pds,did) VALUES(?,?)", pds, j.did)
			} else {
				res, err = tx.Exec("DELETE FROM pds_members WHERE pds=? AND did=?", pds, j.did)
			}
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil {
				return err
			} else if n > 0 {
				dirtyPDSes[pds] = true
			}
		}
		clearedAudit, err := queryStringSet(tx, `DELETE FROM audit_wait
WHERE did=?1 AND (cluster LIKE 'capensis:%' OR (cluster='unified' AND NOT EXISTS (SELECT 1 FROM scans WHERE did=?1)))
RETURNING cluster`, j.did)
		if err != nil {
			return err
		}
		for cluster := range clearedAudit {
			dirtyClusters[cluster] = true
		}
		_, err = tx.Exec("DELETE FROM pds_checks WHERE did=?", j.did)
		return err
	})
	if err == nil {
		for pds := range dirtyPDSes {
			a.markPDSPublishDirty(pds)
		}
		for cluster := range dirtyClusters {
			a.markClusterPublishDirty(cluster)
		}
	}
	return err
}
