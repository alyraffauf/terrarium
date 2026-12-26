package terrarium

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
)

type store struct {
	*sql.DB
	readDB       *sql.DB
	pacer        *palustre.WritePacer
	writeTxCount *atomic.Uint64
}

func (s store) reader() *sql.DB {
	if s.readDB != nil {
		return s.readDB
	}
	return s.DB
}

func (s store) transaction(ctx context.Context, fn func(*sql.Tx) error) error {
	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		txSeconds.Observe(elapsed.Seconds())
		if s.pacer != nil {
			s.pacer.Observe(elapsed)
		}
	}()
	if s.writeTxCount != nil {
		s.writeTxCount.Add(1)
	}
	tx, err := s.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func configureStore(tx *sql.Tx, owner string, followTargets map[string]bool, pdsTargets map[string]bool) error {
	var bound string
	err := tx.QueryRow("SELECT owner FROM binding").Scan(&bound)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.Exec("INSERT INTO binding VALUES(?)", owner)
	} else if err == nil && bound != owner {
		return fmt.Errorf("database belongs to %s", bound)
	}
	if err != nil {
		return err
	}
	for did := range followTargets {
		if _, err = tx.Exec(`INSERT INTO verification_first_pass(target,started)
SELECT ?1,unixepoch() WHERE NOT EXISTS(SELECT 1 FROM watched WHERE target=?1)`, did); err != nil {
			return err
		}
		if _, err = tx.Exec(`INSERT OR IGNORE INTO partial_targets SELECT did,? FROM pages
WHERE did<>? AND NOT EXISTS(SELECT 1 FROM watched WHERE target=?)`, did, owner, did); err != nil {
			return err
		}
	}
	if _, err = tx.Exec("DELETE FROM watched"); err != nil {
		return err
	}
	for did := range followTargets {
		if _, err = tx.Exec("INSERT INTO watched VALUES(?)", did); err != nil {
			return err
		}
		if _, err = tx.Exec("INSERT OR IGNORE INTO discovery_schedule(target,backlinks) VALUES(?,0),(?,1)", did, did); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(`
DELETE FROM verification_first_pass WHERE target NOT IN (SELECT target FROM watched);
DELETE FROM discovery_schedule WHERE target NOT IN (SELECT target FROM watched);
DELETE FROM discovery_cursors WHERE target NOT IN (SELECT target FROM watched);
DELETE FROM scanning;
DELETE FROM pds_checking;
DELETE FROM staged WHERE actor NOT IN (SELECT owner FROM binding) AND target NOT IN (SELECT target FROM watched);
DELETE FROM missing_keys WHERE target NOT IN (SELECT target FROM watched);
DELETE FROM hints WHERE target NOT IN (SELECT target FROM watched);
DELETE FROM edges WHERE actor NOT IN (SELECT owner FROM binding) AND target NOT IN (SELECT target FROM watched);
`); err != nil {
		return err
	}
	// Clean out PDS roster/member rows for PDSes no longer configured.
	if len(pdsTargets) == 0 {
		if _, err = tx.Exec("DELETE FROM pds_roster; DELETE FROM pds_members; DELETE FROM pds_checks;"); err != nil {
			return err
		}
		return nil
	}
	rows, err := tx.Query("SELECT DISTINCT pds FROM pds_roster UNION SELECT DISTINCT pds FROM pds_members")
	if err != nil {
		return err
	}
	var stale []string
	for rows.Next() {
		var pds string
		if err := rows.Scan(&pds); err != nil {
			rows.Close()
			return err
		}
		if !pdsTargets[pds] {
			stale = append(stale, pds)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, pds := range stale {
		if _, err = tx.Exec("DELETE FROM pds_roster WHERE pds=?", pds); err != nil {
			return err
		}
		if _, err = tx.Exec("DELETE FROM pds_members WHERE pds=?", pds); err != nil {
			return err
		}
	}
	return nil
}

func (s store) MemberKeys(ctx context.Context, listID, did string) ([]string, error) {
	rows, err := s.QueryContext(ctx, "SELECT rkey FROM items WHERE cluster=? AND did=? ORDER BY rkey", listID, did)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}

func (s store) RememberMember(ctx context.Context, listID, did, key string) error {
	_, err := s.ExecContext(ctx, "INSERT OR REPLACE INTO items VALUES(?,?,?)", listID, did, key)
	return err
}

func (s store) ForgetMember(ctx context.Context, listID, key string) error {
	_, err := s.ExecContext(ctx, "DELETE FROM items WHERE cluster=? AND rkey=?", listID, key)
	return err
}

// ownerFollowSnapshot returns the verified set of accounts followed by owner
// when the owner's own follow inventory is not currently dirty. Returns ok=false
// while an owner scan is pending so callers like Cordata can fall back safely.
func (s store) ownerFollowSnapshot(ctx context.Context, owner string) (follows map[string]bool, ok bool, err error) {
	var ownerScanning bool
	if err := s.reader().QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM scans WHERE did=?)", owner).Scan(&ownerScanning); err != nil {
		return nil, false, err
	}
	if ownerScanning {
		return nil, false, nil
	}
	rows, err := s.reader().QueryContext(ctx, "SELECT DISTINCT target FROM edges WHERE actor=?", owner)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	follows = map[string]bool{owner: true}
	for rows.Next() {
		var target string
		if err := rows.Scan(&target); err != nil {
			return nil, false, err
		}
		follows[target] = true
	}
	return follows, true, rows.Err()
}

// wakeBroadcaster lets any number of sleeping workers (such as quiet Cordata
// posts) wake immediately when the owner follows a new account.
type wakeBroadcaster struct {
	mu sync.Mutex
	ch chan struct{}
}

func (w *wakeBroadcaster) current() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.ch == nil {
		w.ch = make(chan struct{})
	}
	return w.ch
}

func (w *wakeBroadcaster) notify() {
	w.mu.Lock()
	if w.ch != nil {
		close(w.ch)
		w.ch = make(chan struct{})
	}
	w.mu.Unlock()
}

func (w *wakeBroadcaster) pause(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	ch := w.current()
	resume := palustre.HealthWait(ctx)
	defer resume()
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-ch:
		return true
	case <-timer.C:
		return true
	}
}

// publishTracker coalesces database changes per managed list so publishLoop
// sleeps while idle and only re-queries lists whose inputs actually changed.
// Callers must capture a dirty snapshot before reading SQLite and only call
// markClean with that generation after both removal and addition queries report
// no work; writers must call mark* strictly after committing to SQLite.
type publishTracker struct {
	mu     sync.Mutex
	allIDs []string
	dirty  map[string]uint64
	clean  map[string]uint64
	ch     chan struct{}
}

func (p *publishTracker) init(listIDs []string) {
	p.mu.Lock()
	p.allIDs = append([]string(nil), listIDs...)
	p.dirty = make(map[string]uint64, len(listIDs))
	p.clean = make(map[string]uint64, len(listIDs))
	for _, id := range listIDs {
		p.dirty[id] = 1
	}
	p.wakeLocked()
	p.mu.Unlock()
}

func (p *publishTracker) wakeLocked() {
	if p.ch != nil {
		close(p.ch)
		p.ch = make(chan struct{})
	}
}

func (p *publishTracker) markAll() {
	p.mu.Lock()
	if len(p.allIDs) > 0 {
		for _, id := range p.allIDs {
			p.dirty[id]++
		}
		p.wakeLocked()
	}
	p.mu.Unlock()
}

func (p *publishTracker) markLists(ids ...string) {
	if len(ids) == 0 {
		return
	}
	p.mu.Lock()
	changed := false
	for _, id := range ids {
		if _, ok := p.dirty[id]; ok {
			p.dirty[id]++
			changed = true
		}
	}
	if changed {
		p.wakeLocked()
	}
	p.mu.Unlock()
}

func (p *publishTracker) dirtySnapshot() map[string]uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out map[string]uint64
	for _, id := range p.allIDs {
		if g := p.dirty[id]; g != p.clean[id] {
			if out == nil {
				out = make(map[string]uint64, len(p.allIDs))
			}
			out[id] = g
		}
	}
	return out
}

func (p *publishTracker) markClean(id string, generation uint64) {
	p.mu.Lock()
	if p.dirty[id] == generation {
		p.clean[id] = generation
	}
	p.mu.Unlock()
}

func (p *publishTracker) wait(ctx context.Context, timeout time.Duration) bool {
	p.mu.Lock()
	for _, id := range p.allIDs {
		if p.dirty[id] != p.clean[id] {
			p.mu.Unlock()
			return ctx.Err() == nil
		}
	}
	if timeout <= 0 {
		p.mu.Unlock()
		return ctx.Err() == nil
	}
	if p.ch == nil {
		p.ch = make(chan struct{})
	}
	ch := p.ch
	p.mu.Unlock()

	resume := palustre.HealthWait(ctx)
	defer resume()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-ch:
		return true
	case <-timer.C:
		return true
	}
}
