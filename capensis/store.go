package capensis

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/alyraffauf/terrarium/capensis/storage"
	"github.com/alyraffauf/terrarium/internal/followers"
	"github.com/alyraffauf/terrarium/palustre"
)

type store struct {
	conn         *sql.DB
	queries      *storage.Queries
	writeTxCount atomic.Uint64
}
type job struct {
	DID        string
	Generation int64
	Attempts   int
}

func openStore(path string) (*store, error) {
	db, err := palustre.OpenSQLite(context.Background(), path)
	if err != nil {
		return nil, err
	}
	if err = migrate(db); err != nil {
		db.Close()
		return nil, err
	}
	return &store{conn: db, queries: storage.New(db)}, nil
}

func (db *store) transaction(ctx context.Context, apply func(*storage.Queries) error) error {
	db.writeTxCount.Add(1)
	tx, err := db.conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = apply(db.queries.WithTx(tx)); err != nil {
		return err
	}
	return tx.Commit()
}

func (db *store) bindList(ctx context.Context, target Target, owner string) (string, error) {
	uris, err := db.bindLists(ctx, []Target{target}, owner)
	if err != nil {
		return "", err
	}
	return uris[0], nil
}
func (db *store) bindLists(ctx context.Context, targets []Target, owner string) ([]string, error) {
	var uris []string
	err := db.transaction(ctx, func(queries *storage.Queries) error {
		var err error
		uris, err = planLists(ctx, queries, targets, owner)
		if err != nil {
			return err
		}
		for i, target := range targets {
			if err := queries.BindList(ctx, storage.BindListParams{Pds: target.PDS, ListUri: uris[i]}); err != nil {
				return fmt.Errorf("bind %s to %s: %w", target.PDS, uris[i], err)
			}
		}
		return nil
	})
	return uris, err
}

func planLists(ctx context.Context, queries *storage.Queries, targets []Target, owner string) ([]string, error) {
	uris := make([]string, 0, len(targets))
	seen := make(map[string]bool, len(targets))
	for _, target := range targets {
		saved, err := queries.GetList(ctx, target.PDS)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		uri := target.ListURI
		if saved != "" {
			if uri != "" && uri != saved {
				return nil, fmt.Errorf("%s is already bound to %s", target.PDS, saved)
			}
			uri = saved
		}
		if uri == "" {
			uri = "at://" + owner + "/" + listCollection + "/" + recordKey(target.PDS)
		}
		boundTarget, err := queries.GetListTarget(ctx, uri)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if seen[uri] || (boundTarget != "" && boundTarget != target.PDS) {
			return nil, fmt.Errorf("list %s is already bound to another target", uri)
		}
		seen[uri] = true
		uris = append(uris, uri)
	}
	return uris, nil
}

func (db *store) bind(ctx context.Context, key, value string) error {
	return db.transaction(ctx, func(queries *storage.Queries) error {
		if err := queries.SetBinding(ctx, storage.SetBindingParams{Key: key, Value: value}); err != nil {
			return err
		}
		saved, err := queries.GetBinding(ctx, key)
		if err != nil {
			return err
		}
		if saved != value {
			return fmt.Errorf("database belongs to a different %s (%s); use a separate database", key, saved)
		}
		return nil
	})
}
func (db *store) Owner(ctx context.Context) (string, error) {
	return db.queries.GetBinding(ctx, "owner")
}
func (db *store) initializeCursor(ctx context.Context) error {
	return db.queries.InitializeCursor(ctx, time.Now().Add(-time.Minute).UnixMicro())
}
func (db *store) takeRescan(ctx context.Context) (bool, error) {
	_, err := db.queries.TakeRescan(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// Event work and its checkpoint commit together, including follow invalidation.
func (db *store) Ingest(ctx context.Context, did string, position followers.Checkpoint, followChanged bool) error {
	return db.ingestBatch(ctx, []followers.StreamWrite{{Candidate: did, Position: position, FollowChanged: followChanged}})
}

func (db *store) ingestBatch(ctx context.Context, batch []followers.StreamWrite) error {
	return db.transaction(ctx, func(queries *storage.Queries) error {
		var position followers.Checkpoint
		for _, event := range batch {
			if event.FollowChanged {
				if err := queries.DirtyFollows(ctx); err != nil {
					return err
				}
			}
			if event.Candidate != "" {
				if err := queries.EnqueueEvent(ctx, event.Candidate); err != nil {
					return err
				}
			}
			// A batch comes from a single connection. Replayed events can overlap.
			position.Endpoint = event.Position.Endpoint
			position.Seq = max(position.Seq, event.Position.Seq)
			position.TimeUS = max(position.TimeUS, event.Position.TimeUS)
		}
		return queries.SaveCheckpoint(ctx, storage.SaveCheckpointParams{CursorUs: position.TimeUS, Seq: position.Seq, Endpoint: position.Endpoint})
	})
}
func (db *store) ResumeCursor(ctx context.Context, endpoint string) (int64, error) {
	state, err := db.queries.GetState(ctx)
	if err != nil {
		return 0, err
	}
	if palustre.StreamEndpointsEqual(state.StreamEndpoint, endpoint) && state.StreamSeq > 0 {
		return state.StreamSeq, nil
	}
	return max(0, state.CursorUs-5_000_000), nil
}
func (db *store) ResetStream(ctx context.Context) error {
	return db.queries.ResetStream(ctx, time.Now().Add(-time.Minute).UnixMicro())
}
func (db *store) RecoverStream(ctx context.Context, endpoint string, seq int64, frame string) error {
	return db.queries.RecoverStream(ctx, storage.RecoverStreamParams{StreamSeq: seq, StreamEndpoint: endpoint, InvalidFrame: frame})
}
func (db *store) next(ctx context.Context) (job, error) {
	row, err := db.queries.NextJob(ctx, time.Now().Unix())
	return job{DID: row.Did, Generation: row.Generation, Attempts: int(row.Attempts)}, err
}
func (db *store) finish(ctx context.Context, work job) error {
	// A newer event must survive a request that was already in flight.
	return db.queries.FinishJob(ctx, storage.FinishJobParams{Did: work.DID, Generation: work.Generation})
}
func (db *store) retry(ctx context.Context, work job) error {
	delay := palustre.MembershipRetryDelay(work.Attempts)
	return db.queries.RetryJob(ctx, storage.RetryJobParams{Did: work.DID, Generation: work.Generation, Ready: time.Now().Add(delay).Unix()})
}
func (db *store) queueScan(ctx context.Context, did string) error {
	return db.queries.QueueScan(ctx, did)
}
func (db *store) queueMembers(ctx context.Context, pds string) error {
	return db.queries.QueueMembers(ctx, pds)
}
func (db *store) MemberKeys(ctx context.Context, pds, did string) ([]string, error) {
	return db.queries.MemberKeys(ctx, storage.MemberKeysParams{Pds: pds, Did: did})
}
func (db *store) RememberMember(ctx context.Context, pds, did, key string) error {
	return db.queries.RememberMember(ctx, storage.RememberMemberParams{Pds: pds, Did: did, Rkey: key})
}
func (db *store) ForgetMember(ctx context.Context, pds, key string) error {
	return db.queries.ForgetMember(ctx, storage.ForgetMemberParams{Pds: pds, Rkey: key})
}
func (db *store) isFollowed(ctx context.Context, did string) (bool, error) {
	return db.queries.IsFollowed(ctx, did)
}
func (db *store) FollowVersions(ctx context.Context) (version, applied int64, err error) {
	state, err := db.queries.GetState(ctx)
	return state.FollowVersion, state.FollowApplied, err
}

func (db *store) ApplyFollowSnapshot(ctx context.Context, version int64, follows map[string]bool) error {
	return db.transaction(ctx, func(queries *storage.Queries) error {
		state, err := queries.GetState(ctx)
		if err != nil {
			return err
		}
		if state.FollowVersion != version {
			return followers.ErrSnapshotSuperseded
		}
		if err := queries.ClearNewFollows(ctx); err != nil {
			return err
		}
		for did := range follows {
			if err := queries.AddNewFollow(ctx, did); err != nil {
				return err
			}
		}
		if err := queries.QueueFollowChanges(ctx); err != nil {
			return err
		}
		if err := queries.ClearFollows(ctx); err != nil {
			return err
		}
		if err := queries.ReplaceFollows(ctx); err != nil {
			return err
		}
		if err := queries.ClearNewFollows(ctx); err != nil {
			return err
		}
		return queries.ApplyFollowVersion(ctx, version)
	})
}

func (db *store) rosterByPDS(ctx context.Context, pds string) (map[string]rosterEntry, error) {
	rows, err := db.queries.RosterByPDS(ctx, pds)
	if err != nil {
		return nil, err
	}
	entries := make(map[string]rosterEntry, len(rows))
	for _, row := range rows {
		entries[row.Did] = rosterEntry{
			Active:   row.Active != 0,
			Status:   row.Status,
			AuditDue: row.AuditDue,
		}
	}
	return entries, nil
}

func (db *store) queueScans(ctx context.Context, dids []string) error {
	if len(dids) == 0 {
		return nil
	}
	return db.transaction(ctx, func(queries *storage.Queries) error {
		for _, did := range dids {
			if err := queries.QueueScan(ctx, did); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *store) applyRosterDiff(ctx context.Context, pds string, diff rosterDiff) error {
	if diff.empty() {
		return nil
	}
	return db.transaction(ctx, func(queries *storage.Queries) error {
		for _, entry := range diff.Upserts {
			var active int64
			if entry.Active {
				active = 1
			}
			if err := queries.UpsertRosterEntry(ctx, storage.UpsertRosterEntryParams{
				Pds:      pds,
				Did:      entry.DID,
				Active:   active,
				Status:   entry.Status,
				AuditDue: entry.AuditDue,
			}); err != nil {
				return err
			}
		}
		for _, did := range diff.Removals {
			if err := queries.DeleteRosterEntry(ctx, storage.DeleteRosterEntryParams{Pds: pds, Did: did}); err != nil {
				return err
			}
		}
		for _, did := range diff.Departures {
			if err := queries.QueueScan(ctx, did); err != nil {
				return err
			}
		}
		return nil
	})
}

type inventoryEntry struct {
	pds, did, key string
}

func (db *store) recordInventoryPage(ctx context.Context, entries []inventoryEntry) error {
	if len(entries) == 0 {
		return nil
	}
	var toRemember []inventoryEntry
	queueSet := make(map[string]bool)
	var toQueue []string
	for _, entry := range entries {
		exists, err := db.queries.HasMemberRecord(ctx, storage.HasMemberRecordParams{Pds: entry.pds, Did: entry.did, Rkey: entry.key})
		if err != nil {
			return err
		}
		if !exists {
			toRemember = append(toRemember, entry)
			if !queueSet[entry.did] {
				queueSet[entry.did] = true
				toQueue = append(toQueue, entry.did)
			}
			continue
		}
		count, err := db.queries.MemberKeyCount(ctx, storage.MemberKeyCountParams{Pds: entry.pds, Did: entry.did})
		if err != nil {
			return err
		}
		if count > 1 && !queueSet[entry.did] {
			queueSet[entry.did] = true
			toQueue = append(toQueue, entry.did)
		}
	}
	if len(toRemember) == 0 && len(toQueue) == 0 {
		return nil
	}
	return db.transaction(ctx, func(queries *storage.Queries) error {
		for _, entry := range toRemember {
			if err := queries.RememberMember(ctx, storage.RememberMemberParams{Pds: entry.pds, Did: entry.did, Rkey: entry.key}); err != nil {
				return err
			}
		}
		for _, did := range toQueue {
			if err := queries.QueueScan(ctx, did); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *store) Close() error { return db.conn.Close() }
