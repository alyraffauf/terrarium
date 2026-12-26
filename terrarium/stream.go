package terrarium

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/alyraffauf/terrarium/palustre"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

const (
	streamBatchMaxEvents   = 256
	streamBatchFlushWindow = 500 * time.Millisecond
	streamTargetFlushDelay = 100 * time.Millisecond
)

func (a *Service) prepareStream(ctx context.Context) error {
	return a.transaction(ctx, func(tx *sql.Tx) error {
		var active string
		err := tx.QueryRow("SELECT endpoint FROM stream_progress WHERE id=1").Scan(&active)
		if errors.Is(err, sql.ErrNoRows) {
			var missed bool
			if err = tx.QueryRow("SELECT (EXISTS(SELECT 1 FROM cursor) OR EXISTS(SELECT 1 FROM edges) OR EXISTS(SELECT 1 FROM pds_members)) AND NOT EXISTS(SELECT 1 FROM cursor WHERE endpoint=?)", a.stream).Scan(&missed); err != nil {
				return err
			}
			if _, err = tx.Exec("INSERT INTO stream_progress(id,endpoint,cursor_us) VALUES(1,?,?)", a.stream, time.Now().Add(-time.Minute).UnixMicro()); err != nil {
				return err
			}
			if missed {
				return a.scheduleStreamRecovery(tx)
			}
		} else if err != nil {
			return err
		} else if active != a.stream {
			if _, err := tx.Exec("UPDATE stream_progress SET endpoint=? WHERE id=1", a.stream); err != nil {
				return err
			}
			return a.scheduleStreamRecovery(tx)
		}
		_, err = tx.Exec(dirtyScan, a.owner)
		return err
	})
}

func (a *Service) resumeStream(ctx context.Context) (int64, error) {
	var cursor, timestamp int64
	err := a.QueryRowContext(ctx, `SELECT coalesce((SELECT seq FROM cursor WHERE endpoint=?),0),cursor_us FROM stream_progress WHERE id=1`, a.stream).Scan(&cursor, &timestamp)
	if err != nil || cursor > 0 {
		return cursor, err
	}
	if timestamp > 0 {
		return timestamp - 5_000_000, nil
	}
	return time.Now().Add(-time.Minute).UnixMicro(), nil
}

func (a *Service) scheduleStreamRecovery(tx *sql.Tx) error {
	if _, err := tx.Exec(`
DELETE FROM cursor;
UPDATE scans SET version=version+1,attempts=0,due=0;
INSERT OR IGNORE INTO scans(did) SELECT DISTINCT actor FROM edges;
INSERT OR IGNORE INTO scans(did) SELECT DISTINCT did FROM hints;
DELETE FROM hints;
UPDATE discovery_schedule SET due=0,generation=generation+1,cursor='',turn=0,retrying=0,retry_seconds=0;
DELETE FROM discovery_cursors;
UPDATE inventory_schedule SET due=0 WHERE id=1;
INSERT OR IGNORE INTO pds_checks(did) SELECT DISTINCT did FROM pds_members;
`); err != nil {
		return err
	}
	_, err := tx.Exec(dirtyScan, a.owner)
	return err
}

func (a *Service) resetStream(ctx context.Context) error {
	return a.transaction(ctx, func(tx *sql.Tx) error {
		if err := a.scheduleStreamRecovery(tx); err != nil {
			return err
		}
		_, err := tx.Exec("UPDATE stream_progress SET cursor_us=? WHERE id=1", time.Now().Add(-time.Minute).UnixMicro())
		return err
	})
}

func (a *Service) signalBackfill() {
	select {
	case a.wakeBackfill <- struct{}{}:
	default:
	}
}

func (a *Service) listen(ctx context.Context) {
	var delay time.Duration
	for ctx.Err() == nil {
		started := time.Now()
		seq, err := a.resumeStream(ctx)
		if err == nil {
			err = a.streamBatched(ctx, seq)
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, palustre.ErrStreamGap) {
			recovery := a.resetStream(ctx)
			if recovery == nil {
				a.signalBackfill()
				a.signalPDSScan()
			} else {
				err = errors.Join(err, recovery)
			}
		}
		delay = palustre.StreamRetryDelay(delay, time.Since(started))
		slog.Warn("reconnecting Jetstream", "error", err, "retry_in", delay)
		if !palustre.Pause(ctx, delay) {
			return
		}
	}
}

func (a *Service) streamBatched(ctx context.Context, seq int64) error {
	batch := make([]palustre.Event, 0, streamBatchMaxEvents)
	lastFlush := time.Now()
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := a.ingestBatch(ctx, batch)
		batch = batch[:0]
		lastFlush = time.Now()
		return err
	}
	err := palustre.Stream(ctx, a.stream, seq, func(raw []byte) error {
		event, classifyErr := palustre.ClassifyFrame(raw)
		if classifyErr != nil {
			return classifyErr
		}
		if event.Kind == "info" && !event.Recover {
			return nil
		}
		if a.streamFrames != nil {
			a.streamFrames.Add(1)
		}
		batch = append(batch, event)
		immediate := event.Recover || event.Kind == "sync" || event.Payload.Did == a.owner
		watchedTarget := event.Kind == "commit" && event.Payload.Collection == followCollection && a.followTargets[event.FollowSubject]
		if immediate || len(batch) >= streamBatchMaxEvents ||
			(watchedTarget && time.Since(lastFlush) >= streamTargetFlushDelay) ||
			time.Since(lastFlush) >= streamBatchFlushWindow {
			return flush()
		}
		return nil
	})
	if flushErr := flush(); flushErr != nil && err == nil {
		return flushErr
	}
	return err
}

func (a *Service) ingest(ctx context.Context, raw []byte) error {
	event, err := palustre.ClassifyFrame(raw)
	if err != nil {
		return err
	}
	if event.Kind == "info" && !event.Recover {
		return nil
	}
	if a.streamFrames != nil {
		a.streamFrames.Add(1)
	}
	return a.ingestBatch(ctx, []palustre.Event{event})
}

func (a *Service) ingestBatch(ctx context.Context, events []palustre.Event) error {
	if len(events) == 0 {
		return nil
	}
	recoveryScheduled := false
	ownerTouched := false
	dirtyTargets := map[string]bool{}
	err := a.transaction(ctx, func(tx *sql.Tx) error {
		var initialSeq int64
		if err := tx.QueryRow("SELECT coalesce((SELECT seq FROM cursor WHERE endpoint=?),0)", a.stream).Scan(&initialSeq); err != nil {
			return err
		}
		maxSeq := initialSeq
		var maxTimeUS int64
		hasTime := false

		for _, event := range events {
			if event.Kind == "info" && !event.Recover {
				continue
			}
			p := event.Payload
			if p.Seq <= maxSeq {
				continue
			}
			if p.Did == a.owner {
				ownerTouched = true
			}
			switch {
			case event.Recover:
				if err := a.scheduleStreamRecovery(tx); err != nil {
					return err
				}
				recoveryScheduled = true
			case event.MalformedFollow:
				if err := a.recoverFollowEvent(tx, event); err != nil {
					return err
				}
			case event.Kind == "commit" && p.Collection == followCollection:
				if err := a.applyFollowEvent(tx, event, dirtyTargets); err != nil {
					return err
				}
			case event.Kind == "sync":
				if _, err := tx.Exec(dirtyScan, p.Did); err != nil {
					return err
				}
				if err := a.queueKnownPDSCheck(tx, p.Did); err != nil {
					return err
				}
			case event.Kind == "account" || event.Kind == "identity":
				known, err := a.knownActor(tx, p.Did)
				if err != nil {
					return err
				}
				if known {
					if _, err := tx.Exec(dirtyScan, p.Did); err != nil {
						return err
					}
				}
				if err := a.queueKnownPDSCheck(tx, p.Did); err != nil {
					return err
				}
			}
			if !event.Recover {
				ts := event.Witnessed.UnixMicro()
				if !hasTime || ts > maxTimeUS {
					maxTimeUS = ts
					hasTime = true
				}
			}
			maxSeq = p.Seq
		}
		if maxSeq == initialSeq {
			return nil
		}
		if hasTime {
			if _, err := tx.Exec(`INSERT INTO stream_progress(id,endpoint,cursor_us) VALUES(1,?,?)
ON CONFLICT(id) DO UPDATE SET cursor_us=CASE WHEN ?=0 THEN excluded.cursor_us ELSE max(cursor_us,excluded.cursor_us) END`,
				a.stream, maxTimeUS, initialSeq); err != nil {
				return err
			}
		}
		_, err := tx.Exec("INSERT OR REPLACE INTO cursor VALUES(?,?)", a.stream, maxSeq)
		return err
	})
	if err == nil {
		if recoveryScheduled {
			a.signalBackfill()
			a.signalPDSScan()
		}
		if ownerTouched {
			a.ownerWake.notify()
			a.markAllPublishDirty()
		} else {
			for target := range dirtyTargets {
				a.markTargetPublishDirty(target)
			}
		}
	}
	return err
}

func (a *Service) queueKnownPDSCheck(tx *sql.Tx, did string) error {
	if len(a.pdsTargets) == 0 {
		return nil
	}
	_, err := tx.Exec(`INSERT INTO pds_checks(did) SELECT ?1
WHERE EXISTS(SELECT 1 FROM pds_roster WHERE did=?1) OR EXISTS(SELECT 1 FROM pds_members WHERE did=?1)
ON CONFLICT(did) DO UPDATE SET version=version+1,attempts=0,due=0`, did)
	return err
}

func (a *Service) knownActor(tx *sql.Tx, did string) (bool, error) {
	if did == a.owner {
		return true, nil
	}
	var known bool
	err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM edges WHERE actor=?1)
OR EXISTS(SELECT 1 FROM hints WHERE did=?1)
OR EXISTS(SELECT 1 FROM scans WHERE did=?1)`, did).Scan(&known)
	return known, err
}

func (a *Service) recoverFollowEvent(tx *sql.Tx, event palustre.Event) error {
	p := event.Payload
	known, err := a.knownActor(tx, p.Did)
	if err != nil || !known {
		return err
	}
	if _, err := syntax.ParseRecordKey(p.Rkey); err == nil {
		if _, err := tx.Exec("DELETE FROM hints WHERE did=? AND rkey=?", p.Did, p.Rkey); err != nil {
			return err
		}
	} else if _, err := tx.Exec("DELETE FROM hints WHERE did=?", p.Did); err != nil {
		return err
	}
	_, err = tx.Exec(dirtyScan, p.Did)
	return err
}

func (a *Service) applyFollowEvent(tx *sql.Tx, event palustre.Event, dirtyTargets map[string]bool) error {
	p := event.Payload
	if p.Operation == "create" && !a.followTargets[event.FollowSubject] && p.Did != a.owner {
		var tracked bool
		err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM edges WHERE actor=?1 AND rkey=?2)
OR EXISTS(SELECT 1 FROM hints WHERE did=?1 AND rkey=?2)
OR EXISTS(SELECT 1 FROM scans WHERE did=?1)`, p.Did, p.Rkey).Scan(&tracked)
		if err != nil || !tracked {
			return err
		}
	}
	if _, err := tx.Exec("DELETE FROM hints WHERE did=? AND rkey=?", p.Did, p.Rkey); err != nil {
		return err
	}
	var removedTarget string
	if err := tx.QueryRow("DELETE FROM edges WHERE actor=? AND rkey=? RETURNING target", p.Did, p.Rkey).Scan(&removedTarget); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var insertedTarget string
	if p.Operation != "delete" && (a.followTargets[event.FollowSubject] || p.Did == a.owner) {
		if _, err := tx.Exec("INSERT INTO edges VALUES(?,?,?)", p.Did, p.Rkey, event.FollowSubject); err != nil {
			return err
		}
		insertedTarget = event.FollowSubject
	}
	if removedTarget != insertedTarget {
		if removedTarget != "" {
			dirtyTargets[removedTarget] = true
		}
		if insertedTarget != "" {
			dirtyTargets[insertedTarget] = true
		}
	}
	_, err := tx.Exec("UPDATE scans SET version=version+1,attempts=0,due=0 WHERE did=?", p.Did)
	return err
}
