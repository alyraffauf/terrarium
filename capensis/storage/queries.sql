-- name: GetState :one
SELECT * FROM sync_state WHERE id=1;
-- name: InitializeCursor :exec
UPDATE sync_state SET cursor_us=? WHERE id=1 AND cursor_us=0;
-- name: SaveCheckpoint :exec
UPDATE sync_state SET cursor_us=MAX(cursor_us,CAST(sqlc.arg(cursor_us) AS INTEGER)),
 stream_seq=CASE WHEN CAST(sqlc.arg(seq) AS INTEGER)>0 AND (sqlc.arg(endpoint)<>stream_endpoint OR CAST(sqlc.arg(seq) AS INTEGER)>stream_seq) THEN CAST(sqlc.arg(seq) AS INTEGER) ELSE stream_seq END,
 stream_endpoint=CASE WHEN CAST(sqlc.arg(seq) AS INTEGER)>0 AND (sqlc.arg(endpoint)<>stream_endpoint OR CAST(sqlc.arg(seq) AS INTEGER)>stream_seq) THEN sqlc.arg(endpoint) ELSE stream_endpoint END WHERE id=1;
-- name: DirtyFollows :exec
UPDATE sync_state SET follow_version=follow_version+1 WHERE id=1;
-- name: ResetStream :exec
UPDATE sync_state SET stream_seq=0,stream_endpoint='',cursor_us=?,follow_version=follow_version+1,rescan_requested=1 WHERE id=1;
-- name: RecoverStream :exec
UPDATE sync_state SET stream_seq=CASE WHEN CAST(sqlc.arg(stream_seq) AS INTEGER)>0 AND (sqlc.arg(stream_endpoint)<>stream_endpoint OR CAST(sqlc.arg(stream_seq) AS INTEGER)>stream_seq) THEN CAST(sqlc.arg(stream_seq) AS INTEGER) ELSE stream_seq END,stream_endpoint=CASE WHEN CAST(sqlc.arg(stream_seq) AS INTEGER)>0 AND (sqlc.arg(stream_endpoint)<>stream_endpoint OR CAST(sqlc.arg(stream_seq) AS INTEGER)>stream_seq) THEN sqlc.arg(stream_endpoint) ELSE stream_endpoint END,invalid_frame=sqlc.arg(invalid_frame),rescan_requested=1,follow_version=follow_version+1 WHERE id=1;
-- name: TakeRescan :one
UPDATE sync_state SET rescan_requested=0 WHERE id=1 AND rescan_requested=1 RETURNING id;
-- name: ApplyFollowVersion :exec
UPDATE sync_state SET follow_applied=? WHERE id=1;
-- name: GetBinding :one
SELECT value FROM metadata WHERE key=?;
-- name: SetBinding :exec
INSERT OR IGNORE INTO metadata(key,value) VALUES(?,?);
-- name: GetList :one
SELECT list_uri FROM targets WHERE pds=?;
-- name: BindList :exec
INSERT INTO targets(pds,list_uri) VALUES(?,?) ON CONFLICT(pds) DO NOTHING;
-- name: GetListTarget :one
SELECT pds FROM targets WHERE list_uri=?;
-- name: EnqueueEvent :exec
INSERT INTO pending(did,ready,local_work) VALUES(sqlc.arg(did),0,1) ON CONFLICT(did) DO UPDATE SET generation=generation+1,ready=0,attempts=0,local_work=MAX(local_work,excluded.local_work);
-- name: QueueScan :exec
INSERT INTO pending(did,ready,local_work) VALUES(?,unixepoch(),1) ON CONFLICT(did) DO UPDATE SET generation=generation+1,local_work=1;
-- name: QueueMembers :exec
INSERT INTO pending(did,ready,local_work) SELECT DISTINCT did,unixepoch(),1 FROM list_members WHERE pds=? ON CONFLICT(did) DO UPDATE SET generation=generation+1,local_work=1;
-- name: NextJob :one
SELECT did,generation,attempts FROM pending WHERE ready<=? ORDER BY ready,did LIMIT 1;
-- name: FinishJob :exec
DELETE FROM pending WHERE did=? AND generation=?;
-- name: RetryJob :exec
UPDATE pending SET attempts=attempts+1,ready=? WHERE did=? AND generation=?;
-- name: MemberKeys :many
SELECT rkey FROM list_members WHERE pds=? AND did=? ORDER BY rkey;
-- name: RememberMember :exec
INSERT INTO list_members(pds,did,rkey) VALUES(?,?,?) ON CONFLICT(pds,rkey) DO UPDATE SET did=excluded.did;
-- name: ForgetMember :exec
DELETE FROM list_members WHERE pds=? AND rkey=?;
-- name: IsFollowed :one
SELECT EXISTS(SELECT 1 FROM follows WHERE did=?);
-- name: ClearNewFollows :exec
DELETE FROM new_follows;
-- name: AddNewFollow :exec
INSERT INTO new_follows(did) VALUES(?);
-- name: QueueFollowChanges :exec
INSERT INTO pending(did,local_work)
SELECT did,1 FROM (SELECT did FROM follows EXCEPT SELECT did FROM new_follows)
UNION SELECT did,1 FROM (SELECT did FROM new_follows EXCEPT SELECT did FROM follows) WHERE true
ON CONFLICT(did) DO UPDATE SET generation=generation+1,ready=0,attempts=0,local_work=MAX(local_work,excluded.local_work);
-- name: ClearFollows :exec
DELETE FROM follows;
-- name: ReplaceFollows :exec
INSERT INTO follows SELECT did FROM new_follows;

-- name: PendingCount :one
SELECT COUNT(*) FROM pending;

-- name: ReadyJobs :many
SELECT did,generation,attempts FROM pending WHERE local_work=sqlc.arg(local_work) AND ready<=unixepoch() ORDER BY ready,did LIMIT sqlc.arg(max_jobs);

-- name: JobStillCurrent :one
SELECT EXISTS(
 SELECT 1 FROM pending JOIN sync_state ON sync_state.id=1
 WHERE pending.did=sqlc.arg(did) AND pending.generation=sqlc.arg(generation)
 AND follow_applied=follow_version
 AND EXISTS(SELECT 1 FROM follows WHERE follows.did=pending.did)=CAST(sqlc.arg(followed) AS INTEGER)
);

-- name: IsLocalAccount :one
SELECT EXISTS(SELECT 1 FROM list_members WHERE list_members.did=sqlc.arg(did) UNION ALL SELECT 1 FROM pending WHERE pending.did=sqlc.arg(did) AND local_work=1);

-- name: PruneNetworkJobs :execrows
DELETE FROM pending WHERE did IN (SELECT pending.did FROM pending WHERE pending.local_work=0 LIMIT 2000);

-- name: RosterByPDS :many
SELECT did,active,status,audit_due FROM pds_roster WHERE pds=?;

-- name: UpsertRosterEntry :exec
INSERT INTO pds_roster(pds,did,active,status,audit_due) VALUES(?,?,?,?,?)
ON CONFLICT(pds,did) DO UPDATE SET active=excluded.active,status=excluded.status,audit_due=excluded.audit_due;

-- name: DeleteRosterEntry :exec
DELETE FROM pds_roster WHERE pds=? AND did=?;

-- name: UnrosteredMembers :many
SELECT DISTINCT m.did FROM list_members m
WHERE m.pds=? AND NOT EXISTS (SELECT 1 FROM pds_roster r WHERE r.pds=m.pds AND r.did=m.did);

-- name: MembersByPDS :many
SELECT DISTINCT did FROM list_members WHERE pds=?;

-- name: HasMemberRecord :one
SELECT EXISTS(SELECT 1 FROM list_members WHERE pds=? AND did=? AND rkey=?);

-- name: MemberKeyCount :one
SELECT COUNT(*) FROM list_members WHERE pds=? AND did=?;

