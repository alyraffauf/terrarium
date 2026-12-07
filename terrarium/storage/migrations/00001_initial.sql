-- +goose Up
CREATE TABLE binding(owner TEXT PRIMARY KEY);
CREATE TABLE stream_progress(id INTEGER PRIMARY KEY CHECK(id=1), endpoint TEXT NOT NULL, cursor_us INTEGER NOT NULL DEFAULT 0);
CREATE TABLE cursor(endpoint TEXT PRIMARY KEY, seq INTEGER NOT NULL);
CREATE TABLE inventory_schedule(id INTEGER PRIMARY KEY CHECK(id=1), due INTEGER NOT NULL DEFAULT 0);
INSERT OR IGNORE INTO inventory_schedule(id) VALUES(1);

-- Shared follow graph & verification queue (serves both Helix and Trifolium).
CREATE TABLE watched(target TEXT PRIMARY KEY);
CREATE TABLE cluster_targets(cluster TEXT NOT NULL, target TEXT NOT NULL, PRIMARY KEY(cluster, target));
CREATE INDEX cluster_targets_by_target ON cluster_targets(target, cluster);

CREATE TABLE edges(actor TEXT NOT NULL, rkey TEXT NOT NULL, target TEXT NOT NULL, PRIMARY KEY(actor, rkey));
CREATE INDEX by_target ON edges(target, actor);

CREATE TABLE record_checks(actor TEXT NOT NULL, rkey TEXT NOT NULL, checked INTEGER NOT NULL, PRIMARY KEY(actor, rkey));
CREATE INDEX record_checks_oldest ON record_checks(checked);

CREATE TABLE follower_blocks(target TEXT NOT NULL, actor TEXT NOT NULL, PRIMARY KEY(target, actor));
CREATE VIEW qualifying_follows AS
SELECT e.* FROM edges e
WHERE NOT EXISTS (SELECT 1 FROM follower_blocks b WHERE b.target=e.target AND b.actor=e.actor);

CREATE TABLE scans(
    did TEXT PRIMARY KEY,
    version INTEGER NOT NULL DEFAULT 1,
    due INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    continuation INTEGER NOT NULL DEFAULT 0,
    queued INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX scans_ready ON scans(due);
CREATE INDEX scans_lane_ready ON scans(continuation, due);

CREATE TABLE hints(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    did TEXT NOT NULL,
    rkey TEXT NOT NULL,
    target TEXT NOT NULL,
    due INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    queued INTEGER NOT NULL DEFAULT 0,
    UNIQUE(did, rkey, target)
);
CREATE INDEX hints_ready ON hints(due, id);
CREATE INDEX hints_actor_target ON hints(did, target);
CREATE INDEX first_pass_hints ON hints(target, due, id) WHERE attempts=0;

CREATE TABLE scanning(did TEXT PRIMARY KEY);
CREATE TABLE pages(
    did TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    cursor TEXT NOT NULL,
    pds TEXT NOT NULL DEFAULT '',
    hint_cutoff INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE page_history(did TEXT NOT NULL, cursor TEXT NOT NULL, PRIMARY KEY(did, cursor));
CREATE TABLE staged(actor TEXT NOT NULL, rkey TEXT NOT NULL, target TEXT NOT NULL, PRIMARY KEY(actor, rkey));
CREATE TABLE partial_targets(did TEXT NOT NULL, target TEXT NOT NULL, PRIMARY KEY(did, target));
CREATE TABLE missing_keys(did TEXT NOT NULL, target TEXT NOT NULL, due INTEGER NOT NULL, PRIMARY KEY(did, target));
CREATE INDEX missing_keys_due ON missing_keys(due);

CREATE TABLE discovery_schedule(
    target TEXT NOT NULL,
    backlinks INTEGER NOT NULL,
    due INTEGER NOT NULL DEFAULT 0,
    generation INTEGER NOT NULL DEFAULT 1,
    cursor TEXT NOT NULL DEFAULT '',
    turn INTEGER NOT NULL DEFAULT 0,
    retrying INTEGER NOT NULL DEFAULT 0,
    retry_seconds INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(target, backlinks)
);
CREATE TABLE discovery_cursors(
    target TEXT NOT NULL,
    backlinks INTEGER NOT NULL,
    cursor TEXT NOT NULL,
    PRIMARY KEY(target, backlinks, cursor)
);
CREATE TABLE verification_first_pass(
    target TEXT PRIMARY KEY,
    started INTEGER,
    completed INTEGER
);

-- Capensis PDS roster diff & verification state.
CREATE TABLE pds_roster(
    pds TEXT NOT NULL,
    did TEXT NOT NULL,
    active INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT '',
    audit_due INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(pds, did)
);
CREATE INDEX pds_roster_audit ON pds_roster(pds, audit_due);
CREATE TABLE pds_members(pds TEXT NOT NULL, did TEXT NOT NULL, PRIMARY KEY(pds, did));
CREATE INDEX pds_members_by_did ON pds_members(did);
CREATE TABLE pds_checks(
    did TEXT PRIMARY KEY,
    version INTEGER NOT NULL DEFAULT 1,
    due INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    queued INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX pds_checks_ready ON pds_checks(due);
CREATE TABLE pds_checking(did TEXT PRIMARY KEY);

-- Independent per-list publication state (shared across Capensis, Helix, and Trifolium lists).
CREATE TABLE items(cluster TEXT NOT NULL, did TEXT NOT NULL, rkey TEXT NOT NULL, PRIMARY KEY(cluster, rkey));
CREATE INDEX items_by_did ON items(cluster, did);
CREATE TABLE published(cluster TEXT NOT NULL, did TEXT NOT NULL, PRIMARY KEY(cluster, did));
CREATE TABLE pending(cluster TEXT NOT NULL, did TEXT NOT NULL, PRIMARY KEY(cluster, did));
CREATE TABLE retries(cluster TEXT NOT NULL, did TEXT NOT NULL, due INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(cluster, did));
CREATE TABLE audit_wait(cluster TEXT NOT NULL, did TEXT NOT NULL, PRIMARY KEY(cluster, did));
CREATE INDEX audit_wait_by_did ON audit_wait(did);
CREATE TABLE descriptions(cluster TEXT NOT NULL, text TEXT NOT NULL, PRIMARY KEY(cluster, text));

-- +goose StatementBegin
CREATE TRIGGER scans_enqueue AFTER INSERT ON scans BEGIN
    UPDATE scans SET queued=unixepoch() WHERE did=NEW.did;
END;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER hints_enqueue AFTER INSERT ON hints BEGIN
    UPDATE hints SET queued=unixepoch() WHERE id=NEW.id;
END;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER scans_restart AFTER UPDATE OF version ON scans WHEN NEW.version<>OLD.version BEGIN
    UPDATE scans SET continuation=0, queued=unixepoch() WHERE did=NEW.did;
END;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER edge_checked AFTER INSERT ON edges BEGIN
    INSERT OR REPLACE INTO record_checks VALUES(NEW.actor, NEW.rkey, unixepoch());
END;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER edge_removed AFTER DELETE ON edges BEGIN
    DELETE FROM record_checks WHERE actor=OLD.actor AND rkey=OLD.rkey;
END;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER first_hundred_followers AFTER INSERT ON edges
WHEN EXISTS(SELECT 1 FROM verification_first_pass WHERE target=NEW.target AND completed IS NULL)
BEGIN
    UPDATE verification_first_pass SET completed=unixepoch()
    WHERE target=NEW.target AND EXISTS(
        SELECT actor FROM edges WHERE target=NEW.target GROUP BY actor LIMIT 1 OFFSET 99
    );
END;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER pds_checks_enqueue AFTER INSERT ON pds_checks BEGIN
    UPDATE pds_checks SET queued=unixepoch() WHERE did=NEW.did;
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER pds_checks_enqueue;
DROP TRIGGER first_hundred_followers;
DROP TRIGGER edge_removed;
DROP TRIGGER edge_checked;
DROP TRIGGER scans_restart;
DROP TRIGGER hints_enqueue;
DROP TRIGGER scans_enqueue;
DROP TABLE descriptions;
DROP TABLE audit_wait;
DROP TABLE retries;
DROP TABLE pending;
DROP TABLE published;
DROP TABLE items;
DROP TABLE pds_checking;
DROP TABLE pds_checks;
DROP TABLE pds_members;
DROP TABLE pds_roster;
DROP TABLE verification_first_pass;
DROP TABLE discovery_cursors;
DROP TABLE discovery_schedule;
DROP TABLE missing_keys;
DROP TABLE partial_targets;
DROP TABLE staged;
DROP TABLE page_history;
DROP TABLE pages;
DROP TABLE scanning;
DROP TABLE hints;
DROP TABLE scans;
DROP VIEW qualifying_follows;
DROP TABLE follower_blocks;
DROP TABLE record_checks;
DROP TABLE edges;
DROP TABLE cluster_targets;
DROP TABLE watched;
DROP TABLE inventory_schedule;
DROP TABLE cursor;
DROP TABLE stream_progress;
DROP TABLE binding;
