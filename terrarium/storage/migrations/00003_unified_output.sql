-- +goose Up
CREATE TABLE cluster_rules(
    cluster TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    threshold INTEGER NOT NULL DEFAULT 1,
    include_targets INTEGER NOT NULL DEFAULT 0,
    target_pds TEXT NOT NULL DEFAULT ''
);

CREATE TABLE post_members(
    post_uri TEXT NOT NULL,
    did TEXT NOT NULL,
    PRIMARY KEY(post_uri, did)
);
CREATE INDEX post_members_by_did ON post_members(did);

CREATE TABLE post_scan_state(
    post_uri TEXT PRIMARY KEY,
    complete INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE post_uncertain(
    post_uri TEXT NOT NULL,
    did TEXT NOT NULL,
    PRIMARY KEY(post_uri, did)
);
CREATE INDEX post_uncertain_by_did ON post_uncertain(did);

-- +goose Down
DROP TABLE IF EXISTS post_uncertain;
DROP TABLE IF EXISTS post_scan_state;
DROP TABLE IF EXISTS post_members;
DROP TABLE IF EXISTS cluster_rules;
