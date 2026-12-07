-- +goose Up
CREATE TABLE pds_roster (
    pds TEXT NOT NULL,
    did TEXT NOT NULL,
    active INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT '',
    audit_due INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (pds, did)
);
CREATE INDEX pds_roster_audit ON pds_roster(pds, audit_due, did);
