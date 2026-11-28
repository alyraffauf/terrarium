-- +goose Up
ALTER TABLE pages ADD COLUMN hint_cutoff INTEGER NOT NULL DEFAULT 0;
CREATE TABLE missing_keys(did TEXT NOT NULL,target TEXT NOT NULL,due INTEGER NOT NULL,PRIMARY KEY(did,target));
CREATE INDEX missing_keys_due ON missing_keys(due);
CREATE INDEX hints_actor_target ON hints(did,target);
CREATE TABLE record_checks(actor TEXT NOT NULL,rkey TEXT NOT NULL,checked INTEGER NOT NULL,PRIMARY KEY(actor,rkey));
CREATE INDEX record_checks_oldest ON record_checks(checked);
-- Existing edges have no verification timestamp. Feed them through the same bounded sweep.
INSERT INTO record_checks SELECT actor,rkey,0 FROM edges;
-- +goose StatementBegin
CREATE TRIGGER edge_checked AFTER INSERT ON edges BEGIN
 INSERT OR REPLACE INTO record_checks VALUES(NEW.actor,NEW.rkey,unixepoch());
END;
-- +goose StatementEnd
-- +goose StatementBegin
CREATE TRIGGER edge_removed AFTER DELETE ON edges BEGIN
 DELETE FROM record_checks WHERE actor=OLD.actor AND rkey=OLD.rkey;
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER edge_removed;
DROP TRIGGER edge_checked;
DROP TABLE record_checks;
DROP INDEX hints_actor_target;
DROP TABLE missing_keys;
ALTER TABLE pages DROP COLUMN hint_cutoff;
