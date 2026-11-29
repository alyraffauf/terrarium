-- +goose Up
CREATE TABLE verification_first_pass(
    target TEXT PRIMARY KEY,
    started INTEGER,
    completed INTEGER
);
-- Pre-upgrade volumes have no timestamp for when each target was configured.
INSERT INTO verification_first_pass(target)
SELECT target FROM watched w
WHERE NOT EXISTS(
    SELECT actor FROM edges WHERE target=w.target GROUP BY actor LIMIT 1 OFFSET 99
);
CREATE INDEX first_pass_hints ON hints(target,due,id) WHERE attempts=0;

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

-- +goose Down
DROP TRIGGER first_hundred_followers;
DROP INDEX first_pass_hints;
DROP TABLE verification_first_pass;
