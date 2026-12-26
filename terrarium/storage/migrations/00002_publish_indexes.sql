-- +goose Up
CREATE INDEX IF NOT EXISTS edges_by_actor_target ON edges(actor, target);
CREATE INDEX IF NOT EXISTS retries_by_due ON retries(due);

-- +goose Down
DROP INDEX IF EXISTS retries_by_due;
DROP INDEX IF EXISTS edges_by_actor_target;
