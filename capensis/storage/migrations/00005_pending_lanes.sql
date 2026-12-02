-- +goose Up
ALTER TABLE pending ADD COLUMN local_work INTEGER NOT NULL DEFAULT 0;
UPDATE pending SET local_work=1
WHERE (ready>0 AND attempts=0)
   OR did IN (SELECT did FROM list_members)
   OR did IN (SELECT did FROM follows);
CREATE INDEX pending_lane_ready ON pending(local_work,ready,did);
