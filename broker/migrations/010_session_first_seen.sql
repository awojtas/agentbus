-- When a session was first reported, so one that ran beside a session that ended isn't taken for the
-- one that took its place. 0, for a session from before this migration, counts as running all along.
ALTER TABLE sessions ADD COLUMN first_seen INTEGER NOT NULL DEFAULT 0;
