-- A busy session that is stopped on a person's answer, so a sender can be told why its message waits.
ALTER TABLE sessions ADD COLUMN waiting INTEGER NOT NULL DEFAULT 0;
