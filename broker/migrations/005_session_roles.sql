-- A session's roles, as a JSON array of strings: a send can address one instead of a title.
ALTER TABLE sessions ADD COLUMN roles TEXT NOT NULL DEFAULT '[]';
