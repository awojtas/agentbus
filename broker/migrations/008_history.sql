-- When the database's history starts. Open writes its one row: the time it created the database, or,
-- for a database created before this migration, the time it upgraded it, with upgraded set, since
-- such a database holds no record of when it was created.
CREATE TABLE history (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	started INTEGER NOT NULL, -- Unix nanoseconds
	upgraded INTEGER NOT NULL
);
