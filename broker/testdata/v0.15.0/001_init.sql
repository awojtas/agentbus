CREATE TABLE sessions (
	id        TEXT PRIMARY KEY,
	host      TEXT NOT NULL,
	title     TEXT NOT NULL,
	grp       TEXT NOT NULL DEFAULT '',
	harness   TEXT NOT NULL,
	parent_id TEXT NOT NULL DEFAULT '',
	status    TEXT NOT NULL,
	last_seen INTEGER NOT NULL
);
CREATE INDEX sessions_title ON sessions (title);
CREATE INDEX sessions_parent ON sessions (parent_id);

-- A thread's two participants are fixed by its first message.
CREATE TABLE threads (
	id      TEXT PRIMARY KEY,
	a       TEXT NOT NULL,
	b       TEXT NOT NULL,
	created INTEGER NOT NULL
);

-- seq orders messages: Sent can tie at the clock's resolution.
CREATE TABLE messages (
	seq        INTEGER PRIMARY KEY AUTOINCREMENT,
	id         TEXT NOT NULL UNIQUE,
	thread     TEXT NOT NULL REFERENCES threads (id),
	from_id    TEXT NOT NULL,
	from_host  TEXT NOT NULL,
	from_title TEXT NOT NULL,
	to_id      TEXT NOT NULL,
	to_host    TEXT NOT NULL,
	to_title   TEXT NOT NULL,
	kind       TEXT NOT NULL,
	urgent     INTEGER NOT NULL DEFAULT 0,
	text       TEXT NOT NULL,
	state      TEXT NOT NULL,
	reason     TEXT NOT NULL DEFAULT '',
	sent       INTEGER NOT NULL,
	updated    INTEGER NOT NULL
);
CREATE INDEX messages_thread ON messages (thread, seq);
CREATE INDEX messages_from ON messages (from_id, kind, seq);
CREATE INDEX messages_to ON messages (to_id, seq);
CREATE INDEX messages_pending ON messages (state, to_host, seq);
