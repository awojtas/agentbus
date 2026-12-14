-- A person can read threads, post into one and mute a thread or a session.
ALTER TABLE messages ADD COLUMN person INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN muted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE threads ADD COLUMN muted INTEGER NOT NULL DEFAULT 0;
-- last is the seq of a thread's newest message, which orders the thread list.
ALTER TABLE threads ADD COLUMN last INTEGER NOT NULL DEFAULT 0;
UPDATE threads SET last = coalesce((SELECT max(seq) FROM messages WHERE thread = threads.id), 0);
CREATE INDEX threads_last ON threads (last);
CREATE INDEX threads_a ON threads (a, last);
CREATE INDEX threads_b ON threads (b, last);
