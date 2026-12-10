-- Sessions are peers: there is no parent to a session, and no message more urgent than another.
DROP INDEX sessions_parent;
ALTER TABLE sessions DROP COLUMN parent_id;
DROP INDEX messages_from;
ALTER TABLE messages DROP COLUMN urgent;
