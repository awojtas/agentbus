-- Inbox finds a session's messages by from_id as well as to_id; 002 dropped the old index with urgent.
CREATE INDEX messages_from ON messages (from_id, seq);
