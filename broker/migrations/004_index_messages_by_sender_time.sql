-- The rate limits count a sender's, and a pair's, messages sent in the last minute.
CREATE INDEX messages_from_sent ON messages (from_id, sent);
