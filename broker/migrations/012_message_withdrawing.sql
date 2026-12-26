-- Set when a message's sender asks to take it back. It means nothing once the message isn't queued.
ALTER TABLE messages ADD COLUMN withdrawing INTEGER NOT NULL DEFAULT 0;
