-- Counts of the sends refused because they named no live session, or more than one. A refused send
-- adds to its hour's row rather than adding one, so the table grows by at most a row per hour for
-- each reason and kind of name however many sends an agent makes. It holds no text, title, role or
-- session ID.
CREATE TABLE unreached (
	hour INTEGER NOT NULL,   -- the hour's start, in Unix nanoseconds
	reason TEXT NOT NULL,    -- unknown_recipient or ambiguous_title
	by_role INTEGER NOT NULL,
	n INTEGER NOT NULL,
	PRIMARY KEY (hour, reason, by_role)
) WITHOUT ROWID;
