-- A relay's day under v0.15.0, from 09:00 UTC on 2026-12-14: live and ended sessions on two hosts,
-- a message in each state v0.15.0 wrote, and one thread that was answered.
INSERT INTO sessions (id, host, title, grp, harness, status, last_seen) VALUES
	('a', 'dev01', 'alpha', 'agentbus', 'claude', 'idle', 1797242400000000000),
	('b', 'dev01', 'beta', '', 'codex', 'busy', 1797242400000000000),
	('e', 'dev01', 'epsilon', '', 'claude', 'gone', 1797239100000000000),
	('c', 'mac01', 'gamma', 'agentbus', 'opencode', 'idle', 1797242400000000000),
	('d', 'mac01', 'delta', '', 'claude', 'gone', 1797239400000000000);

INSERT INTO threads (id, a, b, created) VALUES
	('0000000a', 'a', 'c', 1797238800000000000),
	('0000000b', 'a', 'b', 1797238860000000000),
	('0000000c', 'b', 'c', 1797238920000000000),
	('0000000d', 'c', 'b', 1797238980000000000),
	('0000000e', 'd', 'a', 1797239040000000000);

INSERT INTO messages (id, thread, from_id, from_host, from_title, to_id, to_host, to_title, kind, text, state, reason, sent, updated) VALUES
	('m1', '0000000a', 'a', 'dev01', 'alpha', 'c', 'mac01', 'gamma', 'message', 'can you review the migration?', 'delivered', '', 1797238800000000000, 1797238801000000000),
	('m2', '0000000a', 'c', 'mac01', 'gamma', 'a', 'dev01', 'alpha', 'message', 'looks fine', 'delivered', '', 1797238830000000000, 1797238831000000000),
	('m3', '0000000b', 'a', 'dev01', 'alpha', 'b', 'dev01', 'beta', 'message', 'still busy?', 'queued', '', 1797238860000000000, 1797238860000000000),
	('m4', '0000000c', 'b', 'dev01', 'beta', 'c', 'mac01', 'gamma', 'message', 'run the suite', 'held', 'awaiting approval', 1797238920000000000, 1797238921000000000),
	('m5', '0000000d', 'c', 'mac01', 'gamma', 'b', 'dev01', 'beta', 'message', 'which branch?', 'failed', 'session closed', 1797238980000000000, 1797238981000000000),
	('m6', '0000000e', 'd', 'mac01', 'delta', 'a', 'dev01', 'alpha', 'message', 'done here', 'unconfirmed', 'no acknowledgement', 1797239040000000000, 1797239041000000000);
