-- One line on what a session is working on, so an agent can tell which session to message.
ALTER TABLE sessions ADD COLUMN purpose TEXT NOT NULL DEFAULT '';
