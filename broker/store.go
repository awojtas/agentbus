// Package broker holds every session, thread and message, and routes messages between sessions.
package broker

import (
	"context"
	"crypto/rand"
	"database/sql"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/awojtas/agentbus/wire"
	_ "modernc.org/sqlite"
)

// Inbox limits.
const (
	DefaultInboxLimit = 50
	MaxInboxLimit     = 500
)

//go:embed migrations/*.sql
var migrations embed.FS

// Store is the broker's SQLite store.
type Store struct {
	db *sql.DB
}

// Open opens the database at path, creating it if need be, and migrates it forward.
func Open(path string) (*Store, error) {
	if strings.ContainsRune(path, '?') {
		return nil, fmt.Errorf("broker: database path %q contains '?'", path)
	}
	// Immediate transactions take the write lock up front, so two concurrent sends can't both read
	// then deadlock upgrading to write.
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(files)
	for i, f := range files {
		n, _, _ := strings.Cut(strings.TrimPrefix(f, "migrations/"), "_")
		if v, err := strconv.Atoi(n); err != nil || v != i+1 {
			return fmt.Errorf("broker: migration %s is out of sequence", f)
		}
	}

	var current int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&current); err != nil {
		return err
	}
	if current > len(files) {
		return fmt.Errorf("broker: database schema version %d is newer than this build knows (%d)", current, len(files))
	}
	for v := current + 1; v <= len(files); v++ {
		body, err := migrations.ReadFile(files[v-1])
		if err != nil {
			return err
		}
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(string(body)); err != nil {
			tx.Rollback()
			return fmt.Errorf("broker: migration %s: %w", files[v-1], err)
		}
		// PRAGMA takes no bound parameters; v is this package's own integer.
		if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", v)); err != nil {
			tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func refuse(code wire.ErrorCode, format string, args ...any) *wire.Error {
	return &wire.Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

func now() int64 { return time.Now().UnixNano() }

func fromNanos(n int64) time.Time { return time.Unix(0, n).UTC() }

const sessionCols = `id, host, title, grp, harness, parent_id, status, last_seen`

type scanner interface{ Scan(...any) error }

func scanSession(r scanner) (wire.Session, error) {
	var s wire.Session
	var seen int64
	err := r.Scan(&s.ID, &s.Host, &s.Title, &s.Group, &s.Harness, &s.ParentID, &s.Status, &seen)
	s.LastSeen = fromNanos(seen)
	return s, err
}

func (s *Store) querySessions(ctx context.Context, where string, args ...any) ([]wire.Session, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []wire.Session{}
	for rows.Next() {
		sess, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

func validHarness(h wire.Harness) bool {
	switch h {
	case wire.HarnessClaude, wire.HarnessCodex, wire.HarnessOpenCode, wire.HarnessOther:
		return true
	}
	return false
}

// UpsertSession registers the session r on host, replacing any earlier registration with its ID and
// marking it idle. r.Handle is never stored.
func (s *Store) UpsertSession(ctx context.Context, host string, r wire.Registration) (wire.Session, error) {
	if r.ID == "" || r.Title == "" || host == "" {
		return wire.Session{}, refuse(wire.ErrBadRequest, "a session needs an id, a title and a host")
	}
	if !validHarness(r.Harness) {
		return wire.Session{}, refuse(wire.ErrBadRequest, "unknown harness %q", r.Harness)
	}
	t := now()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sessions (id, host, title, grp, harness, parent_id, status, last_seen)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET host = excluded.host, title = excluded.title, grp = excluded.grp,
			harness = excluded.harness, parent_id = excluded.parent_id, status = excluded.status,
			last_seen = excluded.last_seen`,
		r.ID, host, r.Title, r.Group, string(r.Harness), r.ParentID, string(wire.StatusIdle), t)
	if err != nil {
		return wire.Session{}, err
	}
	return wire.Session{
		ID: r.ID, Host: host, Title: r.Title, Group: r.Group, Harness: r.Harness,
		ParentID: r.ParentID, Status: wire.StatusIdle, LastSeen: fromNanos(t),
	}, nil
}

// SetStatus records a session's status and that it was seen now.
func (s *Store) SetStatus(ctx context.Context, id string, st wire.SessionStatus) error {
	switch st {
	case wire.StatusIdle, wire.StatusBusy, wire.StatusGone:
	default:
		return refuse(wire.ErrBadRequest, "unknown session status %q", st)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE sessions SET status = ?, last_seen = ? WHERE id = ?`, string(st), now(), id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return refuse(wire.ErrNotFound, "no session %q", id)
	}
	return nil
}

// EndSession marks a session gone. It stays listed so its threads still resolve.
func (s *Store) EndSession(ctx context.Context, id string) error {
	return s.SetStatus(ctx, id, wire.StatusGone)
}

// Sessions lists every session on every host, gone ones included.
func (s *Store) Sessions(ctx context.Context) ([]wire.Session, error) {
	return s.querySessions(ctx, `ORDER BY host, title, id`)
}

func (s *Store) session(ctx context.Context, q querier, id string) (wire.Session, error) {
	sess, err := scanSession(q.QueryRowContext(ctx, `SELECT `+sessionCols+` FROM sessions WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return wire.Session{}, refuse(wire.ErrUnknownSender, "no session %q", id)
	}
	return sess, err
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Resolve finds the one live session whose title, or host/title, is to.
func (s *Store) Resolve(ctx context.Context, to string) (wire.Session, error) {
	return s.resolve(ctx, s.db, to)
}

func (s *Store) resolve(ctx context.Context, q querier, to string) (wire.Session, error) {
	if to == "" {
		return wire.Session{}, refuse(wire.ErrBadRequest, "no recipient")
	}
	rows, err := q.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions
		WHERE status != ? AND (title = ? OR host || '/' || title = ?) ORDER BY host, id`,
		string(wire.StatusGone), to, to)
	if err != nil {
		return wire.Session{}, err
	}
	defer rows.Close()
	var found []wire.Session
	for rows.Next() {
		sess, err := scanSession(rows)
		if err != nil {
			return wire.Session{}, err
		}
		found = append(found, sess)
	}
	if err := rows.Err(); err != nil {
		return wire.Session{}, err
	}
	switch len(found) {
	case 0:
		return wire.Session{}, refuse(wire.ErrUnknownTo, "no live session is %q", to)
	case 1:
		return found[0], nil
	}
	e := refuse(wire.ErrAmbiguous, "more than one session is %q; pin one with host/title", to)
	e.Candidates = found
	return wire.Session{}, e
}

const messageCols = `id, thread, from_id, from_host, from_title, to_id, to_host, to_title, kind, urgent, text, state, reason, sent, updated`

func scanMessage(r scanner) (wire.Message, error) {
	var m wire.Message
	var sent, updated int64
	err := r.Scan(&m.ID, &m.Thread, &m.From, &m.FromHost, &m.FromTitle, &m.To, &m.ToHost, &m.ToTitle,
		&m.Kind, &m.Urgent, &m.Text, &m.State, &m.Reason, &sent, &updated)
	m.Sent, m.Updated = fromNanos(sent), fromNanos(updated)
	return m, err
}

func (s *Store) queryMessages(ctx context.Context, where string, args ...any) ([]wire.Message, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+messageCols+` FROM messages `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []wire.Message{}
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// Send stores a message from the session from, queued. req.To starts a new thread; req.Thread
// replies on one, to its other participant. A repeated req.ID returns the stored message unchanged.
func (s *Store) Send(ctx context.Context, from string, req wire.SendRequest) (wire.Message, error) {
	if req.ID == "" {
		return wire.Message{}, refuse(wire.ErrBadRequest, "a message needs an id")
	}
	if req.Text == "" {
		return wire.Message{}, refuse(wire.ErrBadRequest, "a message needs text")
	}
	if len(req.Text) > wire.MaxText {
		return wire.Message{}, refuse(wire.ErrTooLarge, "text is %d bytes; the most is %d", len(req.Text), wire.MaxText)
	}
	kind := req.Kind
	switch kind {
	case "":
		kind = wire.KindMessage
	case wire.KindMessage, wire.KindCompletion, wire.KindProgress:
	default:
		return wire.Message{}, refuse(wire.ErrBadRequest, "unknown kind %q", kind)
	}
	toParent := kind != wire.KindMessage && req.To == "" && req.Thread == ""
	if !toParent && (req.To == "") == (req.Thread == "") {
		return wire.Message{}, refuse(wire.ErrBadRequest, "give exactly one of to and thread")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return wire.Message{}, err
	}
	defer tx.Rollback()

	existing, err := scanMessage(tx.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE id = ?`, req.ID))
	switch {
	case err == nil:
		if existing.From != from {
			return wire.Message{}, refuse(wire.ErrBadRequest, "message id %q is already used", req.ID)
		}
		return existing, nil
	case !errors.Is(err, sql.ErrNoRows):
		return wire.Message{}, err
	}

	sender, err := s.session(ctx, tx, from)
	if err != nil {
		return wire.Message{}, err
	}
	t := now()
	var recipient wire.Session
	thread := req.Thread
	if toParent {
		if recipient, thread, err = s.parentThread(ctx, tx, sender, t); err != nil {
			return wire.Message{}, err
		}
	} else if thread == "" {
		if recipient, err = s.resolve(ctx, tx, req.To); err != nil {
			return wire.Message{}, err
		}
		if recipient.ID == sender.ID {
			return wire.Message{}, refuse(wire.ErrSelf, "a session can't message itself")
		}
		if thread, err = newThread(ctx, tx, sender.ID, recipient.ID, t); err != nil {
			return wire.Message{}, err
		}
	} else {
		var a, b string
		err := tx.QueryRowContext(ctx, `SELECT a, b FROM threads WHERE id = ?`, thread).Scan(&a, &b)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && from != a && from != b) {
			return wire.Message{}, refuse(wire.ErrUnknownThread, "no thread %q of yours", thread)
		} else if err != nil {
			return wire.Message{}, err
		}
		other := a
		if from == a {
			other = b
		}
		if recipient, err = s.session(ctx, tx, other); err != nil {
			return wire.Message{}, err
		}
	}

	state := wire.StateQueued
	if kind == wire.KindProgress && !req.Urgent {
		state = wire.StateRecorded
	}
	m := wire.Message{
		ID: req.ID, Thread: thread,
		From: sender.ID, FromHost: sender.Host, FromTitle: sender.Title,
		To: recipient.ID, ToHost: recipient.Host, ToTitle: recipient.Title,
		Kind: kind, Urgent: req.Urgent, Text: req.Text, State: state,
		Sent: fromNanos(t), Updated: fromNanos(t),
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO messages (`+messageCols+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.ID, m.Thread, m.From, m.FromHost, m.FromTitle, m.To, m.ToHost, m.ToTitle,
		string(m.Kind), m.Urgent, m.Text, string(m.State), m.Reason, t, t)
	if err != nil {
		return wire.Message{}, err
	}
	return m, tx.Commit()
}

// parentThread is where child reports to its parent: the parent, and the oldest thread the two
// share, or a new one.
func (s *Store) parentThread(ctx context.Context, tx *sql.Tx, child wire.Session, t int64) (wire.Session, string, error) {
	if child.ParentID == "" {
		return wire.Session{}, "", refuse(wire.ErrBadRequest, "this session has no parent to report to")
	}
	if child.ParentID == child.ID {
		return wire.Session{}, "", refuse(wire.ErrSelf, "a session can't be its own parent")
	}
	parent, err := scanSession(tx.QueryRowContext(ctx, `SELECT `+sessionCols+` FROM sessions WHERE id = ?`, child.ParentID))
	if errors.Is(err, sql.ErrNoRows) || (err == nil && parent.Status == wire.StatusGone) {
		return wire.Session{}, "", refuse(wire.ErrUnknownTo, "this session's parent (%s) isn't running", child.ParentID)
	} else if err != nil {
		return wire.Session{}, "", err
	}
	var thread string
	err = tx.QueryRowContext(ctx, `SELECT id FROM threads WHERE (a = ? AND b = ?) OR (a = ? AND b = ?) ORDER BY created, id LIMIT 1`,
		child.ID, parent.ID, parent.ID, child.ID).Scan(&thread)
	if errors.Is(err, sql.ErrNoRows) {
		thread, err = newThread(ctx, tx, child.ID, parent.ID, t)
	}
	return parent, thread, err
}

func newThread(ctx context.Context, tx *sql.Tx, a, b string, t int64) (string, error) {
	for range 5 {
		var raw [4]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return "", err
		}
		id := hex.EncodeToString(raw[:])
		res, err := tx.ExecContext(ctx, `INSERT INTO threads (id, a, b, created) VALUES (?, ?, ?, ?) ON CONFLICT (id) DO NOTHING`, id, a, b, t)
		if err != nil {
			return "", err
		}
		if n, err := res.RowsAffected(); err != nil {
			return "", err
		} else if n == 1 {
			return id, nil
		}
	}
	return "", errors.New("broker: no free thread id")
}

// SetState records a message's delivery state and the reason for it.
func (s *Store) SetState(ctx context.Context, id string, st wire.State, reason string) error {
	switch st {
	case wire.StateQueued, wire.StateDelivered, wire.StateHeld, wire.StateFailed, wire.StateUnconfirmed:
	default:
		return refuse(wire.ErrBadRequest, "unknown state %q", st)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE messages SET state = ?, reason = ?, updated = ? WHERE id = ?`, string(st), reason, now(), id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return refuse(wire.ErrNotFound, "no message %q", id)
	}
	return nil
}

// Pending lists the queued messages for sessions on host, oldest first.
func (s *Store) Pending(ctx context.Context, host string) ([]wire.Message, error) {
	return s.queryMessages(ctx, `WHERE state = ? AND to_host = ? ORDER BY seq`, string(wire.StateQueued), host)
}

// Inbox lists the messages a session sent or received, newest first. A limit outside 1 to
// MaxInboxLimit means DefaultInboxLimit or MaxInboxLimit.
func (s *Store) Inbox(ctx context.Context, sessionID string, limit int) ([]wire.Message, error) {
	if limit <= 0 {
		limit = DefaultInboxLimit
	}
	limit = min(limit, MaxInboxLimit)
	return s.queryMessages(ctx, `WHERE from_id = ? OR to_id = ? ORDER BY seq DESC LIMIT ?`, sessionID, sessionID, limit)
}

// Thread lists a thread's messages, oldest first.
func (s *Store) Thread(ctx context.Context, id string) ([]wire.Message, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM threads WHERE id = ?`, id).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, refuse(wire.ErrUnknownThread, "no thread %q", id)
	} else if err != nil {
		return nil, err
	}
	return s.queryMessages(ctx, `WHERE thread = ? ORDER BY seq`, id)
}

// Children lists the sessions whose parent is parentID, each with its latest completion and progress.
func (s *Store) Children(ctx context.Context, parentID string) ([]wire.Child, error) {
	kids, err := s.querySessions(ctx, `WHERE parent_id = ? ORDER BY host, title, id`, parentID)
	if err != nil {
		return nil, err
	}
	out := make([]wire.Child, 0, len(kids))
	for _, k := range kids {
		c := wire.Child{Session: k}
		if c.LastCompletion, err = s.latest(ctx, k.ID, wire.KindCompletion); err != nil {
			return nil, err
		}
		if c.LatestProgress, err = s.latest(ctx, k.ID, wire.KindProgress); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func (s *Store) latest(ctx context.Context, from string, kind wire.Kind) (*wire.Message, error) {
	m, err := scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages
		WHERE from_id = ? AND kind = ? ORDER BY seq DESC LIMIT 1`, from, string(kind)))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return &m, nil
}

// SyncHost records reports as the whole of host's sessions: each is registered or updated, and any
// other live session on host is marked gone. A session that moved here from another host moves.
func (s *Store) SyncHost(ctx context.Context, host string, reports []wire.Report) error {
	if host == "" {
		return refuse(wire.ErrBadRequest, "a report needs a host")
	}
	for _, r := range reports {
		if r.ID == "" || r.Title == "" {
			return refuse(wire.ErrBadRequest, "a session needs an id and a title")
		}
		if !validHarness(r.Harness) {
			return refuse(wire.ErrBadRequest, "unknown harness %q", r.Harness)
		}
		switch r.Status {
		case wire.StatusIdle, wire.StatusBusy:
		default:
			return refuse(wire.ErrBadRequest, "a reported session is idle or busy, not %q", r.Status)
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	t := now()
	// Mark the host's sessions gone first; the upserts below bring back the ones still reported.
	if _, err := tx.ExecContext(ctx, `UPDATE sessions SET status = ? WHERE host = ? AND status != ?`,
		string(wire.StatusGone), host, string(wire.StatusGone)); err != nil {
		return err
	}
	for _, r := range reports {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO sessions (id, host, title, grp, harness, parent_id, status, last_seen)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (id) DO UPDATE SET host = excluded.host, title = excluded.title, grp = excluded.grp,
				harness = excluded.harness, parent_id = excluded.parent_id, status = excluded.status,
				last_seen = excluded.last_seen`,
			r.ID, host, r.Title, r.Group, string(r.Harness), r.ParentID, string(r.Status), t)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Message is one message by ID.
func (s *Store) Message(ctx context.Context, id string) (wire.Message, error) {
	m, err := scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return wire.Message{}, refuse(wire.ErrNotFound, "no message %q", id)
	}
	return m, err
}
