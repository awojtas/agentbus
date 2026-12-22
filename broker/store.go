// Package broker holds every session, thread and message, and routes messages between sessions.
package broker

import (
	"context"
	"crypto/rand"
	"database/sql"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/awojtas/agentbus/v3/wire"
	_ "modernc.org/sqlite"
)

// Inbox limits.
const (
	defaultInboxLimit = 50
	maxInboxLimit     = 500
)

//go:embed migrations/*.sql
var migrations embed.FS

// Store is the broker's SQLite store.
type Store struct {
	db     *sql.DB
	limits Limits
	// retention is SetRetention's period, in nanoseconds.
	retention   atomic.Int64
	pruneOnce   sync.Once
	stopPruning func()
	pruned      chan struct{}
}

// Limits bound runaway traffic: a sender, or two sessions replying to each other, that send faster
// than a person could follow, and a thread that never ends. A field left zero takes its default.
type Limits struct {
	// SenderPerMinute is how many messages one session may send in any minute.
	SenderPerMinute int
	// PairPerMinute is how many messages two sessions may exchange, counting both ways, in any minute.
	PairPerMinute int
	// ThreadTurns is how many messages one thread may hold.
	ThreadTurns int
}

var defaultLimits = Limits{SenderPerMinute: 30, PairPerMinute: 10, ThreadTurns: 50}

const rateWindow = time.Minute

func (l Limits) resolve() Limits {
	pick := func(v, def int) int {
		if v > 0 {
			return v
		}
		return def
	}
	return Limits{
		SenderPerMinute: pick(l.SenderPerMinute, defaultLimits.SenderPerMinute),
		PairPerMinute:   pick(l.PairPerMinute, defaultLimits.PairPerMinute),
		ThreadTurns:     pick(l.ThreadTurns, defaultLimits.ThreadTurns),
	}
}

// SetLimits replaces the store's limits. Call it before serving: it isn't safe alongside a send.
func (s *Store) SetLimits(l Limits) { s.limits = l.resolve() }

// Open opens the database at path, creating it if need be, and migrates it forward. Creating one
// logs a warning naming path: a broker that expected its database and found none has lost its history.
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
	s := &Store{db: db, limits: defaultLimits}
	s.retention.Store(int64(DefaultRetention))
	created, err := s.migrate()
	if err != nil {
		db.Close()
		return nil, err
	}
	if created {
		slog.Warn("agentbus broker: created a new database, so the broker's history starts now", "path", path)
	}
	return s, nil
}

// Close stops removing what is past the retention period and closes the database.
func (s *Store) Close() error {
	s.pruneOnce.Do(func() {})
	if s.stopPruning != nil {
		s.stopPruning()
	}
	return s.db.Close()
}

// migrate brings the schema up to date and reports whether the database was new: it held no schema.
func (s *Store) migrate() (created bool, err error) {
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return false, err
	}
	sort.Strings(files)
	for i, f := range files {
		n, _, _ := strings.Cut(strings.TrimPrefix(f, "migrations/"), "_")
		if v, err := strconv.Atoi(n); err != nil || v != i+1 {
			return false, fmt.Errorf("broker: migration %s is out of sequence", f)
		}
	}

	var current int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&current); err != nil {
		return false, err
	}
	if current > len(files) {
		return false, fmt.Errorf("broker: database schema version %d is newer than this build knows (%d)", current, len(files))
	}
	for v := current + 1; v <= len(files); v++ {
		body, err := migrations.ReadFile(files[v-1])
		if err != nil {
			return false, err
		}
		tx, err := s.db.Begin()
		if err != nil {
			return false, err
		}
		if _, err := tx.Exec(string(body)); err != nil {
			tx.Rollback()
			return false, fmt.Errorf("broker: migration %s: %w", files[v-1], err)
		}
		// PRAGMA takes no bound parameters; v is this package's own integer.
		if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", v)); err != nil {
			tx.Rollback()
			return false, err
		}
		if err := tx.Commit(); err != nil {
			return false, err
		}
	}
	created = current == 0
	// Kept out of the migration so the row holds this clock's time. A database that predates the
	// table, or whose migration committed before this ran, holds no time it was created.
	if _, err := s.db.Exec(`INSERT OR IGNORE INTO history (id, started, upgraded) VALUES (1, ?, ?)`, now(), !created); err != nil {
		return false, err
	}
	return created, nil
}

// history is how far back the database goes: when it was created, or what it holds from earlier, as
// a database upgraded to record its start does: its oldest message, or its oldest hour of unreached
// sends. A new database's oldest hour starts before it was created, so only an upgraded one's counts.
func (s *Store) history(ctx context.Context) (*wire.History, error) {
	var since int64
	var h wire.History
	err := s.db.QueryRowContext(ctx, `SELECT min(started,
			coalesce((SELECT sent FROM messages ORDER BY seq LIMIT 1), started),
			CASE WHEN upgraded THEN coalesce((SELECT hour FROM unreached ORDER BY hour LIMIT 1), started) ELSE started END),
		upgraded FROM history`).Scan(&since, &h.Upgraded)
	if err != nil {
		return nil, err
	}
	h.Since = fromNanos(since)
	return &h, nil
}

func refuse(code wire.ErrorCode, format string, args ...any) *wire.Error {
	return &wire.Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// now is a variable so tests can move the clock past a rate window.
var now = func() int64 { return time.Now().UnixNano() }

func fromNanos(n int64) time.Time { return time.Unix(0, n).UTC() }

const sessionCols = `id, host, title, grp, roles, harness, status, waiting, last_seen, muted`

type scanner interface{ Scan(...any) error }

func scanSession(r scanner) (wire.Session, error) {
	var s wire.Session
	var seen int64
	var roles string
	if err := r.Scan(&s.ID, &s.Host, &s.Title, &s.Group, &roles, &s.Harness, &s.Status, &s.Waiting, &seen, &s.Muted); err != nil {
		return s, err
	}
	s.LastSeen = fromNanos(seen)
	if err := json.Unmarshal([]byte(roles), &s.Roles); err != nil {
		return s, fmt.Errorf("broker: session %s's roles: %w", s.ID, err)
	}
	if len(s.Roles) == 0 {
		s.Roles = nil
	}
	return s, nil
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

// Sessions lists every session on every host, the gone ones the retention period keeps included.
func (s *Store) Sessions(ctx context.Context) ([]wire.Session, error) {
	return s.querySessions(ctx, `ORDER BY host, title, id`)
}

// session finds the session id, refusing with missing when there is none.
func (s *Store) session(ctx context.Context, q querier, id string, missing wire.ErrorCode) (wire.Session, error) {
	sess, err := scanSession(q.QueryRowContext(ctx, `SELECT `+sessionCols+` FROM sessions WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return wire.Session{}, refuse(missing, "no session %q", id)
	}
	return sess, err
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// resolve finds the one live session whose title, or host/title, is to.
func (s *Store) resolve(ctx context.Context, q querier, to string) (wire.Session, error) {
	if to == "" {
		return wire.Session{}, refuse(wire.ErrBadRequest, "no recipient")
	}
	return s.one(ctx, q, fmt.Sprintf("live session is %q", to), "pin one with host/title",
		`status != ? AND (title = ? OR host || '/' || title = ?)`, string(wire.StatusGone), to, to)
}

// resolveRole picks a live session other than from that has role, within group when it is set, and
// says how many it was picked from. The sender is left out so a session can reach another that shares
// its role. A repo often has several sessions of one seat, so more than one is not refused, as a title
// is: an idle one goes first, then the one with the newest message sent or received (last_seen is a
// host's sync time, the same for all its sessions), then the newest registration. A muted one goes
// last, since a send to it is refused and a retry would pick it again.
func (s *Store) resolveRole(ctx context.Context, q querier, from, role, group string) (wire.Session, int, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions
		WHERE status != ? AND id != ? AND (? = '' OR grp = ?) AND EXISTS (SELECT 1 FROM json_each(sessions.roles) WHERE value = ?)
		ORDER BY muted, status = ? DESC,
			max(coalesce((SELECT max(seq) FROM messages WHERE from_id = sessions.id), 0),
				coalesce((SELECT max(seq) FROM messages WHERE to_id = sessions.id), 0)) DESC,
			rowid DESC`,
		string(wire.StatusGone), from, group, group, role, string(wire.StatusIdle))
	if err != nil {
		return wire.Session{}, 0, err
	}
	defer rows.Close()
	var picked wire.Session
	n := 0
	for ; rows.Next(); n++ {
		if n > 0 {
			continue
		}
		if picked, err = scanSession(rows); err != nil {
			return wire.Session{}, 0, err
		}
	}
	if err := rows.Err(); err != nil {
		return wire.Session{}, 0, err
	}
	if n == 0 {
		what := fmt.Sprintf("live session other than you has role %q", role)
		if group != "" {
			what += fmt.Sprintf(" in group %q", group)
		}
		return wire.Session{}, 0, refuse(wire.ErrUnknownTo, "no %s", what)
	}
	if n == 1 {
		n = 0
	}
	return picked, n, nil
}

// one is the single session where matches, refusing with unknown_recipient when there is none and
// ambiguous_title, with the candidates, when there is more than one. what completes "no ..." and
// narrow says how to pick one.
func (s *Store) one(ctx context.Context, q querier, what, narrow, where string, args ...any) (wire.Session, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions WHERE `+where+` ORDER BY host, id`, args...)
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
		return wire.Session{}, refuse(wire.ErrUnknownTo, "no %s", what)
	case 1:
		return found[0], nil
	}
	e := refuse(wire.ErrAmbiguous, "more than one %s; %s", what, narrow)
	e.Candidates = found
	return wire.Session{}, e
}

const messageCols = `id, thread, from_id, from_host, from_title, to_id, to_host, to_title, kind, text, state, reason, sent, updated, person`

func scanMessage(r scanner) (wire.Message, error) {
	var m wire.Message
	var sent, updated int64
	err := r.Scan(&m.ID, &m.Thread, &m.From, &m.FromHost, &m.FromTitle, &m.To, &m.ToHost, &m.ToTitle,
		&m.Kind, &m.Text, &m.State, &m.Reason, &sent, &updated, &m.Person)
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

// send stores a message from the session from, queued. req.To starts a new thread; req.Thread
// replies on one, to its other participant. A repeated req.ID returns the stored message unchanged.
func (s *Store) send(ctx context.Context, from string, req wire.SendRequest) (wire.Message, error) {
	if req.ID == "" {
		return wire.Message{}, refuse(wire.ErrBadRequest, "a message needs an id")
	}
	if req.Text == "" {
		return wire.Message{}, refuse(wire.ErrBadRequest, "a message needs text")
	}
	if len(req.Text) > wire.MaxText {
		return wire.Message{}, refuse(wire.ErrTooLarge, "text is %d bytes; the most is %d", len(req.Text), wire.MaxText)
	}
	if n := btoi(req.To != "") + btoi(req.Role != "") + btoi(req.Thread != ""); n != 1 {
		return wire.Message{}, refuse(wire.ErrBadRequest, "give exactly one of to, role and thread")
	}
	if req.Group != "" && req.Role == "" {
		return wire.Message{}, refuse(wire.ErrBadRequest, "a group narrows a role; give one")
	}
	kind := req.Kind
	switch kind {
	case "":
		kind = wire.KindMessage
	case wire.KindMessage:
	default:
		return wire.Message{}, refuse(wire.ErrBadRequest, "unknown kind %q", kind)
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

	sender, err := s.session(ctx, tx, from, wire.ErrUnknownSender)
	if err != nil {
		return wire.Message{}, err
	}
	t := now()
	var recipient wire.Session
	var picked int
	thread := req.Thread
	if thread == "" {
		if req.Role != "" {
			recipient, picked, err = s.resolveRole(ctx, tx, sender.ID, req.Role, req.Group)
		} else {
			recipient, err = s.resolve(ctx, tx, req.To)
		}
		if err != nil {
			tx.Rollback()
			s.countUnreached(ctx, err, req.Role != "", t)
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
		var muted bool
		err := tx.QueryRowContext(ctx, `SELECT a, b, muted FROM threads WHERE id = ?`, thread).Scan(&a, &b, &muted)
		if errors.Is(err, sql.ErrNoRows) {
			return wire.Message{}, refuse(wire.ErrUnknownThread, "no thread %q of yours", thread)
		} else if err != nil {
			return wire.Message{}, err
		}
		other, err := s.otherParty(ctx, tx, sender, a, b)
		if err != nil {
			return wire.Message{}, err
		}
		if other == "" {
			return wire.Message{}, refuse(wire.ErrUnknownThread, "no thread %q of yours", thread)
		}
		if muted {
			return wire.Message{}, refuse(wire.ErrMuted, "a person has muted thread %s; send nothing more on it", thread)
		}
		if recipient, err = s.session(ctx, tx, other, wire.ErrUnknownTo); err != nil {
			return wire.Message{}, err
		}
		if recipient, err = s.successor(ctx, tx, recipient, sender.ID); err != nil {
			return wire.Message{}, err
		}
		if recipient.Status == wire.StatusGone {
			return wire.Message{}, s.ended(ctx, tx, recipient, sender.ID)
		}
		if recipient.ID == sender.ID {
			return wire.Message{}, refuse(wire.ErrSelf, "a session can't message itself")
		}
	}

	for _, sess := range []wire.Session{sender, recipient} {
		if sess.Muted {
			return wire.Message{}, refuse(wire.ErrMuted, "a person has muted %s/%s; send nothing more to or from it",
				sess.Host, sess.Title)
		}
	}
	// Counted in the insert's transaction, which holds the write lock, so concurrent sends can't
	// both see room for one.
	if err := s.checkLimits(ctx, tx, sender, recipient, thread, req.Thread != "", t); err != nil {
		return wire.Message{}, err
	}
	if err := checkQueue(ctx, tx, recipient); err != nil {
		return wire.Message{}, err
	}

	m := wire.Message{
		ID: req.ID, Thread: thread,
		From: sender.ID, FromHost: sender.Host, FromTitle: sender.Title,
		To: recipient.ID, ToHost: recipient.Host, ToTitle: recipient.Title,
		Kind: kind, Text: req.Text, State: wire.StateQueued, Picked: picked,
		Sent: fromNanos(t), Updated: fromNanos(t),
	}
	if err := insert(ctx, tx, m, t); err != nil {
		return wire.Message{}, err
	}
	return m, tx.Commit()
}

// countUnreached counts a send refused because what it named, a title or a role, was no live
// session or more than one. It adds to the hour's count rather than storing the send, so storage
// grows by the hour, not by the send. A failure to count leaves the refusal as the sender's answer.
func (s *Store) countUnreached(ctx context.Context, refusal error, byRole bool, t int64) {
	var we *wire.Error
	if !errors.As(refusal, &we) || (we.Code != wire.ErrUnknownTo && we.Code != wire.ErrAmbiguous) {
		return
	}
	hour := t - t%int64(time.Hour)
	_, _ = s.db.ExecContext(ctx, `INSERT INTO unreached (hour, reason, by_role, n) VALUES (?, ?, ?, 1)
		ON CONFLICT (hour, reason, by_role) DO UPDATE SET n = n + 1`, hour, string(we.Code), byRole)
}

// otherParty is the party of the thread between a and b that sender isn't, or "" when sender is in
// neither. A party is matched by ID, or, once it has ended, by the host and title of the session that
// took its place after a restart or a Claude Code /clear, or by being its successor by seat.
func (s *Store) otherParty(ctx context.Context, q querier, sender wire.Session, a, b string) (string, error) {
	switch sender.ID {
	case a:
		return b, nil
	case b:
		return a, nil
	}
	for _, p := range [][2]string{{a, b}, {b, a}} {
		party, err := s.session(ctx, q, p[0], wire.ErrUnknownThread)
		var we *wire.Error
		if errors.As(err, &we) {
			continue
		} else if err != nil {
			return "", err
		}
		if party.Status != wire.StatusGone {
			continue
		}
		if party.Host == sender.Host && party.Title == sender.Title {
			return p[1], nil
		}
		// The other party is left out of the seat's holders, as a sender is when it replies.
		if next, err := s.successor(ctx, q, party, p[1]); err == nil && next.ID == sender.ID {
			return p[1], nil
		} else if err != nil && !errors.As(err, &we) {
			return "", err
		}
	}
	return "", nil
}

// successor is the session that took party's place once it ended: the live session with its host
// and title, or else the one live session on its host, other than sender, in its group with one of
// its roles, as a seat relaunched under a new title is. It is party itself when party hasn't ended or
// nothing took its place. Two sessions with the role are no successor, since the message would be
// a guess between them. Nor is any session by role when party shared its role as it ended, as a
// repo's workers do: a stop or merge meant for one would act on another's work.
func (s *Store) successor(ctx context.Context, q querier, party wire.Session, sender string) (wire.Session, error) {
	if party.Status != wire.StatusGone {
		return party, nil
	}
	next, err := s.one(ctx, q, fmt.Sprintf("live session is %s/%s", party.Host, party.Title), "end all but one",
		`status != ? AND host = ? AND title = ?`, string(wire.StatusGone), party.Host, party.Title)
	var we *wire.Error
	if !errors.As(err, &we) || we.Code != wire.ErrUnknownTo {
		return next, err
	}
	seats, err := s.holders(ctx, q, party, sender, party.Host)
	if err != nil || len(seats) != 1 {
		return party, err
	}
	if shared, err := s.sharedRole(ctx, q, party); err != nil || shared {
		return party, err
	}
	return seats[0], nil
}

// withRole is the condition that a session has one of the roles in a JSON array.
const withRole = `EXISTS (SELECT 1 FROM json_each(sessions.roles) WHERE value IN (SELECT value FROM json_each(?)))`

// sharedRole reports whether another session on party's host, in its group with one of its roles,
// was registered by the last report that had party and has been seen since. Every session that ran
// beside party as it ended is one, including a live one that a single report missed.
func (s *Store) sharedRole(ctx context.Context, q querier, party wire.Session) (bool, error) {
	roles, err := json.Marshal(nonNil(party.Roles))
	if err != nil {
		return false, err
	}
	ended := party.LastSeen.UnixNano()
	var shared bool
	err = q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sessions
		WHERE id != ? AND host = ? AND grp = ? AND first_seen <= ? AND last_seen >= ? AND `+withRole+`)`,
		party.ID, party.Host, party.Group, ended, ended, string(roles)).Scan(&shared)
	return shared, err
}

// holders is the live sessions other than sender in party's group that have one of its roles, on
// host when it is set.
func (s *Store) holders(ctx context.Context, q querier, party wire.Session, sender, host string) ([]wire.Session, error) {
	if len(party.Roles) == 0 {
		return nil, nil
	}
	roles, err := json.Marshal(party.Roles)
	if err != nil {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions
		WHERE status != ? AND id != ? AND grp = ? AND (? = '' OR host = ?) AND `+withRole+`
		ORDER BY host, title, id`, string(wire.StatusGone), sender, party.Group, host, host, string(roles))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []wire.Session
	for rows.Next() {
		sess, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

// ended refuses a reply to party, which has ended with nothing to take its place, naming the live
// sessions on any host that hold its role in its group, so the sender can start a thread with one.
func (s *Store) ended(ctx context.Context, q querier, party wire.Session, sender string) error {
	seats, err := s.holders(ctx, q, party, sender, "")
	if err != nil {
		return err
	}
	name := party.Host + "/" + party.Title
	if len(party.Roles) == 0 {
		return refuse(wire.ErrEnded, "%s has ended, and no live session has taken its place; start a new thread with send", name)
	}
	role := fmt.Sprintf("role %s", strings.Join(party.Roles, " or "))
	if party.Group != "" {
		role += fmt.Sprintf(" in group %s", party.Group)
	}
	if len(seats) == 0 {
		return refuse(wire.ErrEnded, "%s has ended, and no live session has its %s; start a new thread with send", name, role)
	}
	names := make([]string, len(seats))
	for i, sess := range seats {
		names[i] = sess.Host + "/" + sess.Title
	}
	e := refuse(wire.ErrEnded, "%s has ended; the live sessions with its %s: %s. Send to one of them to start a new thread",
		name, role, strings.Join(names, ", "))
	e.Candidates = seats
	return e
}

// checkQueue refuses a message to recipient when it already has wire.MaxQueued waiting.
func checkQueue(ctx context.Context, tx *sql.Tx, recipient wire.Session) error {
	var queued int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE to_id = ? AND state = ?`,
		recipient.ID, string(wire.StateQueued)).Scan(&queued); err != nil {
		return err
	}
	if queued >= wire.MaxQueued {
		return refuse(wire.ErrQueueFull, "%s already has %d messages waiting; try again once some are delivered",
			recipient.Title, queued)
	}
	return nil
}

// insert stores m, sent at t, and makes it its thread's newest.
func insert(ctx context.Context, tx *sql.Tx, m wire.Message, t int64) error {
	res, err := tx.ExecContext(ctx, `INSERT INTO messages (`+messageCols+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.ID, m.Thread, m.From, m.FromHost, m.FromTitle, m.To, m.ToHost, m.ToTitle,
		string(m.Kind), m.Text, string(m.State), m.Reason, t, t, m.Person)
	if err != nil {
		return err
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE threads SET last = ? WHERE id = ?`, seq, m.Thread)
	return err
}

// checkLimits refuses a send that would take sender past its rate, the pair past theirs, or a reply
// past its thread's turn cap.
func (s *Store) checkLimits(ctx context.Context, tx *sql.Tx, sender, recipient wire.Session, thread string, reply bool, t int64) error {
	l := s.limits
	if reply {
		var turns int
		// A person's posts aren't the agents' turns.
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE thread = ? AND person = 0`, thread).Scan(&turns); err != nil {
			return err
		}
		if turns >= l.ThreadTurns {
			return refuse(wire.ErrThreadTurns, "thread %s has reached its limit of %d messages; stop here, or start a new "+
				"thread with send only if the work needs more", thread, l.ThreadTurns)
		}
	}
	since := t - int64(rateWindow)
	// retry is how long until the oldest message in the window leaves it.
	retry := func(oldest int64) string {
		return fmt.Sprintf("%ds", int64(math.Ceil(float64(oldest+int64(rateWindow)-t)/float64(time.Second))))
	}
	var n int
	var oldest int64
	if err := tx.QueryRowContext(ctx, `SELECT count(*), coalesce(min(sent), 0) FROM messages WHERE from_id = ? AND sent > ?`,
		sender.ID, since).Scan(&n, &oldest); err != nil {
		return err
	}
	if n >= l.SenderPerMinute {
		return refuse(wire.ErrSenderRate, "you've sent %d messages in the last minute, the most allowed; try again in %s",
			n, retry(oldest))
	}
	if err := tx.QueryRowContext(ctx, `SELECT count(*), coalesce(min(sent), 0) FROM messages
		WHERE ((from_id = ? AND to_id = ?) OR (from_id = ? AND to_id = ?)) AND sent > ?`,
		sender.ID, recipient.ID, recipient.ID, sender.ID, since).Scan(&n, &oldest); err != nil {
		return err
	}
	if n >= l.PairPerMinute {
		return refuse(wire.ErrPairRate, "you and %s have exchanged %d messages in the last minute, the most allowed; "+
			"try again in %s", recipient.Title, n, retry(oldest))
	}
	return nil
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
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

// setState records a message's delivery state and the reason for it. A daemon can report a state
// again, as when the broker's answer was lost, so updated stays when the message first reached it:
// Stats counts a delivered message's wait to then.
func (s *Store) setState(ctx context.Context, id string, st wire.State, reason string) error {
	switch st {
	case wire.StateQueued, wire.StateDelivered, wire.StateHeld, wire.StateFailed, wire.StateUnconfirmed:
	default:
		return refuse(wire.ErrBadRequest, "unknown state %q", st)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if st == wire.StateFailed {
		if moved, err := s.forward(ctx, tx, id); err != nil || moved {
			if err != nil {
				return err
			}
			return tx.Commit()
		}
	}
	res, err := tx.ExecContext(ctx, `UPDATE messages SET state = ?1, reason = ?2,
		updated = CASE WHEN state = ?1 THEN updated ELSE ?3 END WHERE id = ?4`, string(st), reason, now(), id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return refuse(wire.ErrNotFound, "no message %q", id)
	}
	return tx.Commit()
}

// forward sends the waiting message id on to its recipient's successor, queued, when the recipient
// has ended since it was sent and something has taken its place, and reports whether it did. A
// daemon fails a message whose session ended before it was delivered; this is what the sender would
// have got by replying after the end.
func (s *Store) forward(ctx context.Context, tx *sql.Tx, id string) (bool, error) {
	m, err := scanMessage(tx.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) || err == nil && m.State != wire.StateQueued && m.State != wire.StateHeld {
		return false, nil
	} else if err != nil {
		return false, err
	}
	to, err := s.session(ctx, tx, m.To, wire.ErrUnknownTo)
	var we *wire.Error
	if errors.As(err, &we) || err == nil && to.Status != wire.StatusGone {
		return false, nil
	} else if err != nil {
		return false, err
	}
	next, err := s.successor(ctx, tx, to, m.From)
	if errors.As(err, &we) || err == nil && (next.ID == to.ID || next.ID == m.From || next.Muted) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if err := checkQueue(ctx, tx, next); err != nil {
		return false, nil
	}
	_, err = tx.ExecContext(ctx, `UPDATE messages SET to_id = ?, to_host = ?, to_title = ?, state = ?, reason = '', updated = ?
		WHERE id = ?`, next.ID, next.Host, next.Title, string(wire.StateQueued), now(), id)
	return err == nil, err
}

// pending lists the queued messages for sessions on host, oldest first.
// A successor's first message on a thread starts with what came before it.
func (s *Store) pending(ctx context.Context, host string) ([]wire.Message, error) {
	msgs, err := s.queryMessages(ctx, `WHERE state = ? AND to_host = ? ORDER BY seq`, string(wire.StateQueued), host)
	if err != nil {
		return nil, err
	}
	for i := range msgs {
		if msgs[i].Text, err = s.withContext(ctx, msgs[i]); err != nil {
			return nil, err
		}
	}
	return msgs, nil
}

// maxQuoted bounds how much of the message before a successor's first one it is shown.
const maxQuoted = 1000

// withContext is m's text, led, when m is the first its recipient has on a thread that was with an
// earlier session of the same host and title, by the thread's message before it: that session's
// context, which the recipient would have needed, went with it.
func (s *Store) withContext(ctx context.Context, m wire.Message) (string, error) {
	// The newest message before m on its thread, when m's recipient isn't one of the thread's parties
	// and isn't in any message before m.
	before, err := scanMessage(s.db.QueryRowContext(ctx, `WITH m AS (SELECT seq FROM messages WHERE id = ?)
		SELECT `+messageCols+` FROM messages
		WHERE thread = ? AND seq < (SELECT seq FROM m)
			AND NOT EXISTS (SELECT 1 FROM threads WHERE id = ? AND ? IN (a, b))
			AND NOT EXISTS (SELECT 1 FROM messages e WHERE e.thread = ? AND e.seq < (SELECT seq FROM m) AND ? IN (e.from_id, e.to_id))
		ORDER BY seq DESC LIMIT 1`, m.ID, m.Thread, m.Thread, m.To, m.Thread, m.To))
	if errors.Is(err, sql.ErrNoRows) {
		return m.Text, nil
	} else if err != nil {
		return "", err
	}
	who := "from a person"
	if !before.Person {
		who = "from " + before.FromHost + "/" + before.FromTitle
	}
	earlier, err := s.earlier(ctx, m)
	if err != nil {
		return "", err
	}
	quoted := before.Text
	if len(quoted) > maxQuoted {
		cut := maxQuoted
		for cut > 0 && !utf8.RuneStart(quoted[cut]) {
			cut--
		}
		quoted = quoted[:cut] + "…"
	}
	return fmt.Sprintf("[this thread was with an earlier session titled %s, which has ended; "+
		"the thread's message before this one, %s: %q]\n%s", earlier, who, quoted, m.Text), nil
}

// earlier is the host/title of the party of m's thread whose place m's recipient took: the party that
// is neither m's sender nor a session with its host and title.
func (s *Store) earlier(ctx context.Context, m wire.Message) (string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT host, title FROM sessions
		WHERE id IN (SELECT a FROM threads WHERE id = ? UNION SELECT b FROM threads WHERE id = ?)
			AND id != ? AND NOT (host = ? AND title = ?)`, m.Thread, m.Thread, m.From, m.FromHost, m.FromTitle)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var found []string
	for rows.Next() {
		var host, title string
		if err := rows.Scan(&host, &title); err != nil {
			return "", err
		}
		found = append(found, host+"/"+title)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if len(found) != 1 {
		// A person's post, or a sender that took its party's place by seat, matches both: the
		// recipient's own title is right after a restart, whose successor keeps it.
		return m.ToHost + "/" + m.ToTitle, nil
	}
	return found[0], nil
}

// maxInboxLimit means defaultInboxLimit or maxInboxLimit.
// MaxInboxLimit means DefaultInboxLimit or MaxInboxLimit.
func (s *Store) inbox(ctx context.Context, sessionID string, limit int) ([]wire.Message, error) {
	if sessionID == "" {
		// A person's posts have no sender, so an empty ID would list them all.
		return nil, refuse(wire.ErrBadRequest, "an inbox needs a session")
	}
	if limit <= 0 {
		limit = defaultInboxLimit
	}
	limit = min(limit, maxInboxLimit)
	return s.queryMessages(ctx, `WHERE from_id = ? OR to_id = ? ORDER BY seq DESC LIMIT ?`, sessionID, sessionID, limit)
}

// syncHost records reports as the whole of host's sessions: each is registered or updated, and any
// other live session on host is marked gone. A session that moved here from another host moves.
func (s *Store) syncHost(ctx context.Context, host string, reports []wire.Report) error {
	if host == "" {
		return refuse(wire.ErrBadRequest, "a report needs a host")
	}
	for _, r := range reports {
		if r.ID == "" || r.Title == "" {
			return refuse(wire.ErrBadRequest, "a session needs an id and a title")
		}
		if !wire.KnownHarness(r.Harness) {
			return refuse(wire.ErrBadRequest, "unknown harness %q", r.Harness)
		}
		switch r.Status {
		case wire.StatusIdle, wire.StatusBusy:
		default:
			return refuse(wire.ErrBadRequest, "a reported session is idle or busy, not %q", r.Status)
		}
		if err := wire.ValidRoles(r.Roles); err != nil {
			return refuse(wire.ErrBadRequest, "session %s: %v", r.ID, err)
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	t := now()
	// Mark the host's sessions gone first; the upserts below bring back the ones still reported.
	if _, err := tx.ExecContext(ctx, `UPDATE sessions SET status = ?, waiting = 0 WHERE host = ? AND status != ?`,
		string(wire.StatusGone), host, string(wire.StatusGone)); err != nil {
		return err
	}
	for _, r := range reports {
		roles, err := json.Marshal(nonNil(r.Roles))
		if err != nil {
			return err
		}
		// A new session starts as muted as the newest ended one of its host and title, the session it
		// takes the place of after a restart or /clear, so a person's mute follows the session.
		_, err = tx.ExecContext(ctx, `
			INSERT INTO sessions (id, host, title, grp, roles, harness, status, waiting, first_seen, last_seen, muted)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, coalesce((SELECT muted FROM sessions
				WHERE host = ? AND title = ? AND status = ? AND id != ? ORDER BY last_seen DESC, rowid DESC LIMIT 1), 0))
			ON CONFLICT (id) DO UPDATE SET host = excluded.host, title = excluded.title, grp = excluded.grp,
				roles = excluded.roles, harness = excluded.harness, status = excluded.status,
				waiting = excluded.waiting, last_seen = excluded.last_seen`,
			r.ID, host, r.Title, r.Group, string(roles), string(r.Harness), string(r.Status), r.Waiting, t, t,
			host, r.Title, string(wire.StatusGone), r.ID)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// message is one message by ID.
func (s *Store) message(ctx context.Context, id string) (wire.Message, error) {
	m, err := scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return wire.Message{}, refuse(wire.ErrNotFound, "no message %q", id)
	}
	return m, err
}
