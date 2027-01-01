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
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/awojtas/agentbus/v3/internal/title"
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

// unheardAfter is how old a host's last report can be before the host counts as not heard from. A
// daemon reports every 30 seconds, so an older one means it missed two. The CLI allows 30 seconds
// before a queued send, which has itself waited wire.SendWait: the same two reports.
const unheardAfter = 60 * time.Second

const sessionCols = `id, host, title, grp, roles, purpose, harness, status, waiting, last_seen, muted`

type scanner interface{ Scan(...any) error }

func scanSession(r scanner) (wire.Session, error) {
	var s wire.Session
	var seen int64
	var roles string
	if err := r.Scan(&s.ID, &s.Host, &s.Title, &s.Group, &roles, &s.Purpose, &s.Harness, &s.Status, &s.Waiting, &seen, &s.Muted); err != nil {
		return s, err
	}
	s.LastSeen = fromNanos(seen)
	s.Unheard = s.Status != wire.StatusGone && seen < now()-int64(unheardAfter)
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
// host's sync time, the same for all its sessions), then the newest registration. One stopped on a
// person goes after all of those, since an answer can take days, then one whose host hasn't been
// heard from, since its status is only what it last was. A muted one goes last, since a send to it
// is refused and a retry would pick it again.
func (s *Store) resolveRole(ctx context.Context, q querier, from, role, group string) (wire.Session, int, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions
		WHERE status != ? AND id != ? AND (? = '' OR grp = ?) AND EXISTS (SELECT 1 FROM json_each(sessions.roles) WHERE value = ?)
		ORDER BY muted, last_seen < ?, waiting, status = ? DESC,
			max(coalesce((SELECT max(seq) FROM messages WHERE from_id = sessions.id), 0),
				coalesce((SELECT max(seq) FROM messages WHERE to_id = sessions.id), 0)) DESC,
			rowid DESC`,
		string(wire.StatusGone), from, group, group, role, now()-int64(unheardAfter), string(wire.StatusIdle))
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

const messageCols = `id, thread, from_id, from_host, from_title, to_id, to_host, to_title, kind, text, state, reason, sent, updated, person, withdrawing`

func scanMessage(r scanner) (wire.Message, error) {
	var m wire.Message
	var sent, updated int64
	err := r.Scan(&m.ID, &m.Thread, &m.From, &m.FromHost, &m.FromTitle, &m.To, &m.ToHost, &m.ToTitle,
		&m.Kind, &m.Text, &m.State, &m.Reason, &sent, &updated, &m.Person, &m.Withdrawing)
	m.Withdrawing = m.Withdrawing && m.State == wire.StateQueued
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
		// A session is a party by its ID alone: one that restarts, or runs Claude Code's /clear, is a
		// new session, with none of its threads.
		var other string
		switch sender.ID {
		case a:
			other = b
		case b:
			other = a
		default:
			return wire.Message{}, refuse(wire.ErrUnknownThread, "no thread %q of yours", thread)
		}
		if muted {
			return wire.Message{}, refuse(wire.ErrMuted, "a person has muted thread %s; send nothing more on it", thread)
		}
		if recipient, err = s.session(ctx, tx, other, wire.ErrUnknownTo); err != nil {
			return wire.Message{}, err
		}
		if recipient.Status == wire.StatusGone {
			return wire.Message{}, s.ended(ctx, tx, recipient, sender.ID)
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

// ended refuses a message to party, which has ended, naming the live sessions other than sender that
// the sender could start a new thread with. Nothing goes to one of them unasked: the broker can't tell
// a relaunched seat from the next of a repo's workers, whom a stop or merge wasn't meant for.
func (s *Store) ended(ctx context.Context, q querier, party wire.Session, sender string) error {
	seats, err := s.holders(ctx, q, party, sender)
	if err != nil {
		return err
	}
	name := party.Host + "/" + party.Title
	has := "its host and title"
	if len(party.Roles) > 0 {
		has += " or its role " + strings.Join(party.Roles, " or ")
		if party.Group != "" {
			has += " in group " + party.Group
		}
	}
	if len(seats) == 0 {
		return refuse(wire.ErrEnded, "%s has ended, and no live session has %s; start a new thread with send", name, has)
	}
	names := make([]string, len(seats))
	for i, sess := range seats {
		names[i] = sess.Host + "/" + sess.Title
	}
	e := refuse(wire.ErrEnded, "%s has ended; the live sessions with %s: %s. Send to one of them to start a new thread",
		name, has, strings.Join(names, ", "))
	e.Candidates = seats
	return e
}

// holders is the live sessions other than sender that hold party's seat: one with its host and title,
// first, and those in its group, on any host, with one of its roles.
func (s *Store) holders(ctx context.Context, q querier, party wire.Session, sender string) ([]wire.Session, error) {
	roles, err := json.Marshal(nonNil(party.Roles))
	if err != nil {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions
		WHERE status != ?1 AND id != ?2 AND ((host = ?3 AND title = ?4) OR (grp = ?5 AND EXISTS (
			SELECT 1 FROM json_each(sessions.roles) WHERE value IN (SELECT value FROM json_each(?6)))))
		ORDER BY (host = ?3 AND title = ?4) DESC, host, title, id`,
		string(wire.StatusGone), sender, party.Host, party.Title, party.Group, string(roles))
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
	res, err := tx.ExecContext(ctx, `INSERT INTO messages (`+messageCols+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.ID, m.Thread, m.From, m.FromHost, m.FromTitle, m.To, m.ToHost, m.ToTitle,
		string(m.Kind), m.Text, string(m.State), m.Reason, t, t, m.Person, m.Withdrawing)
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
// Stats counts a delivered message's wait to then. One reported held after its recipient ended, as
// when the report was retried, is stored as settleHeld leaves it. A withdrawal changes only a message
// still queued: one a mute has failed meanwhile stays failed.
func (s *Store) setState(ctx context.Context, id string, st wire.State, reason string) error {
	switch st {
	case wire.StateQueued, wire.StateDelivered, wire.StateHeld, wire.StateFailed, wire.StateUnconfirmed, wire.StateWithdrawn:
	default:
		return refuse(wire.ErrBadRequest, "unknown state %q", st)
	}
	if st == wire.StateHeld {
		// Should the recipient end between this and the update, the next report from any host settles it.
		var ended bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM messages m JOIN sessions s ON s.id = m.to_id
			WHERE m.id = ? AND s.status = ?)`, id, string(wire.StatusGone)).Scan(&ended); err != nil {
			return err
		}
		if ended {
			st, reason = wire.StateUnconfirmed, heldEndedReason
		}
	}
	res, err := s.db.ExecContext(ctx, `UPDATE messages SET state = ?1, reason = ?2,
		updated = CASE WHEN state = ?1 THEN updated ELSE ?3 END
		WHERE id = ?4 AND (?1 != ?5 OR state = ?6)`,
		string(st), reason, now(), id, string(wire.StateWithdrawn), string(wire.StateQueued))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		_, err := s.message(ctx, id)
		return err
	}
	return nil
}

// withdraw asks for from's message id to be taken back, if it is still queued, and returns the
// message. The request is kept until the recipient's daemon settles it: the daemon may already be
// handing the message over, so the broker can't tell whether it was in time. away reports that the
// recipient's host has stopped reporting, so an answer isn't expected soon.
func (s *Store) withdraw(ctx context.Context, id, from string) (m wire.Message, away bool, err error) {
	if from == "" {
		// A person's posts have no sender.
		return m, false, refuse(wire.ErrBadRequest, "a withdrawal needs a session")
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE messages SET withdrawing = 1 WHERE id = ? AND from_id = ? AND state = ?`,
		id, from, string(wire.StateQueued)); err != nil {
		return m, false, err
	}
	m, err = scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE id = ? AND from_id = ?`, id, from))
	if errors.Is(err, sql.ErrNoRows) {
		return m, false, refuse(wire.ErrNotFound, "no message %q of yours", id)
	} else if err != nil {
		return m, false, err
	}
	err = s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sessions WHERE id = ? AND status != ? AND last_seen < ?)`,
		m.To, string(wire.StatusGone), now()-int64(unheardAfter)).Scan(&away)
	return m, away, err
}

// tooLate refuses to withdraw m, which is no longer queued, saying what became of it.
func tooLate(m wire.Message) *wire.Error {
	to := m.ToHost + "/" + m.ToTitle
	what := "it has been delivered to " + to
	switch m.State {
	case wire.StateHeld:
		what = "it has reached " + to + ", where it is held for its owner's approval"
	case wire.StateFailed:
		what = "it had already failed: " + m.Reason
	case wire.StateUnconfirmed:
		what = "it may have reached " + to + ": " + m.Reason
	}
	return refuse(wire.ErrTooLate, "too late to withdraw %s: %s", m.ID, what)
}

// heldEndedReason is why a held message whose recipient ended is unconfirmed.
const heldEndedReason = "the session ended while the message was held for its owner's approval, so whether it was approved isn't known"

// settleHeld makes each message held for a session that has ended unconfirmed, and returns how many
// it settled: nobody can approve one now. It isn't failed, since the receipt of an approval goes only
// to the daemon process that delivered the message, so one approved after that daemon restarted
// still reads held.
func (s *Store) settleHeld(ctx context.Context) (int, error) {
	return affected(s.db.ExecContext(ctx, `UPDATE messages SET state = ?, reason = ?, updated = ?
		WHERE state = ? AND to_id IN (SELECT id FROM sessions WHERE status = ?)`,
		string(wire.StateUnconfirmed), heldEndedReason, now(), string(wire.StateHeld), string(wire.StatusGone)))
}

// pending lists the queued messages for sessions on host, oldest first.
func (s *Store) pending(ctx context.Context, host string) ([]wire.Message, error) {
	return s.queryMessages(ctx, `WHERE state = ? AND to_host = ? ORDER BY seq`, string(wire.StateQueued), host)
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
	// The daemon cleans titles too; one from before it did doesn't.
	titles := make([]string, len(reports))
	for i, r := range reports {
		titles[i] = r.Title
	}
	reports = slices.Clone(reports)
	for i, t := range title.CleanAll(titles) {
		reports[i].Title = t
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
		if err := wire.ValidPurpose(r.Purpose); err != nil {
			return refuse(wire.ErrBadRequest, "%v", err)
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
			INSERT INTO sessions (id, host, title, grp, roles, purpose, harness, status, waiting, first_seen, last_seen, muted)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, coalesce((SELECT muted FROM sessions
				WHERE host = ? AND title = ? AND status = ? AND id != ? ORDER BY last_seen DESC, rowid DESC LIMIT 1), 0))
			ON CONFLICT (id) DO UPDATE SET host = excluded.host, title = excluded.title, grp = excluded.grp,
				roles = excluded.roles, purpose = excluded.purpose, harness = excluded.harness, status = excluded.status,
				waiting = excluded.waiting, last_seen = excluded.last_seen`,
			r.ID, host, r.Title, r.Group, string(roles), r.Purpose, string(r.Harness), string(r.Status), r.Waiting, t, t,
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
