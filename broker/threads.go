package broker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/awojtas/agentbus/v3/wire"
)

const defaultThreadPage = 50

// muteReason is the reason a message waiting when its thread or session was muted fails with.
const muteReason = "a person muted it before it was delivered"

func pageSize(limit, def int) int {
	if limit <= 0 {
		return def
	}
	return min(limit, wire.MaxThreadPage)
}

// lineage finds the sessions name stands for: the one whose ID it is, or else every session, live or
// gone, whose title or host/title it is, so a session that restarted names its predecessors too. A
// title on more than one host is ambiguous_title.
func (s *Store) lineage(ctx context.Context, q querier, name string) ([]string, error) {
	if name == "" {
		return nil, refuse(wire.ErrBadRequest, "no session named")
	}
	var id string
	if err := q.QueryRowContext(ctx, `SELECT id FROM sessions WHERE id = ?`, name).Scan(&id); err == nil {
		return []string{id}, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, `SELECT `+sessionCols+` FROM sessions
		WHERE title = ? OR host || '/' || title = ? ORDER BY host, id`, name, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []wire.Session
	var ids []string
	hosts := map[string]bool{}
	for rows.Next() {
		sess, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		found, ids, hosts[sess.Host] = append(found, sess), append(ids, sess.ID), true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	switch {
	case len(found) == 0:
		return nil, refuse(wire.ErrUnknownTo, "no session is %q", name)
	case len(hosts) > 1:
		e := refuse(wire.ErrAmbiguous, "sessions on more than one host are %q; name one by host/title", name)
		e.Candidates = found
		return nil, e
	}
	return ids, nil
}

// likeLiteral escapes what LIKE reads as a wildcard, for a pattern with ESCAPE '\'.
var likeLiteral = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// threads lists a page of the threads f keeps, newest activity first, its Session by lineage, and
// those older than before, a page's Next, when it is set.
func (s *Store) threads(ctx context.Context, f wire.ThreadFilter, before string, limit int) (wire.ThreadPage, error) {
	if len(f.Text) > wire.MaxSearch {
		return wire.ThreadPage{}, refuse(wire.ErrBadRequest, "the text to find is %d bytes; the most is %d", len(f.Text), wire.MaxSearch)
	}
	// SQLite ends a pattern at a NUL, which would match more than was asked for.
	if !utf8.ValidString(f.Text) || strings.ContainsRune(f.Text, 0) {
		return wire.ThreadPage{}, refuse(wire.ErrBadRequest, "the text to find isn't valid text")
	}
	after, of, err := s.listing(ctx, f.Session, before)
	if err != nil {
		return wire.ThreadPage{}, err
	}
	where := `last > 0`
	var args []any
	keep := func(cond string, vals ...any) {
		where += ` AND ` + cond
		args = append(args, vals...)
	}
	if after != 0 {
		keep(`last < ?`, after)
	}
	if f.Session != "" {
		keep(`(a IN (SELECT value FROM json_each(?)) OR b IN (SELECT value FROM json_each(?)))`, of, of)
	}
	if f.Group != "" {
		keep(`(a IN (SELECT id FROM sessions WHERE grp = ?) OR b IN (SELECT id FROM sessions WHERE grp = ?))`, f.Group, f.Group)
	}
	if f.Text != "" {
		keep(`id IN (SELECT thread FROM messages WHERE text LIKE ? ESCAPE '\')`, "%"+likeLiteral.Replace(f.Text)+"%")
	}
	if f.NoReply != 0 {
		from, _, err := s.countedFrom(ctx, now()-int64(f.NoReply))
		if err != nil {
			return wire.ThreadPage{}, err
		}
		keep(`id IN (`+noReply+`)`, from)
	}
	limit = pageSize(limit, defaultThreadPage)
	// One more than the page, to know whether there is a next.
	rows, err := s.db.QueryContext(ctx, `SELECT id, last FROM threads WHERE `+where+` ORDER BY last DESC LIMIT ?`,
		append(args, limit+1)...)
	if err != nil {
		return wire.ThreadPage{}, err
	}
	return s.page(ctx, rows, limit, "")
}

// failed lists the agents' messages sent since from that failed, newest first, each as its thread
// with Last that message: what stats counts as failed, so not those a mute failed. session, before
// and limit are as for threads.
func (s *Store) failed(ctx context.Context, session, before string, from time.Time, limit int) (wire.ThreadPage, error) {
	after, of, err := s.listing(ctx, session, before)
	if err != nil {
		return wire.ThreadPage{}, err
	}
	limit = pageSize(limit, defaultThreadPage)
	// From where stats counts, so the list is what it counted.
	start := max(from.UnixNano(), s.cutoff())
	rows, err := s.db.QueryContext(ctx, `SELECT m.thread, m.seq FROM messages m JOIN threads t ON t.id = m.thread
		WHERE m.state = ? AND m.person = 0 AND m.reason != ? AND m.sent >= ?
		AND (? = '' OR t.a IN (SELECT value FROM json_each(?)) OR t.b IN (SELECT value FROM json_each(?)))
		AND (? = 0 OR m.seq < ?)
		ORDER BY m.seq DESC LIMIT ?`, string(wire.StateFailed), muteReason, start,
		session, of, of, after, after, limit+1)
	if err != nil {
		return wire.ThreadPage{}, err
	}
	return s.page(ctx, rows, limit, wire.StateFailed)
}

// queued lists every message still queued, a person's included, oldest first, each as its thread with
// Last that message and Queued set. It has no period: what has waited longest matters most. session
// and limit are as for threads, and before is a page's Next.
func (s *Store) queued(ctx context.Context, session, before string, limit int) (wire.ThreadPage, error) {
	after, of, err := s.listing(ctx, session, before)
	if err != nil {
		return wire.ThreadPage{}, err
	}
	limit = pageSize(limit, defaultThreadPage)
	rows, err := s.db.QueryContext(ctx, `SELECT m.thread, m.seq FROM messages m JOIN threads t ON t.id = m.thread
		WHERE m.state = ? AND m.seq > ?
		AND (? = '' OR t.a IN (SELECT value FROM json_each(?)) OR t.b IN (SELECT value FROM json_each(?)))
		ORDER BY m.seq LIMIT ?`, string(wire.StateQueued), after, session, of, of, limit+1)
	if err != nil {
		return wire.ThreadPage{}, err
	}
	page, err := s.page(ctx, rows, limit, wire.StateQueued)
	if err != nil {
		return wire.ThreadPage{}, err
	}
	t := now()
	for i := range page.Threads {
		th := &page.Threads[i]
		to, err := s.session(ctx, s.db, th.Last.To, wire.ErrNotFound)
		if err != nil {
			return wire.ThreadPage{}, err
		}
		th.Queued = &wire.Queued{AgeSeconds: max(time.Duration(t-th.Last.Sent.UnixNano()), 0).Seconds(), Recipient: to}
	}
	return page, nil
}

// listing resolves what threads, failed and queued share: before as the seq a page ends after (0 for the
// first page), and session as a JSON array of the session IDs it names ("[]" for none).
func (s *Store) listing(ctx context.Context, session, before string) (int64, string, error) {
	var after int64
	if before != "" {
		var err error
		if after, err = strconv.ParseInt(before, 10, 64); err != nil || after <= 0 {
			return 0, "", refuse(wire.ErrBadRequest, "malformed before %q", before)
		}
	}
	if session == "" {
		return after, "[]", nil
	}
	named, err := s.lineage(ctx, s.db, session)
	if err != nil {
		return 0, "", err
	}
	b, err := json.Marshal(named)
	return after, string(b), err
}

// page reads rows of a thread and a message's seq, one more than limit when there is a next page,
// into a page of the threads' summaries, whose Next is the last listed seq. With a state, each
// summary's Last is the message at that seq rather than the thread's newest, left out if it has left
// that state since it was listed. The page says how far back the broker's history goes, so a short
// list isn't taken for the whole of it.
func (s *Store) page(ctx context.Context, rows *sql.Rows, limit int, state wire.State) (wire.ThreadPage, error) {
	// The cursor is each seq as listed: read again, a thread that has since moved on would move the
	// next page back over threads already shown.
	var ids []string
	var seqs []int64
	for rows.Next() {
		var th string
		var seq int64
		if err := rows.Scan(&th, &seq); err != nil {
			rows.Close()
			return wire.ThreadPage{}, err
		}
		ids, seqs = append(ids, th), append(seqs, seq)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return wire.ThreadPage{}, err
	}
	page := wire.ThreadPage{Threads: []wire.Thread{}}
	for i, th := range ids {
		if i == limit {
			break
		}
		if i == limit-1 && len(ids) > limit {
			page.Next = strconv.FormatInt(seqs[i], 10)
		}
		t, err := s.summary(ctx, th)
		if state != "" && err == nil {
			t.Last, err = scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE seq = ?`, seqs[i]))
			if errors.Is(err, sql.ErrNoRows) {
				err = refuse(wire.ErrUnknownThread, "no thread %q", th)
			}
		}
		if isRefusal(err, wire.ErrUnknownThread) {
			continue // removed by the retention pass since it was listed
		} else if err != nil {
			return wire.ThreadPage{}, err
		}
		if state != "" && t.Last.State != state {
			continue
		}
		page.Threads = append(page.Threads, t)
	}
	var err error
	page.History, err = s.history(ctx)
	return page, err
}

// summary is thread id as a list shows it. Its reads aren't one transaction, so the retention pass
// can remove the thread partway through; a read that then fails finds the thread gone.
func (s *Store) summary(ctx context.Context, id string) (wire.Thread, error) {
	t, err := s.readSummary(ctx, id)
	if err != nil && !isRefusal(err, wire.ErrUnknownThread) {
		var n int
		if s.db.QueryRowContext(ctx, `SELECT count(*) FROM threads WHERE id = ?`, id).Scan(&n) == nil && n == 0 {
			return t, refuse(wire.ErrUnknownThread, "no thread %q", id)
		}
	}
	return t, err
}

func isRefusal(err error, code wire.ErrorCode) bool {
	var we *wire.Error
	return errors.As(err, &we) && we.Code == code
}

func (s *Store) readSummary(ctx context.Context, id string) (wire.Thread, error) {
	t := wire.Thread{ID: id}
	var a, b string
	var created, last int64
	err := s.db.QueryRowContext(ctx, `SELECT a, b, created, muted, last FROM threads WHERE id = ?`, id).
		Scan(&a, &b, &created, &t.Muted, &last)
	if errors.Is(err, sql.ErrNoRows) {
		return t, refuse(wire.ErrUnknownThread, "no thread %q", id)
	} else if err != nil {
		return t, err
	}
	t.Created = fromNanos(created)
	if t.A, err = s.party(ctx, a); err != nil {
		return t, err
	}
	if t.B, err = s.party(ctx, b); err != nil {
		return t, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE thread = ?`, id).Scan(&t.Messages); err != nil {
		return t, err
	}
	if t.Last, err = scanMessage(s.db.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE seq = ?`, last)); err != nil {
		return t, err
	}
	return t, nil
}

func (s *Store) party(ctx context.Context, id string) (wire.Party, error) {
	sess, err := s.session(ctx, s.db, id, wire.ErrNotFound)
	if err != nil {
		return wire.Party{}, err
	}
	return wire.Party{ID: sess.ID, Host: sess.Host, Title: sess.Title, Muted: sess.Muted}, nil
}

// thread is thread id with its newest limit messages, oldest first.
func (s *Store) thread(ctx context.Context, id string, limit int) (wire.ThreadView, error) {
	t, err := s.summary(ctx, id)
	if err != nil {
		return wire.ThreadView{}, err
	}
	msgs, err := s.queryMessages(ctx, `WHERE seq IN (SELECT seq FROM messages WHERE thread = ? ORDER BY seq DESC LIMIT ?)
		ORDER BY seq`, id, pageSize(limit, wire.MaxThreadPage))
	if err != nil {
		return wire.ThreadView{}, err
	}
	return wire.ThreadView{Thread: t, Messages: msgs}, nil
}

// post stores a person's message into thread, to the participant p.To names or to both, queued.
// A person's post skips the rate limits, the turn cap and mutes, but not a recipient's full queue. A
// post to two parties of which one has ended is stored for that one as failed; with no live recipient
// it is refused.
func (s *Store) post(ctx context.Context, thread string, p wire.PersonPost) ([]wire.Message, error) {
	switch {
	case p.ID == "":
		return nil, refuse(wire.ErrBadRequest, "a message needs an id")
	case p.Text == "":
		return nil, refuse(wire.ErrBadRequest, "a message needs text")
	case len(p.Text) > wire.MaxText:
		return nil, refuse(wire.ErrTooLarge, "text is %d bytes; the most is %d", len(p.Text), wire.MaxText)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var a, b string
	err = tx.QueryRowContext(ctx, `SELECT a, b FROM threads WHERE id = ?`, thread).Scan(&a, &b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, refuse(wire.ErrUnknownThread, "no thread %q", thread)
	} else if err != nil {
		return nil, err
	}
	var parties []wire.Session
	for _, id := range []string{a, b} {
		party, err := s.session(ctx, tx, id, wire.ErrUnknownTo)
		if err != nil {
			return nil, err
		}
		if p.To == "" || p.To == party.ID || p.To == party.Title || p.To == party.Host+"/"+party.Title {
			parties = append(parties, party)
		}
	}
	ids := []string{p.ID}
	switch {
	case len(parties) == 0:
		return nil, refuse(wire.ErrUnknownTo, "thread %s is between two other sessions than %q", thread, p.To)
	case len(parties) == 2 && p.To != "":
		e := refuse(wire.ErrAmbiguous, "both of thread %s's sessions are %q; name one by host/title", thread, p.To)
		e.Candidates = parties
		return nil, e
	case len(parties) == 2:
		ids = []string{p.ID + "-1", p.ID + "-2"}
	}

	if out, done, err := s.posted(ctx, tx, ids); done || err != nil {
		return out, err
	}
	if !slices.ContainsFunc(parties, func(s wire.Session) bool { return s.Status != wire.StatusGone }) {
		return nil, s.ended(ctx, tx, parties[0], "")
	}
	t := now()
	var out []wire.Message
	for i, to := range parties {
		m := wire.Message{
			ID: ids[i], Thread: thread, FromTitle: wire.Person, Person: true,
			To: to.ID, ToHost: to.Host, ToTitle: to.Title,
			Kind: wire.KindMessage, Text: p.Text, State: wire.StateQueued,
			Sent: fromNanos(t), Updated: fromNanos(t),
		}
		if to.Status == wire.StatusGone {
			m.State, m.Reason = wire.StateFailed, "the session has ended"
		} else if err := checkQueue(ctx, tx, to); err != nil {
			return nil, err
		}
		if err := insert(ctx, tx, m, t); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, tx.Commit()
}

// posted is the person's messages with ids when they are already stored, so a repeated post is the
// same post. An id an agent's message has is refused.
func (s *Store) posted(ctx context.Context, tx *sql.Tx, ids []string) ([]wire.Message, bool, error) {
	var out []wire.Message
	for _, id := range ids {
		m, err := scanMessage(tx.QueryRowContext(ctx, `SELECT `+messageCols+` FROM messages WHERE id = ?`, id))
		if errors.Is(err, sql.ErrNoRows) {
			continue
		} else if err != nil {
			return nil, false, err
		}
		if !m.Person {
			return nil, false, refuse(wire.ErrBadRequest, "message id %q is already used", id)
		}
		out = append(out, m)
	}
	return out, len(out) > 0, nil
}

// mute mutes or unmutes a thread or a session, a session named by title or host/title being every
// session of its lineage. Muting fails the agents' messages still waiting on it, since they would
// otherwise be delivered after it.
func (s *Store) mute(ctx context.Context, m wire.Mute) error {
	if (m.Thread == "") == (m.Session == "") {
		return refuse(wire.ErrBadRequest, "mute exactly one of a thread and a session")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	t := now()
	waiting := `UPDATE messages SET state = ?, reason = ?, updated = ? WHERE state = ? AND person = 0 AND `
	if m.Thread != "" {
		res, err := tx.ExecContext(ctx, `UPDATE threads SET muted = ? WHERE id = ?`, m.Muted, m.Thread)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return refuse(wire.ErrUnknownThread, "no thread %q", m.Thread)
		}
		if m.Muted {
			if _, err := tx.ExecContext(ctx, waiting+`thread = ?`, string(wire.StateFailed), muteReason, t,
				string(wire.StateQueued), m.Thread); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	ids, err := s.lineage(ctx, tx, m.Session)
	if err != nil {
		return err
	}
	b, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	named := string(b)
	if _, err := tx.ExecContext(ctx, `UPDATE sessions SET muted = ? WHERE id IN (SELECT value FROM json_each(?))`,
		m.Muted, named); err != nil {
		return err
	}
	if m.Muted {
		if _, err := tx.ExecContext(ctx, waiting+`(from_id IN (SELECT value FROM json_each(?)) OR to_id IN (SELECT value FROM json_each(?)))`,
			string(wire.StateFailed), muteReason, t, string(wire.StateQueued), named, named); err != nil {
			return err
		}
	}
	return tx.Commit()
}
