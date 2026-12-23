package broker

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// DefaultRetention is how long the broker keeps a thread after its last message when the host sets
// no other period.
const DefaultRetention = 90 * 24 * time.Hour

const (
	// pruneEvery is how often a serving broker removes what has outlived the period.
	pruneEvery = time.Hour
	// pruneBatch bounds the threads, or sessions, one write transaction removes, so a pass never
	// holds the write lock long enough to stall a send: a thread holds at most its turn cap of
	// agents' messages and a person's posts.
	pruneBatch = 100
	// pruneYield lets a waiting send take the write lock between batches.
	pruneYield = 10 * time.Millisecond
)

// SetRetention sets how long the broker keeps a thread after its last message: past it, the thread
// and its messages are removed, as are the ended sessions no kept thread or message names, and the
// counts of unreached sends. A thread with a message still waiting to be delivered or approved is
// kept however old it is. Zero, or less, keeps everything. The default is DefaultRetention. Call it
// before NewServer, which removes what is already past the period as it starts.
func (s *Store) SetRetention(d time.Duration) { s.retention.Store(int64(max(d, 0))) }

// cutoff is the start of the period the broker keeps, in Unix nanoseconds, or 0 when it keeps
// everything.
func (s *Store) cutoff() int64 {
	d := s.retention.Load()
	if d == 0 {
		return 0
	}
	return now() - d
}

// removed counts what a retention pass removed.
type removed struct{ threads, messages, sessions, unreached int }

// waiting is the states a message is in until its delivery is settled. Unconfirmed isn't one: nothing
// is left to settle it, so it would keep its thread for good.
var waiting = func() string {
	b, _ := json.Marshal([]wire.State{wire.StateQueued, wire.StateHeld})
	return string(b)
}()

// expired is the condition on threads t that the pass removes: its last message, or its creation
// when it has none, is before the cutoff, and none of its messages is still waiting.
const expired = `coalesce((SELECT sent FROM messages WHERE seq = t.last), t.created) < ?
	AND NOT EXISTS (SELECT 1 FROM messages w WHERE w.thread = t.id AND w.state IN (SELECT value FROM json_each(?)))`

// prune removes what has outlived the retention period.
func (s *Store) prune(ctx context.Context) (removed, error) {
	var r removed
	cut := s.cutoff()
	if cut == 0 {
		return r, nil
	}
	// The candidates are read outside a write transaction, in thread order, and each batch is checked
	// again as it is removed, in case a message arrived on it meanwhile.
	var after int64 = -1
	for {
		ids, last, err := s.expiredThreads(ctx, cut, after)
		if err != nil {
			return r, err
		}
		if len(ids) == 0 {
			break
		}
		after = last
		t, m, err := s.removeThreads(ctx, cut, ids)
		r.threads, r.messages = r.threads+t, r.messages+m
		if err != nil {
			return r, err
		}
		if err := pause(ctx); err != nil {
			return r, err
		}
	}
	var err error
	if r.sessions, err = s.removeSessions(ctx, cut); err != nil {
		return r, err
	}
	// An hour's count is kept while any of the hour is in the period.
	r.unreached, err = affected(s.db.ExecContext(ctx, `DELETE FROM unreached WHERE hour <= ?`, cut-int64(time.Hour)))
	return r, err
}

func pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pruneYield):
		return nil
	}
}

// expiredThreads is the next batch of expired threads after the thread whose last is after, with
// the last batch member's last.
func (s *Store) expiredThreads(ctx context.Context, cut, after int64) ([]string, int64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT t.id, t.last FROM threads t WHERE t.last > ? AND `+expired+`
		ORDER BY t.last LIMIT ?`, after, cut, waiting, pruneBatch)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var ids []string
	var last int64
	for rows.Next() {
		var id string
		if err := rows.Scan(&id, &last); err != nil {
			return nil, 0, err
		}
		ids = append(ids, id)
	}
	return ids, last, rows.Err()
}

// removeThreads removes those of ids still expired, with their messages.
func (s *Store) removeThreads(ctx context.Context, cut int64, ids []string) (threads, messages int, err error) {
	b, err := json.Marshal(ids)
	if err != nil {
		return 0, 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	m, err := affected(tx.ExecContext(ctx, `DELETE FROM messages WHERE thread IN (SELECT t.id FROM threads t
		WHERE t.id IN (SELECT value FROM json_each(?)) AND `+expired+`)`, string(b), cut, waiting))
	if err != nil {
		return 0, 0, err
	}
	// A thread left without messages is one whose messages were just removed: every thread is created
	// with its first message.
	t, err := affected(tx.ExecContext(ctx, `DELETE FROM threads WHERE id IN (SELECT value FROM json_each(?))
		AND NOT EXISTS (SELECT 1 FROM messages WHERE thread = threads.id)`, string(b)))
	if err != nil {
		return 0, 0, err
	}
	return t, m, tx.Commit()
}

// removeSessions removes, in batches, the sessions that ended before cut and that no thread or
// message names, so every thread still kept keeps its parties, and a reply to one that has
// ended is refused by name.
func (s *Store) removeSessions(ctx context.Context, cut int64) (int, error) {
	var total int
	for {
		n, err := affected(s.db.ExecContext(ctx, `DELETE FROM sessions WHERE rowid IN (SELECT rowid FROM sessions s
			WHERE s.status = ? AND s.last_seen < ?
				AND NOT EXISTS (SELECT 1 FROM threads WHERE a = s.id)
				AND NOT EXISTS (SELECT 1 FROM threads WHERE b = s.id)
				AND NOT EXISTS (SELECT 1 FROM messages WHERE from_id = s.id)
				AND NOT EXISTS (SELECT 1 FROM messages WHERE to_id = s.id)
			LIMIT ?)`, string(wire.StatusGone), cut, pruneBatch))
		total += n
		if err != nil || n < pruneBatch {
			return total, err
		}
		if err := pause(ctx); err != nil {
			return total, err
		}
	}
}

func affected(res sql.Result, err error) (int, error) {
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
}

// startPruning removes what is past the retention period now and every pruneEvery after, until the
// store closes. It runs once however often it is called.
func (s *Store) startPruning() {
	s.pruneOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		s.stopPruning = func() { cancel(); <-s.pruned }
		s.pruned = make(chan struct{})
		go func() {
			defer close(s.pruned)
			tick := time.NewTicker(pruneEvery)
			defer tick.Stop()
			for {
				r, err := s.prune(ctx)
				switch {
				case ctx.Err() != nil:
					return
				case err != nil:
					slog.Error("agentbus broker: removing what is past the retention period", "err", err)
				case r != (removed{}):
					slog.Info("agentbus broker: removed what is past the retention period", "threads", r.threads,
						"messages", r.messages, "sessions", r.sessions, "unreached_hours", r.unreached)
				}
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		}()
	})
}
