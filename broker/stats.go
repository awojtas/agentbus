package broker

import (
	"context"
	"database/sql"
	"math"
	"sort"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// Stats reports how the agents' messages sent from since until now fared, and how many messages a
// person posted. An ask is a thread's first message, answered once its recipient, or the session that
// took its place on the thread after a restart, sends on the thread.
// A since before 1970, the zero time included, counts everything. A since before the retention
// period (Store.SetRetention) starts, or before the database's history does, is moved to that start,
// which the answer's Since says.
func (s *Store) Stats(ctx context.Context, since time.Time) (wire.Stats, error) {
	var from int64
	// UnixNano is undefined before 1678, so the zero time can't be passed through.
	if since.After(time.Unix(0, 0)) {
		from = since.UnixNano()
	}
	h, err := s.history(ctx)
	if err != nil {
		return wire.Stats{}, err
	}
	// The broker has removed what came before the retention period, and holds nothing from before its
	// history, so a report from earlier would claim a period it can't count.
	from = max(from, s.cutoff(), h.Since.UnixNano())
	st := wire.Stats{Since: fromNanos(from), Until: fromNanos(now()), History: h}

	rows, err := s.db.QueryContext(ctx, `SELECT state, reason = ?, count(*) FROM messages
		WHERE person = 0 AND sent >= ? GROUP BY 1, 2`, muteReason, from)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var state wire.State
		var muted bool
		var n int
		if err := rows.Scan(&state, &muted, &n); err != nil {
			rows.Close()
			return st, err
		}
		m := &st.Messages
		m.Sent += n
		switch state {
		case wire.StateDelivered:
			m.Delivered += n
		case wire.StateQueued:
			m.Queued += n
		case wire.StateHeld:
			m.Held += n
		case wire.StateUnconfirmed:
			m.Unconfirmed += n
		case wire.StateFailed:
			if muted {
				m.Muted += n
			} else {
				m.Failed += n
			}
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}

	waits, err := s.waits(ctx, from)
	if err != nil {
		return st, err
	}
	st.Delivery = &wire.DeliveryStats{}
	st.Delivery.WaitMedianSeconds, st.Delivery.WaitP90Seconds, st.Delivery.WaitLongestSeconds = spread(waits)

	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE person = 1 AND sent >= ?`, from).
		Scan(&st.PersonMessages); err != nil {
		return st, err
	}

	// An hour's row counts if any of the hour is in the period.
	rows, err = s.db.QueryContext(ctx, `SELECT reason, by_role, sum(n) FROM unreached WHERE hour > ? GROUP BY 1, 2`,
		from-int64(time.Hour))
	if err != nil {
		return st, err
	}
	st.Unreached = &wire.UnreachedStats{}
	for rows.Next() {
		var reason wire.ErrorCode
		var byRole bool
		var n int
		if err := rows.Scan(&reason, &byRole, &n); err != nil {
			rows.Close()
			return st, err
		}
		u := st.Unreached
		switch {
		case reason == wire.ErrUnknownTo && byRole:
			u.UnknownRole += n
		case reason == wire.ErrUnknownTo:
			u.UnknownTitle += n
		case reason == wire.ErrAmbiguous && byRole:
			u.AmbiguousRole += n
		case reason == wire.ErrAmbiguous:
			u.AmbiguousTitle += n
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}

	// Each ask with its recipient's first reply on the thread, if any.
	rows, err = s.db.QueryContext(ctx, `SELECT a.sent, (SELECT min(r.sent) FROM messages r
			WHERE r.thread = a.thread AND r.seq > a.seq AND r.person = 0
				AND (r.from_id = a.to_id OR (r.from_host = a.to_host AND r.from_title = a.to_title)))
		FROM messages a
		WHERE a.person = 0 AND a.sent >= ? AND a.seq = (SELECT min(seq) FROM messages WHERE thread = a.thread)`, from)
	if err != nil {
		return st, err
	}
	defer rows.Close()
	var replies []time.Duration
	for rows.Next() {
		var asked int64
		var replied sql.NullInt64
		if err := rows.Scan(&asked, &replied); err != nil {
			return st, err
		}
		st.Asks.Asked++
		if replied.Valid {
			replies = append(replies, time.Duration(max(replied.Int64-asked, 0)))
		}
	}
	if err := rows.Err(); err != nil {
		return st, err
	}
	st.Asks.Answered = len(replies)
	st.Asks.Unanswered = st.Asks.Asked - st.Asks.Answered
	st.Asks.ReplyMedianSeconds, st.Asks.ReplyP90Seconds, _ = spread(replies)
	return st, nil
}

// waits is how long each of the agents' messages sent since from and now delivered took to arrive.
func (s *Store) waits(ctx context.Context, from int64) ([]time.Duration, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT updated - sent FROM messages WHERE person = 0 AND sent >= ? AND state = ?`,
		from, string(wire.StateDelivered))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []time.Duration
	for rows.Next() {
		var wait int64
		if err := rows.Scan(&wait); err != nil {
			return nil, err
		}
		out = append(out, time.Duration(max(wait, 0)))
	}
	return out, rows.Err()
}

// spread is ds' median, 90th percentile (nearest rank) and longest, in seconds, or zeros when ds is
// empty.
func spread(ds []time.Duration) (median, p90, longest float64) {
	n := len(ds)
	if n == 0 {
		return 0, 0, 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	median = sorted[n/2].Seconds()
	if n%2 == 0 {
		median = (sorted[n/2-1] + sorted[n/2]).Seconds() / 2
	}
	return median, sorted[int(math.Ceil(0.9*float64(n)))-1].Seconds(), sorted[n-1].Seconds()
}
