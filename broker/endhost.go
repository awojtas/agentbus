package broker

import (
	"context"
	"fmt"
	"strings"

	"github.com/awojtas/agentbus/v3/wire"
)

// endedHostReason is why a message queued for a session EndHost ended has failed.
const endedHostReason = "its workstation stopped reporting, and a person has ended the sessions there"

// EndHost ends the sessions of host, a workstation that won't report again, and fails the messages
// queued for it, returning how many of each. It refuses a host that is still reporting, and one with
// nothing to end. Only a person can tell a lost workstation from one that is asleep, so nothing calls
// it unasked. A host that reports after all has its sessions back, but not the failed messages.
func (s *Store) EndHost(ctx context.Context, host string) (sessions, failed int, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	t := now()
	var seen int64
	if err := tx.QueryRowContext(ctx, `SELECT coalesce(max(last_seen), 0) FROM sessions WHERE host = ? AND status != ?`,
		host, string(wire.StatusGone)).Scan(&seen); err != nil {
		return 0, 0, err
	}
	if seen >= t-int64(unheardAfter) {
		return 0, 0, fmt.Errorf("broker: %s is still reporting, last at %s; stop agentbus there first, and wait a minute",
			host, fromNanos(seen).Local().Format("2006-01-02 15:04:05"))
	}
	if sessions, err = affected(tx.ExecContext(ctx, `UPDATE sessions SET status = ?1, waiting = 0 WHERE host = ?2 AND status != ?1`,
		string(wire.StatusGone), host)); err != nil {
		return 0, 0, err
	}
	if failed, err = affected(tx.ExecContext(ctx, `UPDATE messages SET state = ?, reason = ?, updated = ? WHERE state = ? AND to_host = ?`,
		string(wire.StateFailed), endedHostReason, t, string(wire.StateQueued), host)); err != nil {
		return 0, 0, err
	}
	if sessions == 0 && failed == 0 {
		silent, err := s.unheardHosts(ctx, tx, t)
		if err != nil {
			return 0, 0, err
		}
		which := "every workstation with live sessions is reporting"
		if len(silent) > 0 {
			which = "the workstations not heard from: " + strings.Join(silent, ", ")
		}
		return 0, 0, fmt.Errorf("broker: %q has no live sessions and no messages waiting; %s", host, which)
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	_, err = s.settleHeld(ctx)
	return sessions, failed, err
}

// unheardHosts is the hosts with live sessions that have stopped reporting.
func (s *Store) unheardHosts(ctx context.Context, q querier, t int64) ([]string, error) {
	rows, err := q.QueryContext(ctx, `SELECT host FROM sessions WHERE status != ? GROUP BY host HAVING max(last_seen) < ? ORDER BY host`,
		string(wire.StatusGone), t-int64(unheardAfter))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hosts []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		hosts = append(hosts, h)
	}
	return hosts, rows.Err()
}
