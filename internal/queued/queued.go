// Package queued words why a message is still queued, for `agentbus send` as it returns and for the
// daemon's notice later, so the two agree.
package queued

import (
	"fmt"
	"slices"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// reportGap is how long before a send its recipient's last report can be. A daemon reports every
// 30 seconds, and the send has itself waited wire.SendWait, so an older one means it missed two.
const reportGap = 30 * time.Second

// Why says why m is still queued, what happens to it next, not to send it again, and how to take it
// back. sessions is the broker's list, or nil when it can't be read.
func Why(m wire.Message, sessions []wire.Session) string {
	return fmt.Sprintf("%s, so don't send it again; `agentbus withdraw %s` takes it back until then", reason(m, sessions), m.ID)
}

func reason(m wire.Message, sessions []wire.Session) string {
	to := m.ToHost + "/" + m.ToTitle
	unknown := "the broker holds it and delivers it when " + to + " is idle"
	i := slices.IndexFunc(sessions, func(s wire.Session) bool { return s.ID == m.To })
	if i < 0 {
		return unknown
	}
	s := sessions[i]
	switch {
	case s.Status == wire.StatusGone:
		return to + " has ended; no other session gets it, and a notice tells you when it fails"
	// Unheard is the broker's own judgement and both times are its clock's, so this workstation's
	// clock doesn't matter.
	case s.Unheard || s.LastSeen.Before(m.Sent.Add(-reportGap)):
		return fmt.Sprintf("%s's workstation hasn't been heard from since %s; it's delivered once the agentbus daemon there is back and the session is idle",
			to, s.LastSeen.Local().Format("2006-01-02 15:04"))
	case s.Status == wire.StatusBusy && s.Waiting:
		return to + " is waiting on a person; it's delivered once they answer and its turn ends"
	case s.Status == wire.StatusBusy:
		return to + " is busy; it's delivered when its turn ends"
	}
	// Listed idle: its last report is from before it became busy, or a message ahead of this one is
	// still being delivered.
	return unknown
}
