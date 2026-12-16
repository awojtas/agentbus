package daemon

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// followEvery is how often the daemon looks up the sends it follows. Tests shorten it.
var followEvery = 15 * time.Second

const (
	// maxFollowed bounds the sends one daemon follows at once; a send past it isn't followed.
	maxFollowed = 100
	// followFor is how long a send is followed, the window the daemon remembers a message for.
	followFor = seenFor
	// kindNotice marks a notice from this daemon to one of its own sessions. It never reaches the
	// broker, so it isn't a wire kind.
	kindNotice wire.Kind = "agentbus-notice"
	// noticePrefix starts a notice's ID, so the delivery result for one isn't reported to the broker.
	noticePrefix = "agentbus-notice:"
)

type followedSend struct {
	m     wire.Message
	until time.Time
}

// follow keeps watching a send of one of this host's sessions that hadn't been delivered when send
// answered, so its sender hears if it then fails (docs/api.md, Daemon). A held send is followed too:
// its recipient's owner may still deny it.
func (d *daemon) follow(m wire.Message) {
	if m.State != wire.StateQueued && m.State != wire.StateHeld {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.followed) >= maxFollowed {
		d.log.Debug("agentbus: following too many sends to follow another", "id", m.ID)
		return
	}
	d.followed[m.ID] = followedSend{m: m, until: time.Now().Add(followFor)}
}

func (d *daemon) followLoop(ctx context.Context) {
	defer d.wg.Done()
	t := time.NewTicker(followEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		d.checkFollowed(ctx)
	}
}

// checkFollowed reads each followed send's thread, stops following those that ended or expired, and
// notifies the sender of each that failed or is unconfirmed. A thread the broker doesn't answer for
// is looked at again next time.
func (d *daemon) checkFollowed(ctx context.Context) {
	now := time.Now()
	threads := map[string][]string{}
	d.mu.Lock()
	for id, f := range d.followed {
		if now.After(f.until) {
			delete(d.followed, id)
			continue
		}
		threads[f.m.Thread] = append(threads[f.m.Thread], id)
	}
	d.mu.Unlock()

	for thread, ids := range threads {
		tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		// A thread holds at most the broker's turn cap, well under a page.
		view, _, err := d.cfg.Broker.Thread(tctx, thread, wire.MaxThreadPage, "")
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				d.log.Debug("agentbus: reading a followed send's thread", "thread", thread, "err", err)
			}
			continue
		}
		byID := make(map[string]wire.Message, len(view.Messages))
		for _, m := range view.Messages {
			byID[m.ID] = m
		}
		for _, id := range ids {
			m, ok := byID[id]
			if !ok {
				continue
			}
			switch m.State {
			case wire.StateQueued, wire.StateHeld:
				continue
			}
			d.mu.Lock()
			delete(d.followed, id)
			d.mu.Unlock()
			if m.State == wire.StateFailed || m.State == wire.StateUnconfirmed {
				d.notify(m)
			}
		}
	}
}

// notify queues a notice of m's outcome for its sender, through the delivery queue its messages
// come through. A sender that has ended gets none, and a notice that fails gets no notice of its own.
func (d *daemon) notify(m wire.Message) {
	if _, ok := d.lookup(m.From); !ok {
		d.log.Debug("agentbus: the sender of a failed message has gone", "id", m.ID, "from", m.From)
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queueLocked(d.ctx, notice(m))
}

// notice is the notice of m's outcome for its sender.
func notice(m wire.Message) wire.Message {
	to := m.ToHost + "/" + m.ToTitle
	why := "."
	if m.Reason != "" {
		why = ": " + m.Reason + "."
	}
	what := fmt.Sprintf("Your message to %s on thread %s failed%s No reply will come from it.", to, m.Thread, why)
	if m.State == wire.StateUnconfirmed {
		what = fmt.Sprintf("agentbus couldn't confirm your message to %s on thread %s reached it%s "+
			"A reply may still come; if one doesn't and you need it, resend.", to, m.Thread, why)
	}
	return wire.Message{
		ID: noticePrefix + m.ID, Thread: m.Thread, To: m.From, Kind: kindNotice,
		Text: "[agentbus notice about a message you sent · not from a session · don't reply to it]\n" + what +
			" You can send it to another session (`agentbus list`), or ask the person you work for.",
	}
}

func isNotice(id string) bool {
	return strings.HasPrefix(id, noticePrefix)
}
