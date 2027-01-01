package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/queued"
	"github.com/awojtas/agentbus/v3/wire"
)

// followEvery is how often the daemon looks up the sends it follows, and followOldEvery how often
// one followed for longer than followYoung. Tests shorten them.
var (
	followEvery    = 15 * time.Second
	followOldEvery = 5 * time.Minute
)

const (
	// maxFollowed bounds the sends one daemon follows at once; a send past it isn't followed.
	maxFollowed = 100
	// followFor is how long a send is followed: long enough for a workstation that is off for days.
	followFor = 7 * 24 * time.Hour
	// followYoung is how long a send is looked up every followEvery; most end well within it.
	followYoung = time.Hour
	// tellAfter is how long a send is queued before its sender is told it still is.
	tellAfter = 30 * time.Minute
	// maxNoticeTries bounds the attempts at a notice a live sender's harness refuses, which may be
	// for good, as when its owner denies it.
	maxNoticeTries = 3
	// kindNotice marks a notice from this daemon to one of its own sessions. It never reaches the
	// broker, so it isn't a wire kind.
	kindNotice wire.Kind = "agentbus-notice"
	// noticePrefix starts a notice's ID, so the delivery result for one isn't reported to the broker.
	noticePrefix = "agentbus-notice:"
	// waitingPrefix starts the ID of a notice that a send is still queued. It differs from that of the
	// send's outcome, which Codex would otherwise take for the same message.
	waitingPrefix = noticePrefix + "waiting:"

	noticeHeader = "[agentbus notice about a message you sent · not from a session · don't reply to it]\n"
)

// followedSend is a send being followed. The outcome isn't kept: a restarted daemon reads it from
// the broker again.
type followedSend struct {
	ID     string    `json:"id"`
	Thread string    `json:"thread"`
	Until  time.Time `json:"until"`
	// Told is whether its sender has had the notice that it is still queued.
	Told bool `json:"told,omitempty"`

	// next is when to look it up again; zero is at the next check.
	next time.Time
	// noticing is whether its notice is on its sender's queue, and tries how many have failed.
	noticing bool
	tries    int
	// telling, tellNext and tellTries are the same for the notice that it is still queued. They are
	// apart because the send is looked up meanwhile, and its outcome's notice has its own tries.
	telling   bool
	tellNext  time.Time
	tellTries int
}

// follows is the followed sends, kept in a file in the daemon's user-only directory so a restarted
// daemon still follows them.
type follows struct {
	path string
	// oldEvery is followOldEvery, copied for the reason daemon.followEvery is.
	oldEvery time.Duration
	mu       sync.Mutex
	m        map[string]*followedSend
}

func loadFollows(path string) (*follows, error) {
	fs := &follows{path: path, oldEvery: followOldEvery, m: map[string]*followedSend{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return fs, nil
	} else if err != nil {
		// The daemon logs this and carries on, so the list must still be usable.
		return fs, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	var list []followedSend
	if err := json.Unmarshal(data, &list); err != nil {
		return fs, fmt.Errorf("%s: %w; starting empty", path, err)
	}
	for _, f := range list {
		fs.m[f.ID] = &f
	}
	return fs, nil
}

// add follows m, and reports false when too many sends are followed already.
func (fs *follows) add(m wire.Message) (bool, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if _, ok := fs.m[m.ID]; ok {
		// A send repeated with its ID: replacing the entry could notify its sender twice.
		return true, nil
	}
	if len(fs.m) >= maxFollowed {
		return false, nil
	}
	fs.m[m.ID] = &followedSend{ID: m.ID, Thread: m.Thread, Until: time.Now().Add(followFor)}
	return true, fs.saveLocked()
}

func (fs *follows) remove(id string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if _, ok := fs.m[id]; !ok {
		return nil
	}
	delete(fs.m, id)
	return fs.saveLocked()
}

// due drops the sends that have expired and returns the IDs of those to look up now, by thread.
func (fs *follows) due(now time.Time) (map[string][]string, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	threads := map[string][]string{}
	expired := false
	for id, f := range fs.m {
		switch {
		case f.noticing:
		case now.After(f.Until):
			delete(fs.m, id)
			expired = true
		case !now.Before(f.next):
			if f.Until.Sub(now) < followFor-followYoung {
				f.next = now.Add(fs.oldEvery)
			}
			threads[f.Thread] = append(threads[f.Thread], id)
		}
	}
	if !expired {
		return threads, nil
	}
	return threads, fs.saveLocked()
}

// noticing marks id's notice as on its sender's queue, so it isn't looked up meanwhile.
func (fs *follows) noticing(id string) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if f, ok := fs.m[id]; ok {
		f.noticing = true
	}
}

// retry has id's notice tried again after oldEvery, and reports false once it has had its
// tries.
func (fs *follows) retry(id string) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	f, ok := fs.m[id]
	if !ok {
		return false
	}
	f.noticing = false
	f.next = time.Now().Add(fs.oldEvery)
	f.tries++
	return f.tries < maxNoticeTries
}

// untold reports whether id's sender is due the notice that it is still queued. The wait is measured
// from Until, which is this host's clock, as now is.
func (fs *follows) untold(id string, now time.Time) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	f, ok := fs.m[id]
	return ok && !f.Told && !f.telling && !now.Before(f.tellNext) && f.Until.Sub(now) <= followFor-tellAfter
}

// telling marks whether id's notice that it is still queued is on its sender's queue.
func (fs *follows) telling(id string, on bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if f, ok := fs.m[id]; ok {
		f.telling = on
	}
}

// told records that id's sender has had the notice that it is still queued.
func (fs *follows) told(id string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	f, ok := fs.m[id]
	if !ok {
		return nil
	}
	f.telling, f.Told = false, true
	return fs.saveLocked()
}

// retell has id's notice that it is still queued tried again after oldEvery, and reports false
// once it has had its tries.
func (fs *follows) retell(id string) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	f, ok := fs.m[id]
	if !ok {
		return false
	}
	f.telling = false
	f.tellNext = time.Now().Add(fs.oldEvery)
	f.tellTries++
	return f.tellTries < maxNoticeTries
}

func (fs *follows) saveLocked() error {
	list := make([]followedSend, 0, len(fs.m))
	for _, f := range fs.m {
		list = append(list, *f)
	}
	data, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return endpoint.WriteAtomic(fs.path, data)
}

// follow keeps watching a send of one of this host's sessions that hadn't been delivered when send
// answered, so its sender hears if it then fails or goes on waiting (docs/api.md, Daemon). A held
// send is followed too: its recipient's owner may still deny it.
func (d *daemon) follow(m wire.Message) {
	if m.State != wire.StateQueued && m.State != wire.StateHeld {
		return
	}
	ok, err := d.followed.add(m)
	if err != nil {
		d.log.Warn("agentbus: saving the followed sends", "err", err)
	}
	if !ok {
		d.log.Debug("agentbus: following too many sends to follow another", "id", m.ID)
	}
}

func (d *daemon) unfollow(id string) {
	if err := d.followed.remove(id); err != nil {
		d.log.Warn("agentbus: saving the followed sends", "err", err)
	}
}

func (d *daemon) followLoop(ctx context.Context) {
	defer d.wg.Done()
	// Before the first report, a sender the host lists itself would look gone.
	select {
	case <-ctx.Done():
		return
	case <-d.synced:
	}
	t := time.NewTicker(d.followEvery)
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

// checkFollowed reads the thread of each followed send that is due, stops following those that were
// delivered or have expired, and notifies the sender of each that failed, is unconfirmed or has been
// queued for tellAfter. A thread the broker doesn't answer for is looked at again next time.
func (d *daemon) checkFollowed(ctx context.Context) {
	threads, err := d.followed.due(time.Now())
	if err != nil {
		d.log.Warn("agentbus: saving the followed sends", "err", err)
	}
	var waiting []wire.Message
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
			if m.State != wire.StateQueued || m.Withdrawing {
				d.untell(m)
			} else if d.followed.untold(id, time.Now()) && d.live(m.From) {
				waiting = append(waiting, m)
			}
			switch m.State {
			case wire.StateQueued, wire.StateHeld:
			case wire.StateFailed, wire.StateUnconfirmed:
				d.notify(m)
			default:
				d.unfollow(id)
			}
		}
	}
	if len(waiting) == 0 {
		return
	}
	sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	sessions, err := d.cfg.Broker.Sessions(sctx)
	if err != nil {
		if ctx.Err() == nil {
			d.log.Debug("agentbus: reading why followed sends are still queued", "err", err)
		}
		return
	}
	for _, m := range waiting {
		d.tell(m, sessions)
	}
}

// tell queues a notice for m's sender that it is still queued, and why. m is followed as before.
func (d *daemon) tell(m wire.Message, sessions []wire.Session) {
	d.followed.telling(m.ID, true)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queueLocked(d.ctx, waitingNotice(m, sessions, time.Now()))
}

// untell takes back a notice that m is still queued which its sender, busy since, hasn't had: it is
// no longer true, or the sender has already asked to take m back.
func (d *daemon) untell(m wire.Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.takeOffLocked(m.From, waitingPrefix+m.ID) {
		d.followed.telling(m.ID, false)
	}
}

// notify queues a notice of m's outcome for its sender, through the delivery queue its messages
// come through. m is followed until noticed says the notice was taken, so a daemon that restarts
// first notifies again. A sender that has ended gets none.
func (d *daemon) notify(m wire.Message) {
	if _, ok := d.lookupBroker(m.From); !ok {
		if d.gone(m.From) {
			d.log.Debug("agentbus: the sender of a failed message has gone", "id", m.ID, "from", m.From)
			d.unfollow(m.ID)
		}
		return
	}
	d.followed.noticing(m.ID)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queueLocked(d.ctx, notice(m))
}

// noticed takes the result of delivering notice n, and stops following its send unless the notice
// is still to be given.
func (d *daemon) noticed(n wire.Message, st wire.State, reason string) {
	if st == wire.StateQueued {
		// Stopping: the next daemon gives it.
		return
	}
	if st != wire.StateDelivered {
		d.log.Debug("agentbus: a notice wasn't delivered", "to", n.To, "state", st, "reason", reason)
	}
	if n.State == wire.StateQueued {
		d.toldWaiting(strings.TrimPrefix(n.ID, waitingPrefix), n.To, st)
		return
	}
	id := strings.TrimPrefix(n.ID, noticePrefix)
	// A held or unconfirmed notice reached the harness, so giving it again could show it twice.
	if st == wire.StateFailed && !d.gone(n.To) && d.followed.retry(id) {
		return
	}
	d.unfollow(id)
}

// toldWaiting takes the result of delivering to sender the notice that id is still queued. id is
// followed whatever it is: its outcome is still to come.
func (d *daemon) toldWaiting(id, sender string, st wire.State) {
	switch {
	case st == wire.StateWithdrawn, st == wire.StateFailed && d.gone(sender):
		// Untold: a sender back under the same ID while id still waits gets it then.
		d.followed.telling(id, false)
		return
	case st == wire.StateFailed && d.followed.retell(id):
		return
	}
	if err := d.followed.told(id); err != nil {
		d.log.Warn("agentbus: saving the followed sends", "err", err)
	}
}

// gone reports whether the session with broker ID id has ended. One that isn't known hasn't, as far as the daemon can
// tell, while Config.Discover has yet to answer.
func (d *daemon) gone(id string) bool {
	if r, ok := d.lookupBroker(id); ok {
		return d.status(r) == wire.StatusGone
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cfg.Discover == nil || d.discovered != nil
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
		ID: noticePrefix + m.ID, Thread: m.Thread, To: m.From, Kind: kindNotice, State: m.State,
		Text: noticeHeader + what +
			" You can send it to another session (`agentbus list`), or ask the person you work for.",
	}
}

// waitingNotice is the notice for m's sender that m is still queued. It is dated, as a busy sender
// can read it much later.
func waitingNotice(m wire.Message, sessions []wire.Session, now time.Time) wire.Message {
	const minute = "2006-01-02 15:04"
	return wire.Message{
		ID: waitingPrefix + m.ID, Thread: m.Thread, To: m.From, Kind: kindNotice, State: wire.StateQueued,
		Text: noticeHeader + fmt.Sprintf("Your message %s to %s/%s on thread %s, sent %s, was still queued at %s: %s. "+
			"If it can't wait, take it back and send it to another session (`agentbus list`), or tell the person you work for.",
			m.ID, m.ToHost, m.ToTitle, m.Thread, m.Sent.Local().Format(minute), now.Local().Format(minute), queued.Why(m, sessions)),
	}
}

func isNotice(id string) bool {
	return strings.HasPrefix(id, noticePrefix)
}
