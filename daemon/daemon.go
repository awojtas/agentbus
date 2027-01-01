// Package daemon is agentbus's per-host daemon: it registers this host's sessions with the broker,
// serves the Local API (docs/api.md) to the CLI, and delivers the broker's messages to its sessions
// through each harness's adapter.
package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	cc "github.com/awojtas/agentbus/v3/internal/claude"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/title"
	"github.com/awojtas/agentbus/v3/wire"
)

// syncEvery is how often the daemon reports its sessions, so the broker sees ended ones go, and a
// Codex delivery sees its session's end. Tests shorten it.
var syncEvery = 30 * time.Second

// stopWait bounds how long a stopping daemon takes to answer the local API's open requests, see out
// the deliveries already made and report their results. Tests shorten it.
var stopWait = 5 * time.Second

// settleWait is how much of stopWait a message already written to Claude Code has to be answered for,
// leaving the rest to report the result. It covers claudeReceiptWait.
func settleWait() time.Duration { return stopWait * 4 / 5 }

const (
	// idlePoll is how often a delivery waiting for its recipient to be idle looks again.
	idlePoll = time.Second
	// seenFor is how long a message is remembered once its delivery has a result, so a poll answered
	// before the result reached the broker doesn't deliver it twice. One still being delivered is
	// remembered however long its recipient stays busy.
	seenFor = time.Hour
	// discoverWait bounds one call to Config.Discover.
	discoverWait = 20 * time.Second
	// endedReason is why a message fails whose recipient ended before it was delivered.
	endedReason = "the session has ended"
)

// Config is what the daemon's host gives it.
type Config struct {
	// Host is this host's name, as the broker lists its sessions.
	Host string
	// IdentityVars are the environment variables a session's identity is read from, the host's
	// own first (docs/api.md, Local API).
	IdentityVars []string
	Broker       *client.Broker
	// Discover, when set, lists the sessions the host runs and can describe itself, so they need
	// no hook to register. It is called on every report to the broker, and a session drops out
	// when it stops being listed. A registration with the same ID takes precedence.
	Discover func(context.Context) ([]wire.Registration, error)
	// Log defaults to slog.Default.
	Log *slog.Logger
}

// Run runs the daemon until ctx ends. It refuses to start while another daemon holds this host's
// lock.
func Run(ctx context.Context, cfg Config) error {
	dir, err := endpoint.Dir()
	if err != nil {
		return err
	}
	cdir, err := claudeDir()
	if err != nil {
		return err
	}
	return run(ctx, cfg, dir, cdir)
}

type daemon struct {
	// ctx is run's, done once the daemon stops.
	ctx context.Context
	// reportCtx outlives ctx by stopWait, for the results of deliveries the stop cut short.
	reportCtx context.Context
	// settleCtx outlives ctx by settleWait, for messages already written to Claude Code.
	settleCtx context.Context
	cfg       Config
	log       *slog.Logger
	reg       *registry
	// reported is the sessions this host's daemons have told the broker of.
	reported *reported
	// followed is the sends of this host's sessions being followed for their outcome.
	followed *follows
	// handed is the messages given to a harness, and results, that the broker hasn't taken a result for.
	handed   *handed
	claude   *claude
	codex    *codex
	openCode *openCode
	// synced is closed once the first report has been tried, so no message is delivered before
	// the host's discovered sessions are known.
	synced chan struct{}
	// syncNow asks the sync loop to report at once.
	syncNow chan struct{}
	// syncMu runs one report at a time, each from a snapshot taken under it, so an older snapshot
	// can't reach the broker after a newer one and mark a new session gone.
	syncMu sync.Mutex
	// registering keeps two registrations from taking the same title at once.
	registering sync.Mutex

	mu sync.Mutex
	// discovered is Config.Discover's latest answer, by session ID, and nil until its first.
	discovered map[string]session
	// seen is when each message, by ID, was delivered, or the zero time while it is being delivered.
	seen    map[string]time.Time
	queues  map[string][]wire.Message
	running map[string]bool
	// asked is each message being delivered, by ID, with a channel to close when its sender withdraws it,
	// nil once closed.
	asked map[string]chan struct{}
	// reports is each message's results still to reach the broker, oldest first, with an entry while
	// sendReports runs for it.
	reports map[string][]wire.StateUpdate
	// early is the receipts that came for a message still being delivered, which follow its result.
	early map[string][]wire.StateUpdate
	// wg is the loops and deliveries that can report a result.
	wg sync.WaitGroup
	// reporting is the results on their way to the broker. A late receipt can bring one at any time,
	// so finishReports sets reportsDone, under mu, before waiting: no Add then races with the Wait.
	reporting   sync.WaitGroup
	reportsDone bool
	// reportBackoff is the first wait between report's attempts, doubling up to reportBackoffMax.
	reportBackoff, reportBackoffMax time.Duration
	// syncEvery and followEvery are the package's, copied before the loops start: a loop can outlive
	// run's wait for it, and then reading the variable itself would race with a test changing it.
	syncEvery, followEvery time.Duration
}

func run(ctx context.Context, cfg Config, dir, claudeConfigDir string) error {
	if cfg.Host == "" || cfg.Broker == nil || len(cfg.IdentityVars) == 0 {
		return errors.New("agentbus daemon: Host, Broker and IdentityVars are required")
	}
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	lock, err := endpoint.Lock(dir)
	if err != nil {
		return err
	}
	defer lock.Close()

	reg, err := loadRegistry(filepath.Join(dir, "registry.json"))
	if err != nil {
		log.Warn("agentbus: registry", "err", err)
	}
	known, err := loadReported(filepath.Join(dir, "reported.json"))
	if err != nil {
		log.Warn("agentbus: sessions reported", "err", err)
	}
	followed, err := loadFollows(filepath.Join(dir, "followed.json"))
	if err != nil {
		log.Warn("agentbus: followed sends", "err", err)
	}
	handed, err := loadHanded(filepath.Join(dir, "handed.json"))
	if err != nil {
		log.Warn("agentbus: messages handed over", "err", err)
	}
	d := &daemon{
		cfg: cfg, log: log, reg: reg, reported: known, followed: followed, handed: handed,
		syncNow: make(chan struct{}, 1), synced: make(chan struct{}),
		codex: &codex{log: log, poll: codexPoll},
		seen:  map[string]time.Time{}, queues: map[string][]wire.Message{}, running: map[string]bool{}, asked: map[string]chan struct{}{},
		reports: map[string][]wire.StateUpdate{}, early: map[string][]wire.StateUpdate{},
		reportBackoff: time.Second, reportBackoffMax: time.Minute,
		syncEvery: syncEvery, followEvery: followEvery,
	}
	d.openCode = newOpenCode(d.requestSync, d.hand, d.unhand)
	d.claude = &claude{
		dir: claudeConfigDir, receiptPath: cc.ReceiptPath(dir), log: log,
		late: d.lateReceipt, waiting: map[string]chan receipt{}, sent: map[string]sentMessage{},
	}
	d.retitle()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d.ctx = ctx
	reportCtx, stopReports := context.WithCancel(context.WithoutCancel(ctx))
	defer stopReports()
	d.reportCtx = reportCtx
	settleCtx, stopSettling := context.WithCancel(reportCtx)
	defer stopSettling()
	d.settleCtx = settleCtx
	// Open until run returns, since a receipt can come while a stopping daemon waits for one.
	receipts, err := d.claude.listen()
	if err != nil {
		return err
	}
	defer receipts.Close()
	defer d.claude.unvouch()
	ln, err := endpoint.Listen(dir)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: d.handler(), ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 2)
	go func() { served <- srv.Serve(ln) }()
	servers := []*http.Server{srv}
	if runtime.GOOS == "windows" {
		// OpenCode's plugins run in Bun, which can't be relied on to open an AF_UNIX socket on
		// Windows, so the agentbus plugin reaches the daemon over loopback there.
		lln, token, err := endpoint.ListenLoopback(dir)
		if err != nil {
			srv.Close()
			return err
		}
		loop := &http.Server{Handler: endpoint.RequireToken(token, d.handler()), ReadHeaderTimeout: 5 * time.Second}
		go func() { served <- loop.Serve(lln) }()
		servers = append(servers, loop)
	}
	go d.syncLoop(ctx)
	d.wg.Add(2)
	go d.pollLoop(ctx)
	go d.followLoop(ctx)
	log.Info("agentbus: daemon running", "dir", dir, "host", cfg.Host)

	select {
	case <-ctx.Done():
	case err = <-served:
		cancel()
	}
	// Results go to the broker while the servers shut down, in the same stopWait.
	defer time.AfterFunc(stopWait, stopReports).Stop()
	defer time.AfterFunc(settleWait(), stopSettling).Stop()
	for _, s := range servers {
		s.Shutdown(reportCtx)
	}
	d.finishReports()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

// status is a registered session's state, from its harness.
func (d *daemon) status(s session) wire.SessionStatus {
	st, _ := d.state(s)
	return st
}

// state is status, and whether a busy session is stopped on a person's answer, which only Claude
// Code says.
func (d *daemon) state(r session) (st wire.SessionStatus, waiting bool) {
	if r.replaced() {
		return wire.StatusGone, false
	}
	switch r.Harness {
	case wire.HarnessClaude:
		return d.claude.state(r.Handle)
	case wire.HarnessCodex:
		return d.codex.status(r.Handle), false
	case wire.HarnessOpenCode:
		return d.openCode.status(r.Handle), false
	}
	// Other harnesses are listed while their process lives, and can't be delivered to.
	if r.Handle.PID != 0 && !alive(r.Handle.PID) {
		return wire.StatusGone, false
	}
	return wire.StatusIdle, false
}

// retitle gives each live registration the title registering would give it now: its own once no
// other live session on the host holds it, which a session suffixed because its predecessor was
// still live at a restart or /clear needs to be messaged by its own name again.
func (d *daemon) retitle() {
	d.registering.Lock()
	defer d.registering.Unlock()
	entries := d.reg.entries()
	live := entries[:0]
	holders := map[string]int{}
	_, discovered := d.sessions()
	for _, r := range discovered {
		holders[r.Title]++
	}
	for _, e := range entries {
		if d.status(e.session) != wire.StatusGone {
			live = append(live, e)
			holders[e.Title]++
		}
	}
	for _, e := range live {
		// uniqueTitle reads every session's status, so it runs only for a session that may change:
		// one suffixed, or one sharing its title, as a registration kept from before titles were
		// unique can, or one the host has since listed.
		if e.Title == e.asked() && holders[e.Title] == 1 {
			continue
		}
		r := e.session
		r.Title = e.asked()
		if t := d.uniqueTitle(r.Registration); t != e.Title {
			r.Title = t
			if err := d.reg.put(r, e.asked()); err != nil {
				d.log.Warn("agentbus: saving the registry", "err", err)
				return
			}
		}
	}
}

// lookup finds a session by its local ID among the registered, then the discovered, then the session
// a subagent with that ID speaks for.
func (d *daemon) lookup(id string) (session, bool) {
	if r, ok := d.reg.get(id); ok {
		return r, true
	}
	d.mu.Lock()
	r, ok := d.discovered[id]
	d.mu.Unlock()
	if !ok {
		return d.reg.speaker(id)
	}
	return r, ok
}

// lookupBroker finds a session by its broker ID. A delivery looks its recipient up this way each
// time, so a message never goes to a later session with the same local ID.
func (d *daemon) lookupBroker(id string) (session, bool) {
	registered, discovered := d.sessions()
	for _, s := range slices.Concat(registered, discovered) {
		if s.Broker == id {
			return s, true
		}
	}
	return session{}, false
}

// discover replaces the discovered sessions with Config.Discover's answer. A failed call keeps the
// last answer, so a session isn't reported gone because its host couldn't list it once.
func (d *daemon) discover(ctx context.Context) {
	if d.cfg.Discover == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, discoverWait)
	defer cancel()
	list, err := d.cfg.Discover(ctx)
	if err != nil {
		if ctx.Err() == nil {
			d.log.Warn("agentbus: listing the host's sessions", "err", err)
		}
		return
	}
	found := make(map[string]wire.Registration, len(list))
	for _, r := range list {
		cleaned := r
		cleaned.Title = title.Clean(r.Title)
		if err := validRegistration(cleaned); err != nil {
			d.log.Warn("agentbus: the host listed a session it can't register", "id", r.ID, "err", err)
			continue
		}
		found[r.ID] = r
	}
	// In ID order, so a title cleaning made the same as another gets the same suffix each time.
	ids := slices.Sorted(maps.Keys(found))
	titles := make([]string, len(ids))
	for i, id := range ids {
		titles[i] = found[id].Title
	}
	for i, t := range title.CleanAll(titles) {
		r := found[ids[i]]
		r.Title = t
		found[ids[i]] = r
	}
	sessions := make(map[string]session, len(found))
	for id, r := range found {
		sessions[id] = d.identify(r)
	}
	d.mu.Lock()
	d.discovered = sessions
	d.mu.Unlock()
}

// sessions is every session to report: the registered, then the discovered not also registered.
func (d *daemon) sessions() (registered, discovered []session) {
	registered = d.reg.all()
	d.mu.Lock()
	defer d.mu.Unlock()
	for id, r := range d.discovered {
		if _, ok := d.reg.get(id); !ok {
			discovered = append(discovered, r)
		}
	}
	slices.SortFunc(discovered, func(a, b session) int { return strings.Compare(a.ID, b.ID) })
	return registered, discovered
}

// sync drops sessions that have ended and reports the rest to the broker.
func (d *daemon) sync(ctx context.Context) error {
	d.syncMu.Lock()
	defer d.syncMu.Unlock()
	d.discover(ctx)
	d.retitle()
	registered, discovered := d.sessions()
	if err := d.reported.add(slices.Concat(registered, discovered)); err != nil {
		d.log.Warn("agentbus: saving the sessions reported", "err", err)
	}
	var reports []wire.Report
	var gone []session
	for _, r := range registered {
		st, waiting := d.state(r)
		if st == wire.StatusGone {
			gone = append(gone, r)
			continue
		}
		reports = append(reports, wire.Report{
			ID: r.Broker, Title: r.Title, Group: r.Group, Roles: r.Roles, Purpose: r.Purpose, Harness: r.Harness, Status: st, Waiting: waiting,
		})
	}
	if err := d.reg.drop(gone); err != nil {
		d.log.Warn("agentbus: saving the registry", "err", err)
	}
	for _, r := range discovered {
		// The host lists only the sessions it runs, so a discovered session isn't gone while listed.
		st, waiting := d.state(r)
		if st == wire.StatusGone {
			st = wire.StatusIdle
		}
		reports = append(reports, wire.Report{
			ID: r.Broker, Title: r.Title, Group: r.Group, Roles: r.Roles, Purpose: r.Purpose, Harness: r.Harness, Status: st, Waiting: waiting,
		})
	}
	return d.cfg.Broker.Sync(ctx, d.cfg.Host, reports)
}

func (d *daemon) syncLoop(ctx context.Context) {
	t := time.NewTicker(d.syncEvery)
	defer t.Stop()
	failing := false
	first := true
	for {
		err := d.sync(ctx)
		if first {
			close(d.synced)
			first = false
		}
		if err != nil && ctx.Err() == nil {
			if !failing {
				d.log.Warn("agentbus: reporting sessions to the broker", "err", err)
			}
			failing = true
		} else {
			failing = false
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-d.syncNow:
		}
	}
}

func (d *daemon) requestSync() {
	select {
	case d.syncNow <- struct{}{}:
	default:
	}
}

// pollLoop long-polls the broker for this host's queued messages and hands each to its recipient's
// queue.
func (d *daemon) pollLoop(ctx context.Context) {
	defer d.wg.Done()
	select {
	case <-ctx.Done():
		return
	case <-d.synced:
	}
	d.reportKept()
	since := ""
	backoff := time.Second
	for ctx.Err() == nil {
		msgs, ver, err := d.cfg.Broker.Pending(ctx, d.cfg.Host, since)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			d.log.Warn("agentbus: polling the broker", "err", err, "retry", backoff)
			sleep(ctx, backoff)
			backoff = min(backoff*2, 30*time.Second)
			since = ""
			continue
		}
		backoff = time.Second
		since = ver
		d.enqueue(ctx, msgs)
	}
}

func (d *daemon) enqueue(ctx context.Context, msgs []wire.Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for id, t := range d.seen {
		// Until the broker has the result, it goes on handing the message out.
		if _, reporting := d.reports[id]; !reporting && !t.IsZero() && now.Sub(t) > seenFor {
			delete(d.seen, id)
		}
	}
	for _, m := range msgs {
		if m.Withdrawing {
			d.withdrawLocked(ctx, m)
			continue
		}
		if _, ok := d.seen[m.ID]; ok {
			continue
		}
		// The zero time marks a delivery in progress; deliverAll stamps it with the result.
		d.seen[m.ID] = time.Time{}
		d.queueLocked(ctx, m)
	}
}

// queueLocked adds m to its recipient's queue, starting the queue's delivery if it isn't running.
func (d *daemon) queueLocked(ctx context.Context, m wire.Message) {
	d.queues[m.To] = append(d.queues[m.To], m)
	if !d.running[m.To] {
		d.running[m.To] = true
		d.wg.Add(1)
		go d.deliverAll(ctx, m.To)
	}
}

// deliverAll delivers recipient's queue in order, one message at a time.
func (d *daemon) deliverAll(ctx context.Context, recipient string) {
	defer d.wg.Done()
	for {
		d.mu.Lock()
		q := d.queues[recipient]
		if len(q) == 0 || ctx.Err() != nil {
			delete(d.queues, recipient)
			delete(d.running, recipient)
			d.mu.Unlock()
			return
		}
		m := q[0]
		d.queues[recipient] = q[1:]
		asked := make(chan struct{})
		d.asked[m.ID] = asked
		d.mu.Unlock()

		st, reason := d.deliver(ctx, m, asked)
		d.mu.Lock()
		delete(d.asked, m.ID)
		stopped := ctx.Err() != nil && st == wire.StateQueued && m.Kind != kindNotice
		if stopped {
			// Leave it queued at the broker for the next daemon, and let it deliver again.
			delete(d.seen, m.ID)
		}
		d.mu.Unlock()
		if m.Kind == kindNotice {
			// A notice isn't the broker's, and one that fails gets no notice of its own.
			d.noticed(m, st, reason)
			continue
		}
		if stopped {
			continue
		}
		if st == wire.StateFailed && !d.live(m.To) {
			// The broker learns of the end now rather than at the next sync, so once the sender hears
			// of the failure, a reply on the thread is refused rather than queued to fail as well.
			if err := d.sync(ctx); err != nil && ctx.Err() == nil {
				d.log.Warn("agentbus: reporting an ended session to the broker", "id", m.To, "err", err)
			}
		}
		d.delivered(m.ID, st, reason)
	}
}

// delivered reports the result of a message's delivery, then any receipts that overtook it.
func (d *daemon) delivered(id string, st wire.State, reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seen[id] = time.Now()
	d.reportLocked(id, wire.StateUpdate{State: st, Reason: reason})
	for _, u := range d.early[id] {
		d.reportLocked(id, u)
	}
	delete(d.early, id)
}

// lateReceipt reports a receipt its delivery didn't take, once the delivery's own result has been.
func (d *daemon) lateReceipt(id string, st wire.State, reason string) {
	if isNotice(id) {
		// The broker never had it.
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	u := wire.StateUpdate{State: st, Reason: reason}
	if t, ok := d.seen[id]; ok && t.IsZero() {
		d.early[id] = append(d.early[id], u)
		return
	}
	d.reportLocked(id, u)
}

// live reports whether the session with broker ID id is registered or listed here and hasn't ended.
func (d *daemon) live(id string) bool {
	r, ok := d.lookupBroker(id)
	return ok && d.status(r) != wire.StatusGone
}

// deliver waits for m's recipient to be idle, then delivers through its harness. It returns
// StateQueued only when ctx ends first, and StateWithdrawn only when asked, closed once the sender
// takes m back, comes before the harness has m for good.
func (d *daemon) deliver(ctx context.Context, m wire.Message, asked <-chan struct{}) (wire.State, string) {
	// Only an earlier daemon can have handed it over by now, and one that was killed left no result.
	was := d.handed.has(m.ID)
	for {
		r, ok := d.lookupBroker(m.To)
		if was && (!ok || r.Harness != wire.HarnessCodex) {
			return wire.StateUnconfirmed, handedReason
		}
		if !ok {
			// One missing only because the host hasn't listed its sessions yet may still be running.
			if d.reported.has(m.To) && d.gone(m.To) {
				return wire.StateFailed, endedReason
			}
			return wire.StateFailed, "the session isn't registered on " + d.cfg.Host
		}
		switch r.Harness {
		case wire.HarnessClaude:
		case wire.HarnessCodex:
			// Codex holds a queued message until the thread's turn ends, so it isn't waited for here. It
			// outlives this daemon there, so one left behind stays marked as handed over, and the next
			// daemon finds it there.
			return d.codex.deliver(ctx, r.Handle, m, was, func() { d.hand(m.ID) }, asked, func() (wire.Handle, bool) {
				now, ok := d.lookupBroker(m.To)
				return now.Handle, ok && d.status(now) != wire.StatusGone
			})
		case wire.HarnessOpenCode:
			// The plugin polls only with idle sessions, so it isn't waited for here either.
			return d.openCode.deliver(ctx, r.Handle, m, asked, func() bool {
				now, ok := d.lookupBroker(m.To)
				return ok && d.status(now) != wire.StatusGone
			})
		default:
			return wire.StateFailed, fmt.Sprintf("agentbus can't deliver to %s sessions yet", r.Harness)
		}
		switch d.status(r) {
		case wire.StatusGone:
			return wire.StateFailed, endedReason
		case wire.StatusIdle:
			select {
			case <-asked:
				return wire.StateWithdrawn, ""
			default:
			}
			// From here on it is too late to withdraw.
			d.hand(m.ID)
			st, reason := d.claude.deliver(ctx, d.settleCtx, r.Handle, m)
			if st == wire.StateQueued {
				d.unhand(m.ID)
			}
			return st, reason
		}
		t := time.NewTimer(idlePoll)
		select {
		case <-t.C:
		case <-asked:
			t.Stop()
			return wire.StateWithdrawn, ""
		case <-ctx.Done():
			t.Stop()
			return wire.StateQueued, ""
		}
	}
}

// finishReports waits for the deliveries a stop cut short, then for their results to reach the
// broker, until reportCtx ends. One the broker hasn't taken by then stays in handed for the next
// daemon. A result that comes later is dropped, and its message stays marked as handed over.
func (d *daemon) finishReports() {
	delivered := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(delivered)
	}()
	select {
	case <-delivered:
	case <-d.reportCtx.Done():
	}
	d.mu.Lock()
	d.reportsDone = true
	d.mu.Unlock()
	d.reporting.Wait()
}

// reportKept reports the results earlier daemons couldn't, before this one delivers anything. While
// the broker is away they are retried like any other result, and seen keeps their messages from being
// delivered again.
func (d *daemon) reportKept() {
	kept := d.handed.results()
	d.mu.Lock()
	for id := range kept {
		d.seen[id] = time.Now()
	}
	d.mu.Unlock()
	away := false
	for id, u := range kept {
		if !away && d.tryReport(id, u) == nil {
			d.unhand(id)
			continue
		}
		away = true
		d.mu.Lock()
		d.reportLocked(id, u)
		d.mu.Unlock()
	}
}

// reportLocked queues a delivery result for the broker, and keeps it for the next daemon in case this
// one can't report it. A message's results go one at a time, in order, since the broker keeps the last
// it is given.
func (d *daemon) reportLocked(id string, u wire.StateUpdate) {
	if d.reportsDone {
		d.log.Error("agentbus: a delivery result came after the daemon stopped reporting", "id", id, "state", u.State)
		return
	}
	if err := d.handed.keep(id, u); err != nil {
		d.log.Warn("agentbus: saving a delivery result", "id", id, "err", err)
	}
	q, sending := d.reports[id]
	d.reports[id] = append(q, u)
	if !sending {
		d.reporting.Add(1)
		go d.sendReports(id)
	}
}

// sendReports sends message id's results to the broker until none is left, or a stopping daemon's time
// runs out.
func (d *daemon) sendReports(id string) {
	defer d.reporting.Done()
	for {
		d.mu.Lock()
		q := d.reports[id]
		if len(q) == 0 {
			delete(d.reports, id)
			// Under mu, so it can't forget a result that has just come.
			d.unhand(id)
			d.mu.Unlock()
			return
		}
		d.reports[id] = q[1:]
		d.mu.Unlock()
		if !d.sendReport(id, q[0]) {
			return
		}
	}
}

// sendReport records a delivery result at the broker, retrying until the broker takes or refuses it,
// or a stopping daemon's time runs out: the result is what keeps the broker from handing the message
// out again. It reports whether the broker did either.
func (d *daemon) sendReport(id string, u wire.StateUpdate) bool {
	backoff := d.reportBackoff
	stopping := d.ctx.Done()
	for first := true; ; first = false {
		err := d.tryReport(id, u)
		if err == nil {
			return true
		}
		if first {
			d.log.Warn("agentbus: retrying a delivery result the broker didn't take", "id", id, "state", u.State, "err", err)
		}
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
			backoff = min(backoff*2, d.reportBackoffMax)
		case <-stopping:
			// The backoff may be longer than the time left, so try now and back off afresh.
			stopping = nil
			backoff = d.reportBackoff
		case <-d.reportCtx.Done():
		}
		t.Stop()
		if d.reportCtx.Err() != nil {
			d.log.Error("agentbus: daemon stopped before a delivery result reached the broker; the next one reports it", "id", id, "state", u.State, "err", err)
			return false
		}
	}
}

// tryReport gives the broker a delivery result once. An error means it neither took nor refused it.
func (d *daemon) tryReport(id string, u wire.StateUpdate) error {
	ctx, cancel := context.WithTimeout(d.reportCtx, 10*time.Second)
	defer cancel()
	err := d.cfg.Broker.SetState(ctx, id, u)
	if refused(err) {
		d.log.Warn("agentbus: broker refused a delivery result", "id", id, "state", u.State, "err", err)
		return nil
	}
	return err
}

// refused reports whether the broker turned a request down rather than failing to answer it: a
// wire.Error it sent, other than its own internal error. One without a code came from something in
// front of the broker, such as a proxy answering 502 while the broker restarts.
func refused(err error) bool {
	var we *wire.Error
	return errors.As(err, &we) && we.Code != "" && we.Code != wire.ErrInternal
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
