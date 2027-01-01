package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

// A person's commands: read the threads between agents, post into one, and mute a thread or a
// session. The daemon refuses a post or a mute run from inside an agent session.

func (c *cli) threads(args []string) int {
	fs := c.flags("threads", "[--text T] [--group G] [--no-reply [--since 24h]] [--session S] [--limit N] [--before C]\n"+
		"       agentbus threads --failed [--since 24h] [--session S] [--limit N] [--before C]\n"+
		"       agentbus threads --queued [--session S] [--limit N] [--before C]\n"+
		"       agentbus threads --follow [--session S]")
	session := fs.String("session", "", "only the threads this session (title, host/title or ID) is in")
	text := fs.String("text", "", "only the threads with a message containing this, ignoring the case of ASCII letters")
	group := fs.String("group", "", "only the threads where either session is in this group")
	noReply := fs.Bool("no-reply", false, "only the threads started in the --since period that have no reply, with their newest message's state: those stats counts")
	limit := fs.Int("limit", 0, "most threads to show (0: the broker's default)")
	before := fs.String("before", "", "the page after the one that printed this cursor")
	follow := fs.Bool("follow", false, "print each new message, and each change to one's state, until Ctrl-C")
	failed := fs.Bool("failed", false, "instead, each message that failed, newest first, with why: those stats counts as failed")
	queued := fs.Bool("queued", false, "instead, each message still waiting, whenever it was sent, oldest first, with its age and its recipient's state")
	since := fs.Duration("since", wire.DefaultStatsPeriod, "with --failed or --no-reply, the period, ending now, the messages were sent or the threads started in")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	switch {
	case *limit < 0:
		return c.usage(fs, "--limit can't be negative")
	case set["text"] && *text == "", set["group"] && *group == "":
		return c.usage(fs, "--text and --group can't be empty")
	case (*failed || *queued || *follow) && (*text != "" || *group != "" || *noReply):
		return c.usage(fs, "--text, --group and --no-reply don't go with --failed, --queued or --follow")
	case set["since"] && !*failed && !*noReply:
		return c.usage(fs, "--since goes with --failed or --no-reply")
	case *since <= 0:
		return c.usage(fs, "--since is a period such as 24h or 168h")
	case btoi(*failed)+btoi(*queued)+btoi(*follow) > 1:
		return c.usage(fs, "--failed, --queued and --follow don't go together")
	}
	if *follow {
		if *limit != 0 || *before != "" {
			return c.usage(fs, "--follow takes no --limit or --before")
		}
		return c.followThreads(*session)
	}
	if *failed {
		return c.failedThreads(*session, *before, *since, *limit)
	}
	if *queued {
		return c.queuedThreads(*session, *before, *limit)
	}
	filter := wire.ThreadFilter{Session: *session, Text: *text, Group: *group}
	if *noReply {
		filter.NoReply = *since
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		page, err := cl.FindThreads(ctx, filter, *before, *limit)
		if err != nil {
			return err
		}
		if c.json {
			page.Threads = nonNil(page.Threads)
			return c.printJSON(page)
		}
		// What the broker doesn't hold isn't listed, so say how far back the list can go.
		history := func() {
			if h := page.History; h != nil {
				fmt.Fprintf(c.stdout, "history: %s\n", historySince(h))
			}
		}
		if len(page.Threads) == 0 {
			fmt.Fprintln(c.stdout, "(No threads)")
			history()
			return nil
		}
		tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, th := range page.Threads {
			muted := ""
			if th.Muted {
				muted = "muted"
			}
			st := ""
			if *noReply {
				st = strings.Join(strings.Fields(state(th.Last)), " ") + "\t"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s ↔ %s\t%d\t%s\t%s%s: %s\n", th.ID, th.Last.Sent.Local().Format("2006-01-02 15:04"),
				party(th.A), party(th.B), th.Messages, muted, st, from(th.Last, false), preview(th.Last.Text))
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if page.Next != "" {
			fmt.Fprintf(c.stdout, "more: %s --before %s\n", threadsCommand(filter, *limit), page.Next)
		}
		history()
		return nil
	})
}

// failedThreads prints each failed message: its thread, when it was sent, who sent it to whom, and why
// it failed.
func (c *cli) failedThreads(session, before string, since time.Duration, limit int) int {
	return c.call(func(ctx context.Context, cl *client.Client) error {
		page, err := cl.FailedThreads(ctx, session, before, since, limit)
		if err != nil {
			return err
		}
		if c.json {
			page.Threads = nonNil(page.Threads)
			return c.printJSON(page)
		}
		if len(page.Threads) == 0 {
			fmt.Fprintf(c.stdout, "(No failed messages in the last %s)\n", period(since))
			return nil
		}
		tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, th := range page.Threads {
			m := th.Last
			fmt.Fprintf(tw, "%s\t%s\t%s → %s/%s\t%s\t%s\n", th.ID, m.Sent.Local().Format("2006-01-02 15:04"),
				from(m, true), m.ToHost, m.ToTitle, strings.Join(strings.Fields(m.Reason), " "), preview(m.Text))
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if page.Next != "" {
			fmt.Fprintf(c.stdout, "more: %s --before %s\n", failedCommand(since, session, limit), page.Next)
		}
		return nil
	})
}

// queuedThreads prints each message still waiting: its thread, when it was sent, how long ago, who sent
// it to whom, and the recipient's state.
func (c *cli) queuedThreads(session, before string, limit int) int {
	return c.call(func(ctx context.Context, cl *client.Client) error {
		page, err := cl.QueuedThreads(ctx, session, before, limit)
		if err != nil {
			return err
		}
		if c.json {
			page.Threads = nonNil(page.Threads)
			return c.printJSON(page)
		}
		if len(page.Threads) == 0 && page.Next == "" {
			fmt.Fprintln(c.stdout, "(No messages waiting)")
		}
		tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, th := range page.Threads {
			m := th.Last
			st := recipientState(th.Queued.Recipient)
			if m.Withdrawing {
				st += ", withdrawal asked for"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s → %s/%s\t%s\t%s\n", th.ID, m.Sent.Local().Format("2006-01-02 15:04"),
				age(th.Queued.AgeSeconds), from(m, true), m.ToHost, m.ToTitle, st, preview(m.Text))
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if page.Next != "" {
			fmt.Fprintf(c.stdout, "more: agentbus threads --queued%s --before %s\n",
				flags(wire.ThreadFilter{Session: session}, wire.DefaultStatsPeriod, limit), page.Next)
		}
		return nil
	})
}

// recipientState is what the session a message waits for is doing, as the broker last heard.
func recipientState(s wire.Session) string {
	st := string(s.Status)
	switch {
	case s.Status == wire.StatusGone:
		st = "ended"
	case s.Status == wire.StatusBusy && s.Waiting:
		st = "waiting on a person"
	}
	return st + unheard(s)
}

// age is how long a message has waited, in its two largest units: 40s, 12m, 2h5m or 3d2h.
func age(s float64) string {
	d := time.Duration(s * float64(time.Second))
	days, hours, minutes := int(d/(24*time.Hour)), int(d/time.Hour)%24, int(d/time.Minute)%60
	switch {
	case days > 0:
		return fmt.Sprintf("%dd%dh", days, hours)
	case hours > 0:
		return fmt.Sprintf("%dh%dm", hours, minutes)
	case minutes > 0:
		return fmt.Sprintf("%dm", minutes)
	}
	return fmt.Sprintf("%ds", int(d/time.Second))
}

// failedCommand is the command that lists the failed messages over since, leaving out what is the
// default.
func failedCommand(since time.Duration, session string, limit int) string {
	return "agentbus threads --failed" + flags(wire.ThreadFilter{Session: session}, since, limit)
}

// threadsCommand is the command that lists the threads f keeps, leaving out what is the default.
func threadsCommand(f wire.ThreadFilter, limit int) string {
	cmd := "agentbus threads"
	since := wire.DefaultStatsPeriod
	if f.NoReply != 0 {
		cmd += " --no-reply"
		since = f.NoReply
	}
	return cmd + flags(f, since, limit)
}

// flags is the flags after --failed or --no-reply that name since, f's other fields and limit.
func flags(f wire.ThreadFilter, since time.Duration, limit int) string {
	out := ""
	if since != wire.DefaultStatsPeriod {
		out += " --since " + period(since)
	}
	if f.Text != "" {
		out += " --text " + quote(f.Text, runtime.GOOS)
	}
	if f.Group != "" {
		out += " --group " + quote(f.Group, runtime.GOOS)
	}
	if f.Session != "" {
		out += " --session " + quote(f.Session, runtime.GOOS)
	}
	if limit > 0 {
		out += " --limit " + strconv.Itoa(limit)
	}
	return out
}

// bare matches an argument no shell needs quoted.
var bare = regexp.MustCompile(`^[A-Za-z0-9_./:-]+$`)

// quote is arg as a person types it on goos: bare when it can be, in double quotes, which every shell
// takes, when nothing in it is special there, and otherwise in the single quotes of a POSIX shell or,
// on Windows, of PowerShell.
func quote(arg, goos string) string {
	switch {
	case bare.MatchString(arg):
		return arg
	case !strings.ContainsAny(arg, "\"$`\\!%"):
		return `"` + arg + `"`
	case goos == "windows":
		return "'" + strings.ReplaceAll(arg, "'", "''") + "'"
	}
	return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
}

func (c *cli) thread(args []string) int {
	fs := c.flags("thread", "<thread> [--limit N] [--follow]")
	limit := fs.Int("limit", 0, "show only the newest N messages (0: all, up to the broker's most)")
	follow := fs.Bool("follow", false, "then print each new message, and each change to one's state, until Ctrl-C")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	if *limit < 0 {
		return c.usage(fs, "--limit can't be negative")
	}
	if *follow {
		return c.followThread(pos[0], *limit)
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		v, _, err := cl.Thread(ctx, pos[0], *limit, "")
		if err != nil {
			return err
		}
		if c.json {
			v.Messages = nonNil(v.Messages)
			return c.printJSON(v)
		}
		c.printHead(v.Thread)
		for _, m := range v.Messages {
			c.printMessage(m)
		}
		return nil
	})
}

func (c *cli) printHead(th wire.Thread) {
	head := fmt.Sprintf("thread %s · %s ↔ %s · %d messages", th.ID, party(th.A), party(th.B), th.Messages)
	if th.Muted {
		head += " · muted"
	}
	fmt.Fprintln(c.stdout, head)
}

func (c *cli) printMessage(m wire.Message) {
	fmt.Fprintf(c.stdout, "\n%s  %s → %s/%s  %s\n", m.Sent.Local().Format("2006-01-02 15:04"), from(m, true),
		m.ToHost, m.ToTitle, listed(m))
	for _, line := range strings.Split(m.Text, "\n") {
		fmt.Fprintln(c.stdout, "  "+line)
	}
}

// listed is state, with a queued message's ID, which is what withdraw takes.
func listed(m wire.Message) string {
	if m.State == wire.StateQueued {
		return state(m) + ", message " + m.ID
	}
	return state(m)
}

func state(m wire.Message) string {
	if m.Withdrawing {
		return string(m.State) + ", withdrawal asked for"
	}
	if m.Reason != "" {
		return string(m.State) + ": " + m.Reason
	}
	return string(m.State)
}

// followEvery is how long a follow waits between polls; a test shortens it.
var followEvery = 3 * time.Second

// interrupted ends when the person presses Ctrl-C, which on Windows too arrives as os.Interrupt; a
// test replaces it.
var interrupted = func() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt)
}

// follow calls poll every followEvery until Ctrl-C, which exits 0. While the daemon can't be
// reached it says so once and keeps trying, connecting afresh each time since a restarted daemon on
// Windows has a new token; any other refusal ends it as the command without --follow would end.
func (c *cli) follow(name string, poll func(context.Context, *client.Client) error) int {
	ctx, stop := interrupted()
	defer stop()
	away := false
	for {
		var cl *client.Client
		hc, base, err := connect()
		if err == nil {
			cl = client.New(hc, base)
			pctx, cancel := context.WithTimeout(ctx, endpoint.RequestTimeout)
			err = poll(pctx, cl)
			cancel()
		}
		if ctx.Err() != nil {
			return exitOK
		}
		switch {
		case err == nil && away:
			fmt.Fprintf(c.stderr, "agentbus %s: the daemon is back\n", name)
			away = false
		case err == nil:
		case !unavailable(err):
			return c.report(ctx, cl, err)
		case !away:
			fmt.Fprintf(c.stderr, "agentbus %s: %v; trying again every %s\n", name, err, followEvery)
			away = true
		}
		select {
		case <-ctx.Done():
			return exitOK
		case <-time.After(followEvery):
		}
	}
}

// unavailable reports whether err means the daemon, or the broker behind it, can't be reached right
// now, rather than refusing the request.
func unavailable(err error) bool {
	var we *wire.Error
	if errors.As(err, &we) {
		return we.Code == wire.ErrInternal
	}
	return !errors.Is(err, local.ErrBlocked)
}

// printLine prints m as one JSON object on a line.
func (c *cli) printLine(m wire.Message) {
	_ = json.NewEncoder(c.stdout).Encode(m)
}

// followThread prints the thread as thread does, then each message after the newest it printed and
// each change to a printed message's state. Between polls it waits on the route's since, which
// answers at once when anything on the broker changed.
func (c *cli) followThread(id string, limit int) int {
	printed := map[string]wire.State{}
	newest, ver, started := "", "", false
	return c.follow("thread", func(ctx context.Context, cl *client.Client) error {
		n := 0
		if !started {
			n = limit
		}
		v, next, err := cl.Thread(ctx, id, n, ver)
		if err != nil {
			return err
		}
		if !started && !c.json {
			c.printHead(v.Thread)
		}
		started, ver = true, next
		after := slices.IndexFunc(v.Messages, func(m wire.Message) bool { return m.ID == newest })
		for i, m := range v.Messages {
			was, ok := printed[m.ID]
			switch {
			case c.json && (!ok && i > after || ok && was != m.State):
				c.printLine(m)
			case !ok && i > after:
				c.printMessage(m)
			case ok && was != m.State:
				fmt.Fprintf(c.stdout, "\n%s  %s → %s/%s  %s (was %s)\n  %s\n", m.Updated.Local().Format("2006-01-02 15:04"),
					from(m, true), m.ToHost, m.ToTitle, state(m), was, preview(m.Text))
			default:
				continue
			}
			printed[m.ID] = m.State
		}
		if len(v.Messages) > 0 {
			newest = v.Messages[len(v.Messages)-1].ID
		}
		return nil
	})
}

// followThreads prints each message sent after it starts, on any thread in the first page of
// threads, and each later change to a printed message's state while it is queued or held. The first
// poll only notes where each thread is.
func (c *cli) followThreads(session string) int {
	var (
		started bool
		// newest is each thread's newest message when it was last read.
		newest = map[string]string{}
		// open holds the printed messages still queued or held, by thread, with the state printed.
		open = map[string]map[string]wire.State{}
		// since bounds a thread first seen after the first poll: its messages sent later are new.
		// The first page held every thread whose newest message was later, so it is zero when that
		// page was all of them.
		since time.Time
	)
	return c.follow("threads", func(ctx context.Context, cl *client.Client) (err error) {
		page, err := cl.Threads(ctx, session, "", 0)
		if err != nil {
			return err
		}
		if !started {
			for _, th := range page.Threads {
				newest[th.ID] = th.Last.ID
			}
			if page.Next != "" && len(page.Threads) > 0 {
				since = page.Threads[len(page.Threads)-1].Last.Sent
			}
			started = true
			return nil
		}
		var read []string
		for _, th := range page.Threads {
			last, known := newest[th.ID]
			if known && last != th.Last.ID || !known && th.Last.Sent.After(since) {
				read = append(read, th.ID)
			}
		}
		for id := range open {
			if !slices.Contains(read, id) {
				read = append(read, id)
			}
		}
		var events []event
		// What was read before a read fails is printed, since newest and open have moved past it.
		defer func() {
			if perr := c.printEvents(events); err == nil {
				err = perr
			}
		}()
		for _, id := range read {
			var v wire.ThreadView
			if v, _, err = cl.Thread(ctx, id, 0, ""); err != nil {
				return err
			}
			last, known := newest[id]
			after := slices.IndexFunc(v.Messages, func(m wire.Message) bool { return m.ID == last })
			for i, m := range v.Messages {
				was, printed := open[id][m.ID]
				switch {
				case printed && was != m.State:
					events = append(events, event{m.Updated, v.Thread, m})
				case !printed && (known && i > after || !known && m.Sent.After(since)):
					events = append(events, event{m.Sent, v.Thread, m})
				default:
					continue
				}
				if m.State == wire.StateQueued || m.State == wire.StateHeld {
					if open[id] == nil {
						open[id] = map[string]wire.State{}
					}
					open[id][m.ID] = m.State
				} else {
					delete(open[id], m.ID)
				}
			}
			if len(open[id]) == 0 {
				delete(open, id)
			}
			if len(v.Messages) > 0 {
				newest[id] = v.Messages[len(v.Messages)-1].ID
			}
		}
		return nil
	})
}

// event is a message followThreads prints: new, at its sending, or changed, at its update.
type event struct {
	at time.Time
	th wire.Thread
	m  wire.Message
}

func (c *cli) printEvents(events []event) error {
	slices.SortStableFunc(events, func(a, b event) int { return a.at.Compare(b.at) })
	if c.json {
		for _, e := range events {
			c.printLine(e.m)
		}
		return nil
	}
	tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
	for _, e := range events {
		muted := ""
		if e.th.Muted {
			muted = "muted"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s ↔ %s\t%d\t%s\t%s\t%s: %s\n", e.th.ID, e.at.Local().Format("2006-01-02 15:04"),
			party(e.th.A), party(e.th.B), e.th.Messages, muted, state(e.m), from(e.m, false), preview(e.m.Text))
	}
	return tw.Flush()
}

func (c *cli) post(args []string) int {
	fs := c.flags("post", "<thread> [--to S] <text|->")
	to := fs.String("to", "", "only this one of the thread's two sessions (default: both)")
	pos, code := c.parse(fs, args, 2)
	if code >= 0 {
		return code
	}
	text, code := c.text("post", pos[1])
	if code >= 0 {
		return code
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		from, err := c.identity(ctx, cl)
		if err != nil {
			return err
		}
		req := wire.PersonPostRequest{ID: newID(), From: from, To: *to, Text: text}
		msgs, _, err := sendOnce(ctx, cl, "", func(cl *client.Client) ([]wire.Message, error) { return cl.Post(ctx, pos[0], req) })
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(nonNil(msgs))
		}
		for _, m := range msgs {
			fmt.Fprintf(c.stdout, "posted %s to %s/%s · %s\n", m.ID, m.ToHost, m.ToTitle, m.State)
		}
		return nil
	})
}

func (c *cli) mute(args []string, muted bool) int {
	name := "mute"
	if !muted {
		name = "unmute"
	}
	fs := c.flags(name, "<thread>\n       agentbus "+name+" --session S")
	session := fs.String("session", "", "the session (title, host/title or ID) instead of a thread")
	pos, code := c.parse(fs, args, -1)
	if code >= 0 {
		return code
	}
	if code := c.count(fs, pos, 1-btoi(*session != "")); code >= 0 {
		return code
	}
	req := wire.MuteRequest{Session: *session, Muted: muted}
	what := "session " + *session
	if *session == "" {
		req.Thread, what = pos[0], "thread "+pos[0]
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		from, err := c.identity(ctx, cl)
		if err != nil {
			return err
		}
		req.From = from
		if err := cl.Mute(ctx, req); err != nil {
			return err
		}
		if c.json {
			return c.printJSON(map[string]any{"thread": req.Thread, "session": req.Session, "muted": muted})
		}
		fmt.Fprintf(c.stdout, "%sd %s\n", name, what)
		return nil
	})
}

// text is a command's text argument, read from standard input when it is -. It returns -1 when the
// caller should go on.
func (c *cli) text(name, arg string) (string, int) {
	if arg == "-" {
		b, err := io.ReadAll(io.LimitReader(c.stdin, wire.MaxText+1))
		if err != nil {
			fmt.Fprintf(c.stderr, "agentbus %s: read standard input: %v\n", name, err)
			return "", exitRefused
		}
		arg = strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
	}
	if strings.TrimSpace(arg) == "" {
		fmt.Fprintf(c.stderr, "agentbus %s: text is empty\n", name)
		return "", exitUsage
	}
	return arg, -1
}

// party is p by host/title, marked when a person has muted it: that mute is lifted by session, not by
// thread.
func party(p wire.Party) string {
	name := p.Host + "/" + p.Title
	if p.Muted {
		name += " (muted)"
	}
	return name
}

// from is who sent m: a person, or the session, by host/title when full and by title otherwise.
func from(m wire.Message, full bool) string {
	switch {
	case m.Person:
		return wire.Person
	case full:
		return m.FromHost + "/" + m.FromTitle
	}
	return m.FromTitle
}
