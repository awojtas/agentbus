// Command agentbus lists, messages and replies to agent sessions through this host's daemon. Its
// commands and exit codes are in docs/api.md.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/internal/claude"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/opencode"
	"github.com/awojtas/agentbus/v3/local"
	"github.com/awojtas/agentbus/v3/wire"
)

const (
	exitOK = iota
	exitRefused
	exitUsage
	exitNotRunning
)

// version is the release's tag, set by scripts/build-release.sh with -ldflags.
var version = "dev"

// getppid is replaced in tests.
var getppid = os.Getppid

const usage = `usage: agentbus <command> [flags]

Set up (it asks which, does only what isn't done yet, and is safe to run again):
  setup broker [--keep 90d]
                           on the one machine every workstation reaches; prints their token.
                           Threads quiet for --keep are removed; 0 keeps everything
  setup workstation <token>
                           on each other workstation
  setup --undo             remove what setup installed

Commands:
  list [--all] [--role R] [--group G]
                           the sessions you can message: host/title, harness, status, group, roles
  send <to> <text|->       start a thread; - reads standard input
  send --role R [--group G] <text|->
                           start a thread with the session that has role R
  reply <thread> <text|->  reply on a thread
  withdraw <message>       take back a message you sent that hasn't been delivered yet
  inbox [--limit N]        this session's recent messages and their states
  register --harness H     register this session (hooks run it)
  hook claude|codex        what setup's hooks run: register the session and print the instructions
  opencode install         install the OpenCode plugin
  mcp                      serve list, send, reply, withdraw, inbox, thread and
                           threads as MCP tools over stdio
  status                   whether this session can send and receive, and if not, what to fix
  stats [--since 24h]      how many messages were sent and delivered, how many threads got a
                           reply, and how fast
  broker [--keep 90d]      run the broker in the foreground (setup keeps it running)
  broker backup <file>     copy the broker's database to a new file while it runs
  broker end-host <host>   on the broker's machine, end the sessions of a workstation
                           that is never coming back, and fail the messages waiting for it
  daemon                   run the daemon in the foreground (setup keeps it running)
  version                  this build's version and protocol

A person's commands, refused from inside an agent session except threads and thread:
  threads [--session S] [--text T] [--group G] [--no-reply [--since 24h]]
          [--failed [--since 24h]] [--queued] [--follow]
                           the threads between sessions, newest activity first;
                           --text, --group and --no-reply keep those with a message
                           containing T, with a session in G, or that got no reply;
                           --failed lists instead each failed message and why;
                           --queued each message still waiting, oldest first, with
                           its age and its recipient's state;
                           --follow prints each new message until Ctrl-C
  thread <thread> [--follow]
                           one thread's messages and their states
  post <thread> [--to S] <text|->
                           post into a thread, to one of its sessions or both
  mute <thread>, mute --session S, unmute ...
                           stop, or let again, agents sending on a thread or to and from a session

Every command takes --json. Run agentbus <command> -h for its flags.
`

func main() {
	os.Exit(run(os.Args[1:], os.Environ(), os.Stdin, os.Stdout, os.Stderr))
}

type cli struct {
	lines  *bufio.Scanner // standard input's lines, once setup asks a question
	env    []string
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
	json   bool
}

func run(args, env []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	c := &cli{env: env, stdin: stdin, stdout: stdout, stderr: stderr}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "-h", "-help", "--help", "help":
		fmt.Fprint(stdout, usage)
		return exitOK
	}
	if f, ok := commands[cmd]; ok {
		return f(c, rest)
	}
	fmt.Fprintf(stderr, "agentbus: unknown command %q\n\n%s", cmd, usage)
	return exitUsage
}

// commands is what the instructions package's text may name; a test holds it to that.
var commands = map[string]func(*cli, []string) int{
	"list":     (*cli).list,
	"send":     func(c *cli, args []string) int { return c.send(args, false) },
	"reply":    func(c *cli, args []string) int { return c.send(args, true) },
	"withdraw": (*cli).withdraw,
	"inbox":    (*cli).inbox,
	"register": (*cli).register,
	"opencode": (*cli).openCode,
	"setup":    (*cli).setupCmd,
	"hook":     (*cli).hook,
	"mcp":      (*cli).mcp,
	"status":   (*cli).status,
	"broker":   (*cli).broker,
	"daemon":   (*cli).daemon,
	"version":  (*cli).version,
	"threads":  (*cli).threads,
	"thread":   (*cli).thread,
	"post":     (*cli).post,
	"mute":     func(c *cli, args []string) int { return c.mute(args, true) },
	"unmute":   func(c *cli, args []string) int { return c.mute(args, false) },
	"stats":    (*cli).stats,
}

// flags makes a command's FlagSet with the shared --json flag. Help leaves out a flag with no
// usage text, which is how a flag that does nothing yet stays accepted but unoffered.
func (c *cli) flags(name, synopsis string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(c.stderr)
	fs.BoolVar(&c.json, "json", false, "print the answer as JSON")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: agentbus %s %s\n", name, synopsis)
		shown := flag.NewFlagSet(name, flag.ContinueOnError)
		shown.SetOutput(fs.Output())
		fs.VisitAll(func(f *flag.Flag) {
			if f.Usage != "" {
				shown.Var(f.Value, f.Name, f.Usage)
				shown.Lookup(f.Name).DefValue = f.DefValue
			}
		})
		shown.PrintDefaults()
	}
	return fs
}

// parse parses flags wherever they fall among the positional arguments, so `send bob hi --json`
// works, and checks the positional count unless it is negative. It returns -1 when the caller should
// go on.
func (c *cli) parse(fs *flag.FlagSet, args []string, positional int) ([]string, int) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, exitOK
			}
			return nil, exitUsage
		}
		rest := fs.Args()
		if len(rest) == 0 {
			break
		}
		// Parse consumes a "--" and stops after it: everything past it is positional, even "-x".
		if i := len(args) - len(rest); i > 0 && args[i-1] == "--" {
			pos = append(pos, rest...)
			break
		}
		pos = append(pos, rest[0])
		args = rest[1:]
	}
	if positional < 0 {
		return pos, -1
	}
	return pos, c.count(fs, pos, positional)
}

// count checks there are want positional arguments, returning -1 when there are.
func (c *cli) count(fs *flag.FlagSet, pos []string, want int) int {
	if len(pos) == want {
		return -1
	}
	return c.usage(fs, fmt.Sprintf("want %d argument(s), got %d", want, len(pos)))
}

func (c *cli) usage(fs *flag.FlagSet, problem string) int {
	fmt.Fprintf(c.stderr, "agentbus %s: %s\n", fs.Name(), problem)
	fs.Usage()
	return exitUsage
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (c *cli) version(args []string) int {
	fs := c.flags("version", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	if c.json {
		if err := c.printJSON(map[string]string{"version": version, "protocol": wire.ProtocolVersion}); err != nil {
			fmt.Fprintf(c.stderr, "agentbus version: %v\n", err)
			return exitRefused
		}
		return exitOK
	}
	fmt.Fprintf(c.stdout, "%s (protocol %s)\n", version, wire.ProtocolVersion)
	return exitOK
}

// openCode installs the OpenCode plugin, which registers OpenCode's sessions and delivers to them.
// It doesn't need the daemon.
func (c *cli) openCode(args []string) int {
	fs := c.flags("opencode", "install")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	if pos[0] != "install" {
		fmt.Fprintf(c.stderr, "agentbus opencode: unknown subcommand %q\n", pos[0])
		fs.Usage()
		return exitUsage
	}
	path, err := opencode.Install()
	if err != nil {
		fmt.Fprintf(c.stderr, "agentbus opencode install: %v\n", err)
		return exitRefused
	}
	warning := opencode.VersionWarning(opencode.Version())
	if c.json {
		out := map[string]string{"path": path}
		if warning != "" {
			out["warning"] = warning
		}
		if err := c.printJSON(out); err != nil {
			fmt.Fprintf(c.stderr, "agentbus opencode install: %v\n", err)
			return exitRefused
		}
		return exitOK
	}
	fmt.Fprintln(c.stdout, path)
	if warning != "" {
		fmt.Fprintf(c.stderr, "Warning: %s\n", warning) // standard output is only the path
	}
	return exitOK
}

func (c *cli) list(args []string) int {
	fs := c.flags("list", "[--all] [--role R] [--group G]")
	all := fs.Bool("all", false, "include sessions that have ended")
	role := fs.String("role", "", "only the sessions that have this role")
	group := fs.String("group", "", "only the sessions in this group")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		cfg, err := cl.Config(ctx)
		if err != nil {
			return err
		}
		sessions, err := cl.Sessions(ctx)
		if err != nil {
			return err
		}
		sessions = slices.DeleteFunc(sessions, func(s wire.Session) bool {
			return (!*all && s.Status == wire.StatusGone) || (*role != "" && !slices.Contains(s.Roles, *role)) ||
				(*group != "" && s.Group != *group)
		})
		if c.json {
			return c.printJSON(nonNil(sessions))
		}
		if len(sessions) == 0 {
			fmt.Fprintln(c.stdout, "(No sessions)")
			return nil
		}
		me := caller(cfg, c.env)
		tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, s := range sessions {
			you := ""
			if s.Host == cfg.Host && s.Speaks(me) {
				you = "\t(you)"
			}
			status := string(s.Status)
			if s.Muted {
				status += ", muted"
			}
			status += unheard(s)
			line := fmt.Sprintf("%s/%s\t%s\t%s", s.Host, s.Title, s.Harness, status)
			if s.Group != "" || len(s.Roles) > 0 || you != "" || s.Purpose != "" {
				line += "\t" + s.Group + "\t" + strings.Join(s.Roles, ",")
			}
			line += you
			if s.Purpose != "" {
				if you == "" {
					line += "\t"
				}
				line += "\t" + s.Purpose
			}
			fmt.Fprintln(tw, line)
		}
		return tw.Flush()
	})
}

// unheard is what to add to a session whose workstation has stopped reporting, or nothing.
func unheard(s wire.Session) string {
	if !s.Unheard {
		return ""
	}
	return ", not heard from since " + s.LastSeen.Local().Format("2006-01-02 15:04")
}

// caller is the session ID the daemon reads from env: the first identity variable that is set.
func caller(cfg wire.Config, env []string) string {
	return client.Identity(cfg.IdentityVars, env).Session(cfg.IdentityVars)
}

func (c *cli) send(args []string, reply bool) int {
	name, synopsis := "send", "<to> <text|->\n       agentbus send --role R [--group G] <text|->"
	if reply {
		name, synopsis = "reply", "<thread> <text|->"
	}
	fs := c.flags(name, synopsis)
	var role, group string
	if !reply {
		fs.StringVar(&role, "role", "", "send to a session that has this role, instead of to a title")
		fs.StringVar(&group, "group", "", "with --role, only a session in this group")
	}
	// A role takes the recipient's place, so the positionals are counted once the flags are known.
	pos, code := c.parse(fs, args, -1)
	if code >= 0 {
		return code
	}
	roleSet := false
	fs.Visit(func(f *flag.Flag) { roleSet = roleSet || f.Name == "role" })
	switch {
	case roleSet && role == "":
		return c.usage(fs, "--role is empty")
	case group != "" && !roleSet:
		return c.usage(fs, "--group narrows --role; give one")
	}
	if code := c.count(fs, pos, 2-btoi(roleSet)); code >= 0 {
		return code
	}
	text := pos[len(pos)-1]
	if text == "-" {
		b, err := io.ReadAll(io.LimitReader(c.stdin, wire.MaxText+1))
		if err != nil {
			fmt.Fprintf(c.stderr, "agentbus %s: read standard input: %v\n", name, err)
			return exitRefused
		}
		// A trailing newline is how a shell or heredoc ends the text, not part of it.
		text = strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
	}
	if strings.TrimSpace(text) == "" {
		fmt.Fprintf(c.stderr, "agentbus %s: text is empty\n", name)
		return exitUsage
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		from, err := c.identity(ctx, cl)
		if err != nil {
			return err
		}
		req := wire.SendRequest{ID: newID(), From: from, Kind: wire.KindMessage, Text: text}
		switch {
		case reply:
			req.Thread = pos[0]
		case role != "":
			req.Role, req.Group = role, group
		default:
			req.To = pos[0]
		}
		m, cl, err := sendOnce(ctx, cl, req.ID, func(cl *client.Client) (wire.Message, error) { return cl.Send(ctx, req) })
		if we := (*wire.Error)(nil); req.To != "" && errors.As(err, &we) && we.Code == wire.ErrUnknownTo {
			we.Candidates = suggest(ctx, cl, c.env, req.To)
		}
		if err != nil {
			if !c.json {
				c.notSent(err)
			}
			return err
		}
		if c.json {
			return c.printJSON(m)
		}
		line := fmt.Sprintf("sent %s · thread %s · %s", m.ID, m.Thread, m.State)
		if m.Reason != "" {
			line += " · " + m.Reason
		}
		if req.Role != "" && m.ToTitle != "" {
			line += fmt.Sprintf(" · to %s/%s", m.ToHost, m.ToTitle)
			if m.Picked > 1 {
				line += fmt.Sprintf(" (picked from %d by role)", m.Picked)
			}
		}
		// The sent line goes last: agents often read only a command's last line.
		if m.State == wire.StateQueued {
			fmt.Fprintf(c.stdout, "queued: %s, so don't send it again; `agentbus withdraw %s` takes it back until then\n", whyQueued(ctx, cl, m), m.ID)
		}
		fmt.Fprintln(c.stdout, line)
		return nil
	})
}

// notSent makes report's last line for a send whose recipient couldn't be picked say that it wasn't
// sent, by printing the candidates here, above it. It isn't worded "nothing was sent", which
// instructions.Agent says to answer by sending the same again.
func (c *cli) notSent(err error) {
	var we *wire.Error
	if !errors.As(err, &we) || (we.Code != wire.ErrUnknownTo && we.Code != wire.ErrAmbiguous) {
		return
	}
	if len(we.Candidates) > 0 {
		heading := "the closest live sessions:"
		if we.Code == wire.ErrAmbiguous {
			heading = "the matching live sessions:"
		}
		fmt.Fprintln(c.stderr, heading)
		c.printCandidates(we)
	}
	we.Message, we.Candidates = "not sent: "+we.Message, nil
}

func (c *cli) printCandidates(we *wire.Error) {
	for _, s := range we.Candidates {
		fmt.Fprintf(c.stderr, "  %s/%s%s\n", s.Host, s.Title, unheard(s))
	}
}

// resendGap is the wait between a send's attempts while the daemon restarts.
const resendGap = 250 * time.Millisecond

// sendOnce makes send's request, a send, a reply or a person's post, and when the daemon goes away
// without answering, as it does when it restarts, makes it again until a daemon answers or ctx ends.
// send uses the same ID each time, which the broker takes as the same message, so it goes once.
// sendOnce returns the client for the daemon that answered. id is for unsure.
func sendOnce[T any](ctx context.Context, cl *client.Client, id string, send func(*client.Client) (T, error)) (T, *client.Client, error) {
	m, err := send(cl)
	if err == nil || neverPosted(err) {
		return m, cl, err
	}
	// From here on the message may have gone, so only the broker's own refusal says it didn't: it
	// looks for the ID before it refuses.
	for {
		select {
		case <-ctx.Done():
			return m, cl, unsure(id, "the agentbus daemon didn't answer in time")
		case <-time.After(resendGap):
		}
		// Dialed anew: on Windows a restarted daemon's loopback endpoint has another port and token.
		hc, base, err := connect()
		if err != nil {
			continue
		}
		cl = client.New(hc, base)
		m, err = send(cl)
		var we *wire.Error
		if err == nil {
			return m, cl, nil
		}
		if !errors.As(err, &we) {
			continue
		}
		switch we.Code {
		case wire.ErrUnknownSender:
			// A daemon listens before its first report tells it which sessions its host lists.
		case wire.ErrInternal:
			// Its message can say nothing was sent, which is true only of this daemon's attempts.
			return m, cl, unsure(id, "the agentbus daemon restarted, and then couldn't get the broker's answer")
		case wire.ErrProtocol, wire.ErrUnsupported, wire.ErrUnauthorized, wire.ErrNotPerson, "":
			return m, cl, unsure(id, "the agentbus daemon restarted, and then refused: "+we.Message)
		default:
			return m, cl, err
		}
	}
}

// neverPosted reports whether a failed first attempt settles that the message didn't go: it was
// refused, or no connection to the daemon was made.
func neverPosted(err error) bool {
	var we *wire.Error
	var oe *net.OpError
	return errors.As(err, &we) || errors.Is(err, client.ErrNotRunning) || (errors.As(err, &oe) && oe.Op == "dial")
}

// unsure is the error for a send whose outcome can't be told. It wraps nothing, so report can't take
// it for a refusal or for no daemon running, which both mean the message didn't go.
// id is empty for a person's post, which can't be withdrawn.
func unsure(id, why string) error {
	if id == "" {
		return fmt.Errorf("%s, so the message may have been sent: check `agentbus threads` before sending it again", why)
	}
	return fmt.Errorf("%s, so message %s may have been sent: check `agentbus threads` before sending it again, "+
		"or take it back while it's queued with `agentbus withdraw %s`", why, id, id)
}

const (
	// lookupWait bounds reading the recipient's status: the send has already waited wire.SendWait.
	lookupWait = 3 * time.Second
	// reportGap is how long before a send its recipient's last report can be. A daemon reports every
	// 30 seconds, and the send has itself waited wire.SendWait, so an older one means it missed two.
	reportGap = 30 * time.Second
)

// whyQueued says why m is still queued, and what happens to it next.
func whyQueued(ctx context.Context, cl *client.Client, m wire.Message) string {
	to := m.ToHost + "/" + m.ToTitle
	unknown := "the broker holds it and delivers it when " + to + " is idle"
	ctx, cancel := context.WithTimeout(ctx, lookupWait)
	defer cancel()
	sessions, err := cl.Sessions(ctx)
	if err != nil {
		return unknown
	}
	i := slices.IndexFunc(sessions, func(s wire.Session) bool { return s.ID == m.To })
	if i < 0 {
		return unknown
	}
	s := sessions[i]
	switch {
	case s.Status == wire.StatusGone:
		return to + " has ended; no other session gets it, and a notice tells you when it fails"
	// Both times are the broker's, so this workstation's clock doesn't matter.
	case s.LastSeen.Before(m.Sent.Add(-reportGap)):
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

// suggest is the live sessions closest to to, a name no session has, or none when they can't be
// listed: a refusal is still a refusal without them.
func suggest(ctx context.Context, cl *client.Client, env []string, to string) []wire.Session {
	cfg, err := cl.Config(ctx)
	if err != nil {
		return nil
	}
	sessions, err := cl.Sessions(ctx)
	if err != nil {
		return nil
	}
	return closest(to, sessions, cfg.Host, caller(cfg, env))
}

// closest is up to three live sessions, other than the caller's (me on host), whose names are near
// to. A name is near when it has every word of to, since a half-remembered title usually drops or
// reorders words (a seat launcher's cultureshock-ci-engineer for cultureshock-seat-ci-engineer), or
// is within one edit per five characters of it, for a typo; so a short name like bob matches only a
// title with the word bob in it, not every three-letter title. The nearest by edit distance come
// first. A to with a slash is compared with host/title, so a wrong host still finds the session.
func closest(to string, sessions []wire.Session, host, me string) []wire.Session {
	to = strings.ToLower(to)
	n := utf8.RuneCountInString(to)
	if n > wire.MaxName*2 {
		return nil
	}
	words := strings.FieldsFunc(to, notWordRune)
	type near struct {
		s    wire.Session
		name string
		dist int
	}
	var found []near
	for _, s := range sessions {
		if s.Status == wire.StatusGone || (s.Host == host && s.Speaks(me)) {
			continue
		}
		name := strings.ToLower(s.Title)
		if strings.Contains(to, "/") {
			name = strings.ToLower(s.Host) + "/" + name
		}
		has := strings.FieldsFunc(name, notWordRune)
		all := len(words) > 0 && !slices.ContainsFunc(words, func(w string) bool { return !slices.Contains(has, w) })
		d := editDistance(to, name)
		if all || d <= (n+1)/5 {
			found = append(found, near{s, s.Host + "/" + s.Title, d})
		}
	}
	slices.SortFunc(found, func(a, b near) int {
		if a.dist != b.dist {
			return a.dist - b.dist
		}
		return strings.Compare(a.name, b.name)
	})
	var out []wire.Session
	for _, f := range found[:min(3, len(found))] {
		out = append(out, f.s)
	}
	return out
}

func notWordRune(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }

// editDistance is the Levenshtein distance between a and b, in runes.
func editDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev, cur := make([]int, len(rb)+1), make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+btoi(ra[i-1] != rb[j-1]))
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}

func (c *cli) inbox(args []string) int {
	fs := c.flags("inbox", "[--limit N]")
	limit := fs.Int("limit", 0, "most messages to show (0: the broker's default)")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	if *limit < 0 {
		fmt.Fprintln(c.stderr, "agentbus inbox: --limit can't be negative")
		return exitUsage
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		from, err := c.identity(ctx, cl)
		if err != nil {
			return err
		}
		msgs, err := cl.Inbox(ctx, wire.InboxRequest{From: from, Limit: *limit})
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(nonNil(msgs))
		}
		if len(msgs) == 0 {
			fmt.Fprintln(c.stdout, "(No messages)")
			return nil
		}
		tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, m := range msgs {
			fmt.Fprintf(tw, "%s\t%s\t%s/%s → %s/%s\t%s\t%s\n", m.Thread, m.Sent.Local().Format("2006-01-02 15:04"),
				m.FromHost, m.FromTitle, m.ToHost, m.ToTitle, strings.Join(strings.Fields(listed(m)), " "), preview(m.Text))
		}
		return tw.Flush()
	})
}

func (c *cli) register(args []string) int {
	fs := c.flags("register", "--harness H [--title T] [--group G] [--role R]... [--purpose P] [handle flags]")
	var r wire.Registration
	harness := fs.String("harness", "", "claude, codex, opencode or other (required)")
	fs.StringVar(&r.Title, "title", "", "the session's title (default: $AGENTBUS_TITLE, else the folder's name)")
	fs.StringVar(&r.Group, "group", "", "the session's group")
	fs.Func("role", "a role the session has, such as ci-engineer; repeat for more", func(v string) error {
		r.Roles = append(r.Roles, v)
		return nil
	})
	fs.StringVar(&r.Purpose, "purpose", "", "one line on what the session is working on, shown in list")
	fs.StringVar(&r.Handle.ClaudeSocket, "claude-socket", "", "Claude Code's messaging socket (default for claude: $CLAUDE_CODE_MESSAGING_SOCKET)")
	fs.StringVar(&r.Handle.ClaudeToken, "claude-token", "", "Claude Code's messaging token (default for claude: $CLAUDE_CODE_MESSAGING_TOKEN)")
	fs.IntVar(&r.Handle.PID, "pid", 0, "the session's process ID (default for claude: this command's parent)")
	fs.StringVar(&r.Handle.CodexThread, "codex-thread", "", "Codex's thread ID (default for codex: $CODEX_THREAD_ID)")
	fs.StringVar(&r.Handle.CodexRollout, "codex-rollout", "", "Codex's rollout file for the thread")
	fs.StringVar(&r.Handle.OpenCodeSession, "opencode-session", "", "OpenCode's session ID (--pid is then the OpenCode process's)")
	// Nothing reads it, so help leaves it out.
	fs.StringVar(&r.Handle.Pane, "pane", "", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	r.Harness = wire.Harness(*harness)
	if !wire.KnownHarness(r.Harness) {
		fmt.Fprintln(c.stderr, "agentbus register: --harness must be claude, codex, opencode or other")
		fs.Usage()
		return exitUsage
	}
	if r.Harness == wire.HarnessClaude {
		h := client.ClaudeHandle(c.env, getppid)
		if r.Handle.ClaudeSocket == "" {
			r.Handle.ClaudeSocket = h.ClaudeSocket
		}
		if r.Handle.ClaudeToken == "" {
			r.Handle.ClaudeToken = h.ClaudeToken
		}
		if r.Handle.PID == 0 {
			r.Handle.PID = claude.PID(r.Handle.ClaudeSocket, getppid)
		}
	}
	if r.Harness == wire.HarnessCodex && r.Handle.CodexThread == "" {
		r.Handle.CodexThread = getenv(c.env, "CODEX_THREAD_ID")
	}
	if r.Title == "" {
		r.Title = getenv(c.env, "AGENTBUS_TITLE")
	}
	if r.Title == "" {
		if wd, err := os.Getwd(); err == nil {
			r.Title = filepath.Base(wd)
		}
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		cfg, err := cl.Config(ctx)
		if err != nil {
			return err
		}
		// The session's ID is its identity: the first of the daemon's identity variables it has. A
		// Codex session's is its thread, since its commands can inherit another session's variables
		// (docs/api.md, Local API).
		r.ID = caller(cfg, c.env)
		if r.Harness == wire.HarnessCodex {
			r.ID = r.Handle.CodexThread
		}
		if r.ID == "" {
			return fmt.Errorf("no session identity: none of %s is set", strings.Join(cfg.IdentityVars, ", "))
		}
		s, err := cl.Register(ctx, r)
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(s)
		}
		fmt.Fprintf(c.stdout, "registered %s/%s\n", s.Host, s.Title)
		return nil
	})
}

// callTimeout bounds a command's requests to the daemon. Tests shorten it.
var callTimeout = endpoint.RequestTimeout

// call dials the daemon, runs f, and maps its error to an exit code.
func (c *cli) call(f func(context.Context, *client.Client) error) int {
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	var cl *client.Client
	hc, base, err := connect()
	if err == nil {
		cl = client.New(hc, base)
		err = f(ctx, cl)
	}
	return c.report(ctx, cl, err)
}

// report prints err as the command's refusal and returns its exit code; cl is nil when the daemon
// was never reached.
func (c *cli) report(ctx context.Context, cl *client.Client, err error) int {
	if err == nil {
		return exitOK
	}
	if errors.Is(err, local.ErrBlocked) {
		fmt.Fprintln(c.stderr, local.ErrBlocked.Error())
		return exitRefused
	}
	if errors.Is(err, client.ErrNotRunning) || errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintln(c.stderr, client.ErrNotRunning.Error())
		return exitNotRunning
	}
	var we *wire.Error
	if errors.As(err, &we) {
		if we.Code == wire.ErrProtocol {
			if m := protocolMismatch(daemonProtocol(ctx, cl)); m != "" {
				we = &wire.Error{Code: we.Code, Message: m}
			}
		}
		if c.json {
			enc := json.NewEncoder(c.stderr)
			enc.SetIndent("", "  ")
			_ = enc.Encode(we)
			return exitRefused
		}
		fmt.Fprintln(c.stderr, we.Message)
		if we.Code == wire.ErrAmbiguous {
			c.printCandidates(we)
		}
		return exitRefused
	}
	fmt.Fprintf(c.stderr, "agentbus: %v\n", err)
	return exitRefused
}

func (c *cli) identity(ctx context.Context, cl *client.Client) (wire.Identity, error) {
	cfg, err := cl.Config(ctx)
	if err != nil {
		return nil, err
	}
	return client.Identity(cfg.IdentityVars, c.env), nil
}

func (c *cli) printJSON(v any) error {
	enc := json.NewEncoder(c.stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// nonNil makes an empty list print as [] rather than null.
func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func newID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // crypto/rand.Read never fails on supported platforms.
	return hex.EncodeToString(b)
}

func getenv(env []string, key string) string {
	return client.Identity([]string{key}, env)[key]
}

// preview is a message's first line, cut to fit a terminal line.
func preview(text string) string {
	const max = 80
	line, _, more := strings.Cut(text, "\n")
	if utf8.RuneCountInString(line) > max {
		line, more = string([]rune(line)[:max]), true
	}
	if more {
		line += "…"
	}
	return line
}
