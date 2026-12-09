// Command agentbus lists, messages and replies to agent sessions through this host's daemon. Its
// commands and exit codes are in docs/api.md.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/awojtas/agentbus/client"
	"github.com/awojtas/agentbus/local"
	"github.com/awojtas/agentbus/report"
	"github.com/awojtas/agentbus/wire"
)

const (
	exitOK = iota
	exitRefused
	exitUsage
	exitNotRunning
)

// requestTimeout leaves room past the daemon's own wait on a send.
const requestTimeout = wire.SendWait + 15*time.Second

// getppid is replaced in tests.
var getppid = os.Getppid

const usage = `usage: agentbus <command> [flags]

Commands:
  list                     every session: host/title, harness, status
  send <to> <text|->       start a thread; - reads standard input
  reply <thread> <text|->  reply on a thread
  inbox [--limit N]        this session's recent messages and their states
  register --harness H     register this session (hooks run it)
  report <text|->          report a turn to this session's parent (hooks run it)
  children                 this session's children and their latest reports

Every command takes --json. Run agentbus <command> -h for its flags.
`

func main() {
	os.Exit(run(os.Args[1:], os.Environ(), os.Stdin, os.Stdout, os.Stderr))
}

type cli struct {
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
	case "list":
		return c.list(rest)
	case "send":
		return c.send(rest, false)
	case "reply":
		return c.send(rest, true)
	case "inbox":
		return c.inbox(rest)
	case "register":
		return c.register(rest)
	case "report":
		return c.report(rest)
	case "children":
		return c.children(rest)
	}
	fmt.Fprintf(stderr, "agentbus: unknown command %q\n\n%s", cmd, usage)
	return exitUsage
}

// flags makes a command's FlagSet with the shared --json flag.
func (c *cli) flags(name, synopsis string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(c.stderr)
	fs.BoolVar(&c.json, "json", false, "print the answer as JSON")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: agentbus %s %s\n", name, synopsis)
		fs.PrintDefaults()
	}
	return fs
}

// parse parses flags wherever they fall among the positional arguments, so `send bob hi --json`
// works, and checks the positional count. It returns -1 when the caller should go on.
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
	if len(pos) != positional {
		fmt.Fprintf(c.stderr, "agentbus %s: want %d argument(s), got %d\n", fs.Name(), positional, len(pos))
		fs.Usage()
		return nil, exitUsage
	}
	return pos, -1
}

func (c *cli) list(args []string) int {
	fs := c.flags("list", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		sessions, err := cl.Sessions(ctx)
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(nonNil(sessions))
		}
		if len(sessions) == 0 {
			fmt.Fprintln(c.stdout, "(No sessions)")
			return nil
		}
		tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, s := range sessions {
			fmt.Fprintf(tw, "%s/%s\t%s\t%s\n", s.Host, s.Title, s.Harness, s.Status)
		}
		return tw.Flush()
	})
}

func (c *cli) send(args []string, reply bool) int {
	name, synopsis := "send", "<to> <text|->"
	if reply {
		name, synopsis = "reply", "<thread> <text|->"
	}
	fs := c.flags(name, synopsis)
	pos, code := c.parse(fs, args, 2)
	if code >= 0 {
		return code
	}
	// One byte past the limit, so an over-long message is refused as too large rather than cut.
	text, code := c.text(name, pos[1], wire.MaxText+1)
	if code >= 0 {
		return code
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
		if reply {
			req.Thread = pos[0]
		} else {
			req.To = pos[0]
		}
		m, err := cl.Send(ctx, req)
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(m)
		}
		line := fmt.Sprintf("sent %s · thread %s · %s", m.ID, m.Thread, m.State)
		if m.Reason != "" {
			line += " · " + m.Reason
		}
		fmt.Fprintln(c.stdout, line)
		return nil
	})
}

// text is arg, or up to limit bytes of standard input when arg is "-".
func (c *cli) text(name, arg string, limit int64) (string, int) {
	if arg != "-" {
		return arg, -1
	}
	b, err := io.ReadAll(io.LimitReader(c.stdin, limit))
	if err != nil {
		fmt.Fprintf(c.stderr, "agentbus %s: read standard input: %v\n", name, err)
		return "", exitRefused
	}
	// A trailing newline is how a shell or heredoc ends the text, not part of it.
	return strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r"), -1
}

func (c *cli) inbox(args []string) int {
	fs := c.flags("inbox", "[--limit N]")
	limit := fs.Int("limit", 0, "most messages to show (0: the daemon's default)")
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
			state := string(m.State)
			if m.Kind != wire.KindMessage && m.Kind != "" {
				state = string(m.Kind) + " " + state
			}
			fmt.Fprintf(tw, "%s\t%s\t%s/%s → %s/%s\t%s\t%s\n", m.Thread, m.Sent.Local().Format("2006-01-02 15:04"),
				m.FromHost, m.FromTitle, m.ToHost, m.ToTitle, state, preview(m.Text))
		}
		return tw.Flush()
	})
}

func (c *cli) register(args []string) int {
	fs := c.flags("register", "--harness H [--title T] [--group G] [--parent P] [handle flags]")
	var r wire.Registration
	harness := fs.String("harness", "", "claude, codex, opencode or other (required)")
	fs.StringVar(&r.Title, "title", "", "the session's title (default: the folder's name)")
	fs.StringVar(&r.Group, "group", "", "the session's group")
	fs.StringVar(&r.ParentID, "parent", "", "the parent session's ID")
	fs.StringVar(&r.Handle.ClaudeSocket, "claude-socket", "", "Claude Code's messaging socket (default for claude: $CLAUDE_CODE_MESSAGING_SOCKET)")
	fs.StringVar(&r.Handle.ClaudeToken, "claude-token", "", "Claude Code's messaging token (default for claude: $CLAUDE_CODE_MESSAGING_TOKEN)")
	fs.IntVar(&r.Handle.PID, "pid", 0, "the session's process ID (default for claude: this command's parent)")
	fs.StringVar(&r.Handle.CodexThread, "codex-thread", "", "Codex's thread ID (default for codex: $CODEX_THREAD_ID)")
	fs.StringVar(&r.Handle.CodexRollout, "codex-rollout", "", "Codex's rollout file for the thread")
	fs.StringVar(&r.Handle.OpenCodeSession, "opencode-session", "", "OpenCode's session ID")
	fs.StringVar(&r.Handle.Pane, "pane", "", "the terminal pane that holds the session")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	r.Harness = wire.Harness(*harness)
	switch r.Harness {
	case wire.HarnessClaude, wire.HarnessCodex, wire.HarnessOpenCode, wire.HarnessOther:
	default:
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
			r.Handle.PID = client.ClaudePID(r.Handle.ClaudeSocket, getppid)
		}
	}
	if r.Harness == wire.HarnessCodex && r.Handle.CodexThread == "" {
		r.Handle.CodexThread = getenv(c.env, "CODEX_THREAD_ID")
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
		id := client.Identity(cfg.IdentityVars, c.env)
		for _, v := range cfg.IdentityVars {
			if id[v] != "" {
				r.ID = id[v]
				break
			}
		}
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

// report reads text as a turn's last message, as report.Of does, and sends it to the caller's
// parent without waiting for its delivery: a hook that runs it can't wait on the parent.
func (c *cli) report(args []string) int {
	fs := c.flags("report", "<text|->")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	// A report keeps a long turn's end, so it reads past what a message may hold.
	text, code := c.text("report", pos[0], 4*wire.MaxText)
	if code >= 0 {
		return code
	}
	rep, ok := report.Of(text)
	if !ok {
		fmt.Fprintln(c.stderr, "agentbus report: text is empty")
		return exitUsage
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		from, err := c.identity(ctx, cl)
		if err != nil {
			return err
		}
		m, err := cl.Queue(ctx, wire.SendRequest{ID: newID(), From: from, Kind: rep.Kind, Urgent: rep.Urgent, Text: rep.Text})
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(m)
		}
		fmt.Fprintf(c.stdout, "reported %s to %s/%s · thread %s · %s\n", m.Kind, m.ToHost, m.ToTitle, m.Thread, m.State)
		return nil
	})
}

func (c *cli) children(args []string) int {
	fs := c.flags("children", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		from, err := c.identity(ctx, cl)
		if err != nil {
			return err
		}
		kids, err := cl.Children(ctx, wire.ChildrenRequest{From: from})
		if err != nil {
			return err
		}
		if c.json {
			return c.printJSON(nonNil(kids))
		}
		if len(kids) == 0 {
			fmt.Fprintln(c.stdout, "(No children)")
			return nil
		}
		for _, k := range kids {
			fmt.Fprintf(c.stdout, "%s/%s  %s  %s\n", k.Session.Host, k.Session.Title, k.Session.Harness, k.Session.Status)
			if m := k.LastCompletion; m != nil {
				fmt.Fprintf(c.stdout, "  done %s: %s\n", m.Sent.Local().Format("2006-01-02 15:04"), preview(m.Text))
			}
			if m := k.LatestProgress; m != nil {
				fmt.Fprintf(c.stdout, "  progress %s: %s\n", m.Sent.Local().Format("2006-01-02 15:04"), preview(m.Text))
			}
		}
		return nil
	})
}

// call dials the daemon, runs f, and maps its error to an exit code.
func (c *cli) call(f func(context.Context, *client.Client) error) int {
	hc, base, err := connect()
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
		defer cancel()
		err = f(ctx, client.New(hc, base))
	}
	if err == nil {
		return exitOK
	}
	if errors.Is(err, local.ErrBlocked) {
		fmt.Fprintln(c.stderr, local.ErrBlocked.Error())
		return exitRefused
	}
	if errors.Is(err, client.ErrNotRunning) || errors.Is(err, local.ErrNotRunning) || errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintln(c.stderr, client.ErrNotRunning.Error())
		return exitNotRunning
	}
	var we *wire.Error
	if errors.As(err, &we) {
		if c.json {
			enc := json.NewEncoder(c.stderr)
			enc.SetIndent("", "  ")
			_ = enc.Encode(we)
			return exitRefused
		}
		fmt.Fprintln(c.stderr, we.Message)
		if we.Code == wire.ErrAmbiguous {
			for _, s := range we.Candidates {
				fmt.Fprintf(c.stderr, "  %s/%s\n", s.Host, s.Title)
			}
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
