package main

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/awojtas/agentbus/v2/client"
	"github.com/awojtas/agentbus/v2/wire"
)

// A person's commands: read the threads between agents, post into one, and mute a thread or a
// session. The daemon refuses a post or a mute run from inside an agent session.

func (c *cli) threads(args []string) int {
	fs := c.flags("threads", "[--session S] [--limit N] [--before C]")
	session := fs.String("session", "", "only the threads this session (title, host/title or ID) is in")
	limit := fs.Int("limit", 0, "most threads to show (0: the broker's default)")
	before := fs.String("before", "", "the page after the one that printed this cursor")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	if *limit < 0 {
		return c.usage(fs, "--limit can't be negative")
	}
	return c.call(func(ctx context.Context, cl *client.Client) error {
		page, err := cl.Threads(ctx, *session, *before, *limit)
		if err != nil {
			return err
		}
		if c.json {
			page.Threads = nonNil(page.Threads)
			return c.printJSON(page)
		}
		if len(page.Threads) == 0 {
			fmt.Fprintln(c.stdout, "(No threads)")
			return nil
		}
		tw := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		for _, th := range page.Threads {
			muted := ""
			if th.Muted {
				muted = "muted"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s ↔ %s\t%d\t%s\t%s: %s\n", th.ID, th.Last.Sent.Local().Format("2006-01-02 15:04"),
				party(th.A), party(th.B), th.Messages, muted, from(th.Last, false), preview(th.Last.Text))
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if page.Next != "" {
			more := "agentbus threads"
			if *session != "" {
				more += " --session " + *session
			}
			if *limit > 0 {
				more += " --limit " + strconv.Itoa(*limit)
			}
			fmt.Fprintf(c.stdout, "more: %s --before %s\n", more, page.Next)
		}
		return nil
	})
}

func (c *cli) thread(args []string) int {
	fs := c.flags("thread", "<thread> [--limit N]")
	limit := fs.Int("limit", 0, "show only the newest N messages (0: all, up to the broker's most)")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	if *limit < 0 {
		return c.usage(fs, "--limit can't be negative")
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
		head := fmt.Sprintf("thread %s · %s ↔ %s · %d messages", v.Thread.ID, party(v.Thread.A), party(v.Thread.B), v.Thread.Messages)
		if v.Thread.Muted {
			head += " · muted"
		}
		fmt.Fprintln(c.stdout, head)
		for _, m := range v.Messages {
			state := string(m.State)
			if m.Reason != "" {
				state += ": " + m.Reason
			}
			fmt.Fprintf(c.stdout, "\n%s  %s → %s/%s  %s\n", m.Sent.Local().Format("2006-01-02 15:04"), from(m, true),
				m.ToHost, m.ToTitle, state)
			for _, line := range strings.Split(m.Text, "\n") {
				fmt.Fprintln(c.stdout, "  "+line)
			}
		}
		return nil
	})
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
		msgs, err := cl.Post(ctx, pos[0], wire.PersonPostRequest{ID: newID(), From: from, To: *to, Text: text})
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

func party(p wire.Party) string {
	return p.Host + "/" + p.Title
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
