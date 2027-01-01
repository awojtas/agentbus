package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/awojtas/agentbus/v3/internal/claude"
	"github.com/awojtas/agentbus/v3/internal/mcp"
)

const mcpInstructions = "These tools message the other agent sessions, on this or another of the owner's workstations. " +
	"list shows the sessions you can message; send starts a thread with one by its title (host/title when a title " +
	"is on more than one host) or, when you don't know a title, by its role and group. A reply reaches this session " +
	"as a new message once your turn ends, so don't wait or poll inbox for it: carry on with your work, or end your " +
	"turn. A queued message arrives once its recipient can take it, so don't send it again; if it stops being true first, " +
	"withdraw takes it back. " +
	"If a message you sent fails after send returned, or is still queued half an hour later, an agentbus notice " +
	"arrives the same way, saying why. " +
	"Answer a message with reply and its thread. A send or reply that fails saying nothing was sent can be sent " +
	"again in a few minutes. thread shows a thread's messages in full; threads lists threads."

// runCommand is run. A tool calling run directly would make commands, which holds mcp, depend on
// itself.
var runCommand func(args, env []string, stdin io.Reader, stdout, stderr io.Writer) int

func init() { runCommand = run }

// mcp serves list, send, reply, withdraw, inbox, thread and threads as MCP tools over standard input and output, for an agent
// that can't run the CLI. Each tool runs the CLI's own command and answers with what it prints.
func (c *cli) mcp(args []string) int {
	fs := c.flags("mcp", "")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	str := func(desc string) map[string]string { return map[string]string{"type": "string", "description": desc} }
	object := func(props map[string]any, required ...string) map[string]any {
		s := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
		if len(required) > 0 {
			s["required"] = required
		}
		return s
	}
	text := str("The message")
	s := &mcp.Server{Name: "agentbus", Version: version, Instructions: mcpInstructions, Tools: []mcp.Tool{{
		Name: "list",
		Description: "The sessions you can message: host/title, harness, status, group and roles, with you marked (you). " +
			"A status with \"waiting on a person\" is a session stopped until a person answers it, which can take days: a message " +
			"to it waits until they answer and its turn ends. A status ending in \"not heard from since\" is a session whose workstation has stopped reporting: a message to it waits " +
			"until it's back. A status with \"muted\" is a session a person has muted: it can't send, and a message to it is refused. " +
			"Sessions that have ended are left out unless all is true.",
		InputSchema: object(map[string]any{
			"all":   map[string]string{"type": "boolean", "description": "Include sessions that have ended"},
			"role":  str("Only the sessions that have this role, such as ci-engineer"),
			"group": str("Only the sessions in this group"),
		}),
		Call: tool(c, func(a struct {
			All         bool
			Role, Group string
		}) ([]string, string, error) {
			argv := []string{"list"}
			if a.All {
				argv = append(argv, "--all")
			}
			if a.Role != "" {
				argv = append(argv, "--role", a.Role)
			}
			if a.Group != "" {
				argv = append(argv, "--group", a.Group)
			}
			return argv, "", nil
		}),
	}, {
		Name: "send",
		Description: "Start a thread with another session: give to (its title, or host/title), or role and optionally group " +
			"to send to the session that has that role.",
		InputSchema: object(map[string]any{
			"to":    str("The session's title, or host/title when the title is on more than one host"),
			"role":  str("Instead of to: send to the session that has this role"),
			"group": str("With role: only a session in this group"),
			"text":  text,
		}, "text"),
		Call: tool(c, func(a struct{ To, Role, Group, Text string }) ([]string, string, error) {
			switch {
			case a.To != "" && a.Role != "":
				return nil, "", errors.New("give to or role, not both")
			case a.Group != "" && a.Role == "":
				return nil, "", errors.New("group narrows role; give role too")
			case a.Role != "":
				return []string{"send", "--role", a.Role, "--group", a.Group, "--", "-"}, a.Text, nil
			case a.To == "":
				return nil, "", errors.New("to or role is required")
			}
			return []string{"send", "--", a.To, "-"}, a.Text, nil
		}),
	}, {
		Name:        "reply",
		Description: "Reply on a thread, to its other participant.",
		InputSchema: object(map[string]any{"thread": str("The thread's ID, as a message or inbox shows it"), "text": text}, "thread", "text"),
		Call: tool(c, func(a struct{ Thread, Text string }) ([]string, string, error) {
			if a.Thread == "" {
				return nil, "", errors.New("thread is required")
			}
			return []string{"reply", "--", a.Thread, "-"}, a.Text, nil
		}),
	}, {
		Name: "withdraw",
		Description: "Take back a message you sent that is still queued, as when it is no longer true. A message already delivered, or " +
			"being delivered, is refused as too late; one whose recipient's workstation doesn't answer is an error saying the request stands.",
		InputSchema: object(map[string]any{"message": str("The message's ID, as send answered it, or inbox or thread shows it")}, "message"),
		Call: tool(c, func(a struct{ Message string }) ([]string, string, error) {
			if a.Message == "" {
				return nil, "", errors.New("message is required")
			}
			return []string{"withdraw", "--", a.Message}, "", nil
		}),
	}, {
		Name:        "inbox",
		Description: "This session's recent messages, newest first, and their states.",
		InputSchema: object(map[string]any{
			"limit": map[string]any{"type": "integer", "minimum": 0, "description": "Most messages to show (0: the broker's default)"},
		}),
		Call: tool(c, func(a struct{ Limit int }) ([]string, string, error) {
			return []string{"inbox", "--limit", strconv.Itoa(a.Limit)}, "", nil
		}),
	}, {
		Name: "thread",
		Description: "One thread's messages in full, oldest first, with their states and why any failed. Its first line marks a session " +
			"a person has muted (muted), and ends with muted when they muted the thread.",
		InputSchema: object(map[string]any{
			"thread": str("The thread's ID, as a message, inbox or threads shows it"),
			"limit":  map[string]any{"type": "integer", "minimum": 0, "description": "Only the newest this many messages (0: all, up to the broker's most)"},
		}, "thread"),
		Call: tool(c, func(a struct {
			Thread string
			Limit  int
		}) ([]string, string, error) {
			if a.Thread == "" {
				return nil, "", errors.New("thread is required")
			}
			return []string{"thread", "--limit", strconv.Itoa(a.Limit), "--", a.Thread}, "", nil
		}),
	}, {
		Name: "threads",
		Description: "The threads between sessions, newest activity first: ID, time, the two sessions, each marked (muted) " +
			"when a person has muted it, message count, muted when they muted the thread, and the newest message's sender and first line.",
		InputSchema: object(map[string]any{
			"session": str("Only the threads this session (title, host/title or ID) is in"),
			"limit":   map[string]any{"type": "integer", "minimum": 0, "description": "Most threads to show (0: the broker's default)"},
			"before":  str("For the next page: the --before value on the last answer's more: line"),
		}),
		Call: tool(c, func(a struct {
			Session, Before string
			Limit           int
		}) ([]string, string, error) {
			return []string{"threads", "--session", a.Session, "--limit", strconv.Itoa(a.Limit), "--before", a.Before}, "", nil
		}),
	}}}
	if err := s.Serve(context.Background(), c.stdin, c.stdout); err != nil {
		fmt.Fprintf(c.stderr, "agentbus mcp: %v\n", err)
		return exitRefused
	}
	return exitOK
}

// tool makes a tool's Call from argv, which turns its arguments into the CLI command to run and the
// text to give it on standard input. Text goes by standard input so that any text, even "-", is text.
func tool[A any](c *cli, argv func(A) ([]string, string, error)) func(context.Context, json.RawMessage, json.RawMessage) mcp.Result {
	return func(_ context.Context, raw, meta json.RawMessage) mcp.Result {
		var a A
		if len(raw) > 0 {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&a); err != nil {
				return mcp.Result{Text: err.Error(), IsError: true}
			}
		}
		args, stdin, err := argv(a)
		if err != nil {
			return mcp.Result{Text: err.Error(), IsError: true}
		}
		env, err := callerEnv(c.env, meta)
		if err != nil {
			return mcp.Result{Text: err.Error(), IsError: true}
		}
		var out, errb strings.Builder
		code := runCommand(args, env, strings.NewReader(stdin), &out, &errb)
		if code == exitOK {
			return mcp.Result{Text: out.String()}
		}
		msg := strings.TrimRight(errb.String(), "\n")
		if code == exitUsage {
			// What follows the first line is the CLI's usage, whose flags a tool's caller can't give.
			msg, _, _ = strings.Cut(msg, "\n")
		}
		return mcp.Result{Text: msg, IsError: true}
	}
}

// callerEnv is the environment that identifies the session making a call. Codex starts an MCP
// server with almost none of its environment and may share it between threads, but names the
// calling thread in each call's _meta. OpenCode names neither, and one OpenCode process runs many
// sessions, so a call from it is refused rather than sent as whichever session the environment
// it inherited names. Claude Code keeps one server across /clear and /resume, so its session is
// read again on each call.
func callerEnv(env []string, meta json.RawMessage) ([]string, error) {
	var m struct {
		Codex struct {
			ThreadID string `json:"thread_id"`
		} `json:"x-codex-turn-metadata"`
	}
	_ = json.Unmarshal(meta, &m)
	if t := m.Codex.ThreadID; t != "" {
		return setenv(env, "CODEX_THREAD_ID", t), nil
	}
	if getenv(env, "OPENCODE") != "" && getenv(env, "OPENCODE_SESSION_ID") == "" {
		return nil, errors.New("OpenCode doesn't tell an MCP server which session is calling; run the agentbus CLI instead")
	}
	if id := claudeSession(env); id != "" {
		return setenv(env, "CLAUDE_CODE_SESSION_ID", id), nil
	}
	return env, nil
}

// claudeSession is the session the Claude Code process behind env holds now, from its own record,
// sessions/<pid>.json in its configuration directory, or "" when that can't be read. The record
// names the session after a /clear or /resume; the environment keeps the one the server started in.
// A record for another messaging socket belongs to a process that reused the PID.
func claudeSession(env []string) string {
	sock := getenv(env, "CLAUDE_CODE_MESSAGING_SOCKET")
	if sock == "" {
		return ""
	}
	dir := getenv(env, "CLAUDE_CONFIG_DIR")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		dir = filepath.Join(home, ".claude")
	}
	f, err := os.Open(filepath.Join(dir, "sessions", strconv.Itoa(claude.PID(sock, getppid))+".json"))
	if err != nil {
		return ""
	}
	defer f.Close()
	var rec struct {
		SessionID string `json:"sessionId"`
		Socket    string `json:"messagingSocketPath"`
	}
	if json.NewDecoder(io.LimitReader(f, 64<<10)).Decode(&rec) != nil || rec.Socket != sock {
		return ""
	}
	return rec.SessionID
}

// setenv is env with key set to val.
func setenv(env []string, key, val string) []string {
	out := make([]string, 0, len(env)+1)
	for _, kv := range env {
		if !strings.HasPrefix(kv, key+"=") {
			out = append(out, kv)
		}
	}
	return append(out, key+"="+val)
}
