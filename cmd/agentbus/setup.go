package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/awojtas/agentbus/v2/client"
	"github.com/awojtas/agentbus/v2/instructions"
	"github.com/awojtas/agentbus/v2/internal/setup"
	"github.com/awojtas/agentbus/v2/internal/standalone"
)

// maxHookInput bounds what a hook reads from its harness: a few paths and IDs.
const maxHookInput = 64 << 10

// setupCmd installs, or with --undo removes, what each harness on this workstation needs.
func (c *cli) setupCmd(args []string) int {
	fs := c.flags("setup", "[--undo]")
	undo := fs.Bool("undo", false, "remove what setup installed")
	if _, code := c.parse(fs, args, 0); code >= 0 {
		return code
	}
	do := setup.Install
	if *undo {
		do = setup.Undo
	}
	steps, err := do()
	if c.json {
		if perr := c.printJSON(nonNil(steps)); perr != nil {
			return c.refuse("setup", perr)
		}
	} else {
		c.printSteps(steps, *undo)
	}
	if err != nil {
		return c.refuse("setup", err)
	}
	return exitOK
}

func (c *cli) printSteps(steps []setup.Step, undo bool) {
	if len(steps) == 0 {
		fmt.Fprintln(c.stdout, "Found no Claude Code, Codex or OpenCode on this workstation.")
		return
	}
	codexHooks := false
	for _, s := range steps {
		line := fmt.Sprintf("%s %s: %s", s.Harness, s.Item, s.Result)
		if s.Detail != "" {
			line += ", " + s.Detail
		}
		if s.Path != "" {
			line += " (" + s.Path + ")"
		}
		fmt.Fprintln(c.stdout, line)
		codexHooks = codexHooks || (s.Harness == "Codex" && s.Item == "hooks" && s.Result == setup.Added)
	}
	if undo {
		fmt.Fprintln(c.stdout, "\nSessions running now keep what they loaded until they restart.")
		return
	}
	fmt.Fprintln(c.stdout, "\nSessions started from now on register themselves; restart the ones running now.")
	if codexHooks {
		fmt.Fprintln(c.stdout, `Codex asks you to review the new hooks when it next starts: choose "Trust all and continue".`)
	}
	if _, err := standalone.LoadDaemon(); errors.Is(err, standalone.ErrNotJoined) {
		fmt.Fprintln(c.stdout, "This workstation hasn't joined a broker: run `agentbus daemon join <token>`, then `agentbus daemon install`.")
	}
}

// hookInput is what Claude Code and Codex pass a hook on standard input.
type hookInput struct {
	Event   string `json:"hook_event_name"`
	Session string `json:"session_id"`
	Rollout string `json:"transcript_path"`
	Cwd     string `json:"cwd"`
}

// hook is what setup installs as Claude Code's and Codex's hooks. At a session's start it
// registers the session and hands its agent the instructions, which the harness adds to the
// agent's context; at a Codex session's end it unregisters it. It exits 0 whatever happens, so a
// session's start never waits on agentbus, and says on standard error what went wrong.
func (c *cli) hook(args []string) int {
	fs := c.flags("hook", "claude|codex")
	pos, code := c.parse(fs, args, 1)
	if code >= 0 {
		return code
	}
	harness := pos[0]
	if harness != "claude" && harness != "codex" {
		return c.usage(fs, fmt.Sprintf("unknown harness %q", harness))
	}
	var in hookInput
	b, err := io.ReadAll(io.LimitReader(c.stdin, maxHookInput))
	if err == nil {
		err = json.Unmarshal(b, &in)
	}
	if err != nil {
		fmt.Fprintf(c.stderr, "agentbus hook: read the hook's input: %v\n", err)
		return exitOK
	}
	switch in.Event {
	case "SessionStart":
		c.hookStart(harness, in)
		fmt.Fprintln(c.stdout, instructions.Agent)
	case "SessionEnd":
		if harness == "codex" && in.Session != "" {
			c.call(func(ctx context.Context, cl *client.Client) error { return cl.Unregister(ctx, in.Session) })
		}
	}
	return exitOK
}

func (c *cli) hookStart(harness string, in hookInput) {
	reg := []string{"--harness", harness}
	if in.Cwd != "" {
		reg = append(reg, "--title", filepath.Base(in.Cwd))
	}
	switch harness {
	case "claude":
		// The hook runs as Claude Code's child, so this is the session's own environment.
		if g := getenv(c.env, "AGENTBUS_GROUP"); g != "" {
			reg = append(reg, "--group", g)
		}
		for _, r := range strings.Split(getenv(c.env, "AGENTBUS_ROLES"), ",") {
			if r = strings.TrimSpace(r); r != "" {
				reg = append(reg, "--role", r)
			}
		}
	case "codex":
		// The hook runs in Codex's shared app-server, whose environment is whichever session
		// started it, so the thread comes from the input and the group and roles from nowhere.
		if in.Session == "" {
			fmt.Fprintln(c.stderr, "agentbus hook: Codex passed no session_id, so the session isn't registered")
			return
		}
		reg = append(reg, "--codex-thread", in.Session, "--codex-rollout", in.Rollout)
	}
	c.register(reg)
}
