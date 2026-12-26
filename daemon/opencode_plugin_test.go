package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/instructions"
	"github.com/awojtas/agentbus/v3/internal/opencode"
	"github.com/awojtas/agentbus/v3/wire"
)

// pluginDriver loads the plugin in Node with a stand-in for OpenCode's client, and feeds it the
// events and shell.env calls the test writes. Its stand-in records each prompt.
const pluginDriver = `
import readline from "node:readline";
import plugin, { AgentbusPlugin } from "./agentbus.mjs";

let fail = false;
const out = (v) => process.stdout.write(JSON.stringify(v) + "\n");
const client = { session: {
  get: async ({ path }) => {
    if (path.id === "ses_unknown") throw new Error("no such session");
    return { data: { id: path.id, directory: "/work/proj", parentID: path.id === "ses_oldsub" ? "ses_1" : undefined } };
  },
  promptAsync: async (req) => {
    out({ prompt: req });
    return fail ? { error: { name: "BadRequest", data: { message: "nope" } } } : { data: undefined };
  },
} };
const hooks = await plugin.server({ client, directory: "/work/proj" });
if (plugin.server !== AgentbusPlugin) throw new Error("OpenCode before 1.3.4 would load another plugin");
// 1.19.6 calls setup too, with a context that has no sessions.
await plugin.setup({ options: {}, agent: {}, plugin: {} });
out({ ready: true });
for await (const line of readline.createInterface({ input: process.stdin })) {
  const cmd = JSON.parse(line);
  if (cmd.event) await hooks.event({ event: cmd.event });
  if (cmd.shell) {
    const o = { env: {} };
    await hooks["shell.env"]({ sessionID: cmd.shell, cwd: "/work/proj" }, o);
    out({ env: o.env });
  }
  if (cmd.system) {
    const o = cmd.system.output;
    await hooks["experimental.chat.system.transform"](cmd.system.input, o);
    out({ system: (o && o.system) ?? null });
  }
  if ("fail" in cmd) fail = cmd.fail;
  out({ ack: true });
}
process.exit(0);
`

type plugin struct {
	t   *testing.T
	in  io.WriteCloser
	out chan map[string]json.RawMessage
}

func startPlugin(t *testing.T, env ...string) *plugin {
	t.Helper()
	return runPlugin(t, pluginDriver, nil, env...)
}

// runPlugin runs driver, which loads the plugin, in Node with args.
func runPlugin(t *testing.T, driver string, args []string, env ...string) *plugin {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "agentbus.mjs"), opencode.Plugin, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "driver.mjs"), []byte(driver), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("node", append([]string{"driver.mjs"}, args...)...)
	cmd.Dir = dir
	// The plugin's log goes under XDG_DATA_HOME; the group and roles are OpenCode's to pass on.
	cmd.Env = append(os.Environ(), "XDG_DATA_HOME="+t.TempDir(), "AGENTBUS_GROUP=agentbus", "AGENTBUS_ROLES=engineer, sre,")
	cmd.Env = append(cmd.Env, env...)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		in.Close()
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			cmd.Process.Kill()
			<-done
		}
	})
	p := &plugin{t: t, in: in, out: make(chan map[string]json.RawMessage, 100)}
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			var m map[string]json.RawMessage
			if json.Unmarshal(sc.Bytes(), &m) == nil {
				p.out <- m
			}
		}
		close(p.out)
	}()
	// Starting Node and loading the plugin is slow on a busy Windows runner, so it gets its own
	// wait rather than eating into the first event's.
	select {
	case m, ok := <-p.out:
		if _, ready := m["ready"]; !ok || !ready {
			t.Fatalf("the plugin's driver didn't start: %v", m)
		}
	case <-time.After(time.Minute):
		t.Fatal("the plugin's driver didn't start in a minute")
	}
	return p
}

// do sends the driver one command and returns what it printed before acknowledging it.
func (p *plugin) do(cmd any) []map[string]json.RawMessage {
	p.t.Helper()
	b, _ := json.Marshal(cmd)
	if _, err := p.in.Write(append(b, '\n')); err != nil {
		p.t.Fatal(err)
	}
	var got []map[string]json.RawMessage
	for {
		select {
		case m, ok := <-p.out:
			if !ok {
				p.t.Fatal("the plugin's driver exited")
			}
			if _, ack := m["ack"]; ack {
				return got
			}
			got = append(got, m)
		case <-time.After(10 * time.Second):
			p.t.Fatal("the plugin's driver didn't answer")
		}
	}
}

// prompt waits for the stand-in client to be prompted, and returns the session and text.
func (p *plugin) prompt() (string, string) {
	p.t.Helper()
	select {
	case m := <-p.out:
		var req struct {
			Path struct{ ID string }
			Body struct{ Parts []struct{ Type, Text string } }
		}
		if json.Unmarshal(m["prompt"], &req) != nil || len(req.Body.Parts) != 1 || req.Body.Parts[0].Type != "text" {
			p.t.Fatalf("not a prompt: %s", m["prompt"])
		}
		return req.Path.ID, req.Body.Parts[0].Text
	case <-time.After(10 * time.Second):
		p.t.Fatal("the plugin prompted no session")
	}
	return "", ""
}

func event(typ string, props map[string]any) map[string]any {
	return map[string]any{"event": map[string]any{"type": typ, "properties": props}}
}

// The plugin, as OpenCode runs it, registers its sessions and hands them their messages, through
// the daemon's socket on Unix and its loopback endpoint on Windows.
func TestOpenCodePlugin(t *testing.T) {
	h := start(t)
	p := startPlugin(t)
	p.do(event("session.created", map[string]any{"info": map[string]any{"id": "ses_1", "directory": "/work/proj"}}))
	// A subagent's session isn't registered; its commands speak for its parent.
	p.do(event("session.created", map[string]any{"info": map[string]any{"id": "ses_2", "parentID": "ses_1", "directory": "/work/proj"}}))
	deadline := time.Now().Add(10 * time.Second)
	for !h.listed(t, "proj") {
		if time.Now().After(deadline) {
			t.Fatal("the plugin's session never reached the broker")
		}
		time.Sleep(20 * time.Millisecond)
	}
	sessions, err := h.store.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if i := slices.IndexFunc(sessions, func(s wire.Session) bool { return s.Title == "proj" }); sessions[i].Group != "agentbus" ||
		!slices.Equal(sessions[i].Roles, []string{"engineer", "sre"}) {
		t.Errorf("registered %+v, want group agentbus and roles engineer, sre", sessions[i])
	}
	for _, id := range []string{"ses_1", "ses_2"} {
		got := p.do(map[string]any{"shell": id})
		if len(got) != 1 || !strings.Contains(string(got[0]["env"]), `"OPENCODE_SESSION_ID":"ses_1"`) {
			t.Fatalf("shell.env for %s = %v", id, got)
		}
	}
	if h.status(t, "ses_2") != "" {
		t.Error("registered a subagent's session")
	}

	m, err := h.send("m1", "proj", "hello")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}
	sid, text := p.prompt()
	if sid != "ses_1" || !strings.Contains(text, "· reply: agentbus reply "+m.Thread) || !strings.HasSuffix(text, "\nhello") {
		t.Fatalf("prompted %s with %q", sid, text)
	}

	// The prompt starts a turn; once it ends, OpenCode reports the session idle again.
	p.do(event("session.status", map[string]any{"sessionID": "ses_1", "status": map[string]any{"type": "busy"}}))
	p.do(event("session.idle", map[string]any{"sessionID": "ses_1"}))
	p.do(map[string]any{"fail": true})
	m, err = h.send("m2", "proj", "again")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != wire.StateFailed || !strings.Contains(m.Reason, "nope") {
		t.Fatalf("state = %s (%s), want failed with OpenCode's error", m.State, m.Reason)
	}
	p.prompt()

	p.do(event("session.deleted", map[string]any{"info": map[string]any{"id": "ses_1"}}))
	deadline = time.Now().Add(10 * time.Second)
	for h.listed(t, "proj") {
		if time.Now().After(deadline) {
			t.Fatal("a deleted session is still listed")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Version 1 may call the entry point for version 2 as well, which must leave it alone.
func TestOpenCodePluginInVersion1Only(t *testing.T) {
	h := start(t)
	data := t.TempDir()
	p := startPlugin(t, "XDG_DATA_HOME="+data)
	p.do(event("session.created", map[string]any{"info": map[string]any{"id": "ses_1", "directory": "/work/proj"}}))
	h.waitListed(t, "proj")
	log, err := os.ReadFile(filepath.Join(data, "opencode", "log", "agentbus-plugin.log"))
	if err != nil || !strings.Contains(string(log), "loaded in OpenCode 1") || strings.Contains(string(log), "OpenCode 2") {
		t.Errorf("log = %s, %v; want it loaded in OpenCode 1 alone", log, err)
	}
}

// A launcher that sets AGENTBUS_TITLE where OpenCode starts names its session; the folder's name
// is the default.
func TestOpenCodePluginTitle(t *testing.T) {
	h := start(t)
	p := startPlugin(t, "AGENTBUS_TITLE=reviewer-1")
	p.do(event("session.created", map[string]any{"info": map[string]any{"id": "ses_1", "directory": "/work/proj"}}))
	deadline := time.Now().Add(10 * time.Second)
	for !h.listed(t, "reviewer-1") {
		if time.Now().After(deadline) {
			t.Fatal("the plugin's session was never listed under AGENTBUS_TITLE")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The plugin puts instructions.Agent in a session's system prompt, once, and never throws.
func TestOpenCodePluginInstructions(t *testing.T) {
	start(t)
	p := startPlugin(t)
	p.do(event("session.created", map[string]any{"info": map[string]any{"id": "ses_1", "directory": "/work/proj"}}))
	p.do(event("session.created", map[string]any{"info": map[string]any{"id": "ses_sub", "parentID": "ses_1", "directory": "/work/proj"}}))

	const base = "You are a coding agent."
	// A host's copy may come from another agentbus release, so only its opening is the same.
	placed := base + "\nInstructions from: AGENTS.md\n" + instructions.Agent[:strings.Index(instructions.Agent, "`agentbus send")] + "older wording"
	session := func(id string) map[string]any { return map[string]any{"sessionID": id, "model": map[string]any{}} }
	for _, tc := range []struct {
		name   string
		input  any
		system []string
		want   []string
	}{
		{"a session", session("ses_1"), []string{base}, []string{base, instructions.Agent}},
		{"a session resumed from before the plugin loaded", session("ses_old"), []string{base}, []string{base, instructions.Agent}},
		{"a session OpenCode can't look up", session("ses_unknown"), []string{base}, []string{base, instructions.Agent}},
		{"a host that placed the text itself", session("ses_1"), []string{placed}, []string{placed}},
		{"text that only mentions agentbus", session("ses_1"), []string{"Run `agentbus send`."}, []string{"Run `agentbus send`.", instructions.Agent}},
		{"a subagent", session("ses_sub"), []string{base}, []string{base}},
		{"a subagent from before the plugin loaded", session("ses_oldsub"), []string{base}, []string{base}},
		{"no session ID", map[string]any{"model": map[string]any{}}, []string{base}, []string{base}},
		{"no input", nil, []string{base}, []string{base}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := p.do(map[string]any{"system": map[string]any{"input": tc.input, "output": map[string]any{"system": tc.system}}})
			var system []string
			if len(got) != 1 || json.Unmarshal(got[0]["system"], &system) != nil || !slices.Equal(system, tc.want) {
				t.Errorf("system = %q, want %q", system, tc.want)
			}
		})
	}

	// An OpenCode that changes this experimental hook's shape gets no error.
	for _, output := range []any{nil, map[string]any{}, map[string]any{"system": "text"}, map[string]any{"system": []any{nil}}} {
		p.do(map[string]any{"system": map[string]any{"input": session("ses_1"), "output": output}})
	}
}
