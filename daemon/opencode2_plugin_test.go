package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/instructions"
	"github.com/awojtas/agentbus/v3/wire"
)

// plugin2Driver loads the plugin in Node as OpenCode 2 does, with a stand-in for the context it gives
// a plugin. The stand-in keeps the sessions the test sets, takes a prompt's ID once, as OpenCode does,
// and has one event stream for each setup.
const plugin2Driver = `
import readline from "node:readline";
import plugin from "./agentbus.mjs";

const out = (v) => process.stdout.write(JSON.stringify(v) + "\n");
const sessions = new Map(), taken = new Map(), stored = new Map(JSON.parse(process.env.STORED || "[]"));
let streams = [], hooks = {}, fail = false;
const session = (id, o = {}) => sessions.set(id, { id, time: { created: 1, updated: Date.now() }, location: { directory: "/work/proj" }, ...sessions.get(id), ...o });
for (const s of JSON.parse(process.env.SESSIONS || "[]")) session(s.id, s);
const hook = async (name, fn) => { hooks[name] = fn; return { dispose: async () => {} }; };
const ctx = () => ({
  location: { directory: "/work/proj" },
  session: {
    hook,
    get: async ({ sessionID }) => { if (!sessions.has(sessionID)) throw Object.assign(new Error("Session not found: " + sessionID), { _tag: "SessionNotFoundError" }); return sessions.get(sessionID); },
    prompt: async (req) => {
      if (fail) throw new Error("nope");
      if (!taken.has(req.id)) { taken.set(req.id, req); out({ prompt: req }); }
      return taken.get(req.id);
    },
  },
  tool: { hook },
  event: { subscribe: ({ types }) => {
    const s = { types, queue: [], wait: null };
    streams.push(s);
    return { async *[Symbol.asyncIterator]() {
      for (;;) {
        while (s.queue.length) yield s.queue.shift();
        if (s.ended) return;
        await new Promise((r) => (s.wait = r));
      }
    } };
  } },
  storage: {
    get: async (k) => stored.get(k),
    set: async (k, v) => { stored.set(k, v); },
    remove: async (k) => { stored.delete(k); },
    scan: async ({ prefix, after, limit }) => {
      const keys = [...stored.keys()].filter((k) => k.startsWith(prefix) && (after === undefined || k > after)).sort();
      const page = keys.slice(0, limit);
      return { entries: page.map((key) => ({ key, value: stored.get(key) })), ...(keys.length > limit ? { next: page.at(-1) } : {}) };
    },
  },
});
const emit = (type, sessionID) => { for (const s of streams) if (s.types.includes(type)) { s.queue.push({ type, data: { sessionID } }); s.wait?.(); } };
if (typeof plugin.id !== "string" || typeof plugin.setup !== "function") throw new Error("OpenCode 2 would refuse the plugin");
await plugin.setup(ctx());
out({ ready: true });
for await (const line of readline.createInterface({ input: process.stdin })) {
  const cmd = JSON.parse(line);
  if (cmd.set) session(cmd.set.id, cmd.set);
  if (cmd.remove) sessions.delete(cmd.remove);
  if (cmd.event) emit(cmd.event, cmd.id);
  if (cmd.tool) await hooks["execute.before"]({ tool: "shell", sessionID: cmd.tool, input: {} });
  if (cmd.context) {
    const e = { sessionID: cmd.context, system: cmd.system.map((text) => ({ type: "text", text })) };
    await hooks.context(e);
    out({ system: e.system.map((p) => p.text) });
  }
  if (cmd.unload) { for (const s of streams) { s.ended = true; s.wait?.(); } streams = []; hooks = {}; }
  if (cmd.load) await plugin.setup(ctx());
  if (cmd.stored) out({ stored: [...stored.keys()] });
  if ("fail" in cmd) fail = cmd.fail;
  out({ ack: true });
}
process.exit(0);
`

func startPlugin2(t *testing.T, args []string, env ...string) *plugin {
	t.Helper()
	return runPlugin(t, plugin2Driver, args, env...)
}

type cmd map[string]any

// turn has OpenCode run a turn in session id, or end one.
func (p *plugin) turn(id string, running bool) {
	p.t.Helper()
	now := time.Now().UnixMilli()
	if running {
		p.do(cmd{"set": cmd{"id": id, "time": cmd{"updated": now, "busy": now, "idle": now - 1}}, "event": "session.execution.started", "id": id})
		return
	}
	p.do(cmd{"set": cmd{"id": id, "time": cmd{"updated": now, "busy": now - 1, "idle": now}}, "event": "session.execution.succeeded", "id": id})
}

// prompt2 waits for the stand-in to take a prompt.
func (p *plugin) prompt2() (req struct{ SessionID, ID, Text, Delivery string }) {
	p.t.Helper()
	select {
	case m := <-p.out:
		if m["prompt"] == nil || json.Unmarshal(m["prompt"], &req) != nil {
			p.t.Fatalf("not a prompt: %v", m)
		}
	case <-time.After(10 * time.Second):
		p.t.Fatal("the plugin prompted no session")
	}
	return req
}

func (h *harness) waitStatus(t *testing.T, id string, want wire.SessionStatus) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for h.status(t, id) != want {
		if time.Now().After(deadline) {
			t.Fatalf("%s is %q, want %q", id, h.status(t, id), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestOpenCode2Plugin(t *testing.T) {
	h := start(t)
	p := startPlugin2(t, nil, "AGENTBUS_TITLE=reviewer-1")
	p.do(cmd{"set": cmd{"id": "ses_1"}, "event": "session.created", "id": "ses_1"})
	h.waitListedAs(t, "ses_1", "reviewer-1")

	// Busy while a turn runs, so a message waits for it to end, then arrives as a queued prompt.
	p.turn("ses_1", true)
	h.waitStatus(t, "ses_1", wire.StatusBusy)
	sent := h.sendAsync(t, "m1", "reviewer-1", "hello")
	select {
	case m := <-p.out:
		t.Fatalf("prompted a busy session: %v", m)
	case <-time.After(300 * time.Millisecond):
	}
	p.turn("ses_1", false)
	req := p.prompt2()
	if req.SessionID != "ses_1" || req.ID != "msg_agentbus_m1" || req.Delivery != "queue" || !strings.HasSuffix(req.Text, "\nhello") {
		t.Fatalf("prompt = %+v", req)
	}
	if m := <-sent; m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}

	p.turn("ses_1", true)
	p.turn("ses_1", false)
	h.waitStatus(t, "ses_1", wire.StatusIdle)

	// OpenCode's refusal is the sender's reason.
	p.do(cmd{"fail": true})
	if m, err := h.send("m2", "reviewer-1", "again"); err != nil || m.State != wire.StateFailed || !strings.Contains(m.Reason, "nope") {
		t.Fatalf("a refused prompt = %+v, %v", m, err)
	}
	p.do(cmd{"fail": false})

	// Archived, or deleted, it has ended.
	p.do(cmd{"event": "session.archived", "id": "ses_1"})
	h.waitStatus(t, "ses_1", wire.StatusGone)
	p.turn("ses_1", true)
	h.waitStatus(t, "ses_1", wire.StatusBusy)
	p.do(cmd{"remove": "ses_1", "event": "session.deleted", "id": "ses_1"})
	h.waitStatus(t, "ses_1", wire.StatusGone)
}

// A subagent's command has the subagent's own ID, so the daemon knows it by the time a tool runs, a
// nested one's and one's whose creation the plugin missed included, and after the daemon restarts.
func TestOpenCode2PluginSubagents(t *testing.T) {
	h := start(t)
	p := startPlugin2(t, nil)
	p.do(cmd{"set": cmd{"id": "ses_1"}, "event": "session.created", "id": "ses_1"})
	h.waitListed(t, "proj")
	p.do(cmd{"set": cmd{"id": "ses_sub", "parentID": "ses_1"}})
	p.do(cmd{"set": cmd{"id": "ses_nested", "parentID": "ses_sub"}})
	for _, id := range []string{"ses_sub", "ses_nested"} {
		p.do(cmd{"tool": id})
		if m, err := h.sendAs(id, wire.SendRequest{ID: "from-" + id, To: "recv"}); err != nil || m.From != "ses_1" {
			t.Errorf("%s's send = %+v, %v; want it from ses_1", id, m, err)
		}
		if h.status(t, id) != "" {
			t.Errorf("%s is listed", id)
		}
	}
	h.stop()
	h.restart()
	p.do(cmd{"tool": "ses_sub"})
	if m, err := h.sendAs("ses_sub", wire.SendRequest{ID: "after", To: "recv"}); err != nil || m.From != "ses_1" {
		t.Errorf("a send after the daemon restarted = %+v, %v", m, err)
	}
	var we *wire.Error
	p.do(cmd{"remove": "ses_sub", "event": "session.deleted", "id": "ses_sub"})
	if _, err := h.sendAs("ses_other", wire.SendRequest{ID: "x", To: "recv"}); !errors.As(err, &we) || we.Code != wire.ErrUnknownSender {
		t.Errorf("a stranger's send = %v", err)
	}
}

// The service unloads an idle folder's plugins, and its sessions must stay reachable; prompting one
// loads the folder again.
func TestOpenCode2PluginOutlivesItsFolder(t *testing.T) {
	h := start(t)
	p := startPlugin2(t, []string{"serve", "--service"})
	p.do(cmd{"set": cmd{"id": "ses_1"}, "event": "session.created", "id": "ses_1"})
	h.waitListed(t, "proj")
	p.do(cmd{"unload": true})
	if m, err := h.send("m1", "proj", "hello"); err != nil || m.State != wire.StateDelivered {
		t.Fatalf("a message with the folder unloaded = %+v, %v", m, err)
	}
	p.prompt2()

	// A turn whose end no loaded folder saw doesn't leave the session busy.
	p.do(cmd{"load": true})
	p.turn("ses_1", true)
	h.waitStatus(t, "ses_1", wire.StatusBusy)
	p.do(cmd{"unload": true})
	now := time.Now().UnixMilli()
	p.do(cmd{"set": cmd{"id": "ses_1", "time": cmd{"updated": now, "busy": now - 1, "idle": now}}})
	// Loading again, and another session's turn, both have it look.
	p.do(cmd{"load": true})
	p.do(cmd{"set": cmd{"id": "ses_2"}, "event": "session.created", "id": "ses_2"})
	h.waitStatus(t, "ses_1", wire.StatusIdle)

	// Nor does one that was deleted, or archived, then stay listed.
	p.do(cmd{"unload": true})
	p.do(cmd{"remove": "ses_1"})
	p.do(cmd{"set": cmd{"id": "ses_2", "time": cmd{"updated": now, "archived": now}}})
	p.do(cmd{"load": true})
	p.do(cmd{"set": cmd{"id": "ses_3"}, "event": "session.created", "id": "ses_3"})
	h.waitStatus(t, "ses_1", wire.StatusGone)
	h.waitStatus(t, "ses_2", wire.StatusGone)
}

// The service's environment is that of whichever launch started it, and it outlives its TUIs. What it
// had listed comes back when it restarts, but not what has ended or gone quiet.
func TestOpenCode2PluginInTheService(t *testing.T) {
	h := start(t)
	old := time.Now().Add(-4 * 24 * time.Hour).UnixMilli()
	js := func(v any) string { b, _ := json.Marshal(v); return string(b) }
	now := time.Now().UnixMilli()
	p := startPlugin2(t, []string{"serve", "--service"}, "AGENTBUS_TITLE=launcher",
		"STORED="+js([][]any{{"session:ses_1", true}, {"session:ses_quiet", true}, {"session:ses_archived", true}, {"session:ses_deleted", true}}),
		"SESSIONS="+js([]cmd{
			// The service died during this one's turn.
			{"id": "ses_1", "time": cmd{"updated": now, "busy": now - 60*60*1000}},
			{"id": "ses_quiet", "time": cmd{"updated": old, "busy": old - 1, "idle": old}},
			{"id": "ses_archived", "time": cmd{"updated": now, "archived": now}},
			{"id": "ses_unlisted", "time": cmd{"updated": now}},
		}))
	h.waitListedAs(t, "ses_1", "proj")
	h.waitStatus(t, "ses_1", wire.StatusIdle)
	sessions, err := h.cl.Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if s.Harness == wire.HarnessOpenCode && s.ID != "ses_1" || s.Title == "launcher" || s.Group != "" {
			t.Errorf("listed %+v", s)
		}
	}
	got := p.do(cmd{"stored": true})
	if len(got) != 1 || string(got[0]["stored"]) != `["session:ses_1"]` {
		t.Errorf("stored = %v, want only ses_1", got)
	}

	// A message handed out twice, as when the daemon was killed before it had the result, runs once.
	for range 2 {
		if m, err := h.send("m1", "proj", "hello"); err != nil || m.State != wire.StateDelivered {
			t.Fatalf("send = %+v, %v", m, err)
		}
	}
	p.prompt2()
}

func TestOpenCode2PluginInstructions(t *testing.T) {
	start(t)
	p := startPlugin2(t, nil, `SESSIONS=[{"id":"ses_1"},{"id":"ses_sub","parentID":"ses_1"}]`)
	const base = "You are a coding agent."
	for _, tc := range []struct {
		name, id     string
		system, want []string
	}{
		{"a session", "ses_1", []string{base}, []string{base, instructions.Agent}},
		{"a host that placed the text itself", "ses_1", []string{base, "x\n" + instructions.Agent}, []string{base, "x\n" + instructions.Agent}},
		{"a subagent", "ses_sub", []string{base}, []string{base}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := p.do(cmd{"context": tc.id, "system": tc.system})
			var system []string
			if len(got) != 1 || json.Unmarshal(got[0]["system"], &system) != nil || !slices.Equal(system, tc.want) {
				t.Errorf("system = %q, want %q", system, tc.want)
			}
		})
	}
}

// The service holds the same sessions once it is back, so a message sent as it restarts waits for it.
// One that stays away has ended, as has any other OpenCode process the moment it dies.
func TestOpenCodeServiceRestart(t *testing.T) {
	shortPolls(t)
	old := openCodeRestartWait
	t.Cleanup(func() { openCodeRestartWait = old })
	openCodeRestartWait = 2 * time.Second
	h := start(t)
	dead := exec.Command(os.Args[0], "-test.run=^$")
	if err := dead.Run(); err != nil {
		t.Fatal(err)
	}
	reg := wire.Registration{ID: "ses_1", Title: "oc", Harness: wire.HarnessOpenCode,
		Handle: wire.Handle{OpenCodeSession: "ses_1", PID: dead.Process.Pid, OpenCodeService: true}}
	h.register(t, reg)
	h.waitStatus(t, "ses_1", wire.StatusBusy)
	sent := h.sendAsync(t, "m1", "oc", "hello")
	time.Sleep(200 * time.Millisecond)
	reg.Handle.PID = os.Getpid()
	h.register(t, reg)
	d, ok := h.nextWithin(t, 5*time.Second, "ses_1")
	if !ok || d.ID != "m1" {
		t.Fatalf("the service, back, was handed %+v, %v; want m1", d, ok)
	}
	h.result(t, wire.DeliveryResult{ID: "m1", State: wire.StateDelivered})
	if m := <-sent; m.State != wire.StateDelivered {
		t.Fatalf("state = %s (%s), want delivered", m.State, m.Reason)
	}

	reg.Handle.PID = dead.Process.Pid
	h.register(t, reg)
	if m, err := h.send("m2", "oc", "hello"); err != nil || m.State != wire.StateFailed || m.Reason != "the session has ended" {
		t.Errorf("a message to a service that stayed away = %+v, %v", m, err)
	}
}
