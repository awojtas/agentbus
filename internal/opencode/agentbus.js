// agentbus's OpenCode plugin. It registers this OpenCode process's sessions with the host's agentbus
// daemon, gives their commands OPENCODE_SESSION_ID so `agentbus send` knows which session sent, tells
// their agents how to use agentbus, and hands each session the messages the daemon has for it, only
// while the session is idle. Installed by `agentbus opencode install`; the protocol is in agentbus's
// docs/api.md (OpenCode).
//
// One file serves OpenCode 1, which calls AgentbusPlugin, and OpenCode 2, which calls setup; each
// reaches its own OpenCode through a host: { version, get, prompt }.
//
// It never throws into OpenCode: OpenCode shows a plugin's errors on the TUI's screen, so they go to
// the plugin's own log, agentbus-plugin.log in OpenCode's log folder.
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

const PROTOCOL = "2.15";
// Longer than the daemon holds a poll (25 seconds).
const REQUEST_TIMEOUT = 60_000;
const BACKOFF_MAX = 30_000;
const LOG_MAX = 1 << 20;
const IDENTITY_VAR = "OPENCODE_SESSION_ID";
// wire.MaxSubagents: a registration listing more is refused.
const MAX_SUBAGENTS = 256;
// OpenCode 2's shared background service. It outlives its TUIs, and its environment is that of
// whichever launch started it.
const SERVICE = process.argv.includes("--service");
// How long a session in the service stays listed without a turn, since closing its TUI doesn't end it.
const QUIET_MAX = 3 * 24 * 60 * 60_000;
// How long a tool call waits for the daemon to learn whose subagent is making it.
const ATTACH_WAIT = 3_000;
const STARTED = Date.now() - process.uptime() * 1000;
// instructions.Agent, as it stands; a test fails when they differ.
const INSTRUCTIONS =
  "To message another agent session, on this or another of the owner's workstations: `agentbus list` shows the sessions you can message, and `agentbus send <title> \"<message>\"` sends one (use host/title when a title is on more than one host). When you don't know a title, send by role instead: `agentbus send --role <role> --group <group> \"<message>\"`, where `agentbus list` shows each session's group and roles, such as the project and ci-engineer. A reply reaches this session as a new message once your turn ends, so don't wait or poll `agentbus inbox` for it: carry on with your work, or end your turn. A queued message arrives once its recipient can take it, so don't send it again; if it stops being true first, `agentbus withdraw <message>` takes it back. If a message you sent fails after `agentbus send` returned, or is still queued half an hour later, an agentbus notice arrives the same way, saying why. Answer a message with `agentbus reply <thread> \"<message>\"`. A send or reply that fails saying nothing was sent can be sent again in a few minutes. `agentbus thread <thread>` shows a thread's messages in full; `agentbus threads` lists threads.";
// How every release's text opens, which finds a host's own copy from another release.
const INSTRUCTIONS_OPENING = "To message another agent session, on this or another of the owner's workstations:";

// One OpenCode process can load the plugin once per project it opens, and the daemon knows each
// process by its PID, so every load shares one set of sessions and one poll.
const state = (globalThis[Symbol.for("agentbus.opencode")] ??= {
  sessions: new Map(), // OpenCode session ID -> { host, title, idle, registered, subagents, active }
  parents: new Map(), // a subagent's session ID -> its parent's
  learning: new Map(), // session ID -> the lookup in flight
  poll: null, // the poll in flight's AbortController
  runner: null, // whose run is the live one
  storage: null, // OpenCode 2's storage for the plugin, in the service
  restored: false, // whether the sessions a stopped service had listed are back
});
// OpenCode 2 loads a changed plugin file into the running process, and the new code takes over.
const SELF = {};

// The daemon's directory, as agentbus's internal/endpoint names it.
function daemonDir() {
  if (process.platform === "win32") {
    return process.env.LOCALAPPDATA ? path.join(process.env.LOCALAPPDATA, "agentbus") : "";
  }
  if (process.env.XDG_RUNTIME_DIR) return path.join(process.env.XDG_RUNTIME_DIR, "agentbus");
  return path.join(os.tmpdir(), `agentbus-${process.getuid()}`);
}

// OpenCode's log folder, where OpenCode writes its own.
function logPath() {
  const data = process.env.XDG_DATA_HOME || path.join(os.homedir(), ".local", "share");
  return path.join(data, "opencode", "log", "agentbus-plugin.log");
}

let lastProblem = "";

function log(level, msg) {
  try {
    const file = logPath();
    fs.mkdirSync(path.dirname(file), { recursive: true });
    try {
      if (fs.statSync(file).size > LOG_MAX) fs.renameSync(file, file + ".1");
    } catch {}
    fs.appendFileSync(file, `${new Date().toISOString()} pid=${process.pid} ${level} ${msg}\n`);
  } catch {}
}

// problem logs a failure once, not on every retry, until things work again.
function problem(msg) {
  if (msg !== lastProblem) log("WARN", msg);
  lastProblem = msg;
}

function recovered() {
  if (lastProblem) log("INFO", "reached the agentbus daemon again");
  lastProblem = "";
}

function describe(err) {
  if (err == null) return "unknown error";
  if (typeof err === "string") return err;
  if (err instanceof Error) return err.message;
  try {
    return JSON.stringify(err).slice(0, 500);
  } catch {
    return String(err);
  }
}

// The loopback endpoint the daemon serves on Windows; only a loopback http URL is taken, so a
// tampered file can't send the token elsewhere.
function loopback(dir) {
  const ep = JSON.parse(fs.readFileSync(path.join(dir, "endpoint.json"), "utf8"));
  const u = new URL(ep.url);
  if (u.protocol !== "http:" || !["127.0.0.1", "[::1]"].includes(u.hostname) || !u.port || !ep.token) {
    throw new Error("endpoint.json isn't a loopback endpoint");
  }
  return { host: u.hostname.replace(/^\[|\]$/g, ""), port: Number(u.port), token: ep.token };
}

// call sends one request to the daemon and resolves to { status, body }.
function call(method, route, body, signal) {
  return new Promise((resolve, reject) => {
    const dir = daemonDir();
    const headers = { "Agentbus-Protocol": PROTOCOL };
    const opts = { method, path: route, headers, timeout: REQUEST_TIMEOUT };
    try {
      if (process.platform === "win32") {
        const ep = loopback(dir);
        Object.assign(opts, { host: ep.host, port: ep.port });
        headers.Authorization = `Bearer ${ep.token}`;
      } else {
        Object.assign(opts, { socketPath: path.join(dir, "agentbus.sock"), host: "agentbus" });
      }
    } catch (err) {
      reject(new Error(`the agentbus daemon isn't running on this host (${describe(err)})`));
      return;
    }
    const data = body === undefined ? undefined : JSON.stringify(body);
    if (data !== undefined) headers["Content-Type"] = "application/json";
    const req = http.request(opts, (res) => {
      const chunks = [];
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8");
        let json = null;
        try {
          json = text ? JSON.parse(text) : null;
        } catch {}
        resolve({ status: res.statusCode, body: json });
      });
      res.on("error", reject);
    });
    req.on("error", reject);
    req.on("timeout", () => req.destroy(new Error("the agentbus daemon didn't answer in time")));
    if (signal) {
      if (signal.aborted) req.destroy(new Error("aborted"));
      else signal.addEventListener("abort", () => req.destroy(new Error("aborted")), { once: true });
    }
    req.end(data);
  });
}

function refusal(route, res) {
  const e = res.body || {};
  return `the agentbus daemon refused ${route}: ${res.status} ${e.code || ""} ${e.message || ""}`.trim();
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

// root is the session a subagent's commands speak for: its top-level session.
function root(id) {
  for (let i = 0; i < 32 && state.parents.has(id); i++) id = state.parents.get(id);
  return id;
}

function add(id, info, host, fallbackDir) {
  if (info && info.parentID) {
    state.parents.set(id, info.parentID);
    return null;
  }
  let s = state.sessions.get(id);
  if (!s) {
    const dir = (info && info.directory) || fallbackDir || "";
    // Set where OpenCode was started, as Claude Code's hook reads it (docs/api.md, Setup).
    const title = (!SERVICE && process.env.AGENTBUS_TITLE) || path.basename(dir) || "opencode";
    s = {
      host,
      title,
      idle: !(info && info.busy),
      registered: false,
      registering: null,
      changes: 0, // counts what has set idle, but for tend
      subagents: new Set(),
      active: (info && info.active) || Date.now(),
    };
    state.sessions.set(id, s);
    if (state.storage) state.storage.set(STORED + id, true).catch((err) => log("WARN", `storing ${id}: ${describe(err)}`));
    // A failure is retried by run.
    register(id, s).catch(() => {});
  }
  return s;
}

// learn finds a session the plugin hasn't seen created, as one resumed from before it loaded.
async function learn(id, host, fallbackDir) {
  if (state.sessions.has(id)) return state.sessions.get(id);
  if (state.parents.has(id)) return null;
  if (!state.learning.has(id)) {
    state.learning.set(
      id,
      (async () => {
        let info = null;
        try {
          info = await host.get(id);
        } catch (err) {
          log("WARN", `looking up session ${id}: ${describe(err)}`);
          // OpenCode 2 looks up any session it has, so this one was deleted.
          if (host.version === 2) return null;
        }
        const s = add(id, info, host, fallbackDir);
        if (info && info.parentID) await learn(info.parentID, host, fallbackDir);
        return s;
      })().finally(() => state.learning.delete(id)),
    );
  }
  return state.learning.get(id);
}

// forget drops a session that has ended.
async function forget(id) {
  const parent = root(id);
  state.parents.delete(id);
  const top = state.sessions.get(parent);
  if (top) top.subagents.delete(id);
  if (!state.sessions.delete(id)) return;
  wake();
  if (state.storage) await state.storage.remove(STORED + id).catch((err) => log("WARN", `forgetting ${id}: ${describe(err)}`));
  const res = await call("POST", "/v1/unregister", { id });
  if (res.status !== 204 && res.status !== 404) log("WARN", refusal("/v1/unregister", res));
}

// register registers s once, however many callers ask at the same time.
function register(id, s) {
  s.registering ??= (async () => {
    // Only OpenCode 2's subagents need listing: in 1 the plugin sets their commands' identity itself.
    const subagents = [...s.subagents].slice(-MAX_SUBAGENTS);
    const res = await call("POST", "/v1/register", {
      id,
      title: s.title,
      harness: "opencode",
      // Set where OpenCode was started, as Claude Code's hook reads them (docs/api.md, Setup).
      group: (!SERVICE && process.env.AGENTBUS_GROUP) || undefined,
      roles: ((!SERVICE && process.env.AGENTBUS_ROLES) || "").split(",").map((r) => r.trim()).filter(Boolean),
      handle: { openCodeSession: id, pid: process.pid, openCodeService: SERVICE || undefined },
      subagents: subagents.length ? subagents : undefined,
    });
    if (res.status !== 200) throw new Error(refusal("/v1/register", res));
    s.registered = true;
    s.listed = subagents;
    log("INFO", `registered session ${id} as ${res.body && res.body.title}`);
    wake();
  })().finally(() => {
    s.registering = null;
  });
  return s.registering;
}

// attach has the daemon take a subagent's commands as its top-level session's.
async function attach(id) {
  const top = root(id);
  const s = state.sessions.get(top);
  if (top === id || !s) return;
  // Last, so a session with more than the daemon takes lists those running now.
  if (!s.listed || !s.listed.includes(id)) {
    s.subagents.delete(id);
    s.subagents.add(id);
  }
  while (s.subagents.has(id) && !(s.registered && s.listed.includes(id))) await register(top, s);
}

// wake ends the poll in flight, so the next one carries the sessions' current state.
function wake() {
  if (state.poll) state.poll.abort();
}

function setIdle(s, idle) {
  if (!s) return;
  s.active = Date.now();
  s.changes++;
  if (s.idle !== idle) {
    s.idle = idle;
    wake();
  }
}

async function checkIdentity() {
  const res = await call("GET", "/v1/config");
  if (res.status !== 200) throw new Error(refusal("/v1/config", res));
  const vars = (res.body && res.body.identityVars) || [];
  const env = { ...process.env, [IDENTITY_VAR]: "set" };
  const first = vars.find((v) => env[v]);
  if (first !== IDENTITY_VAR) {
    log(
      "WARN",
      `this host's agentbus daemon reads a session's identity from ${first || "none of its variables"} before ` +
        `${IDENTITY_VAR}, so agentbus commands from OpenCode sessions will be refused; the host should list ` +
        `${IDENTITY_VAR} first`,
    );
  }
}

// hand gives a session the message the daemon handed out, unless it stopped being idle.
async function hand(d) {
  const s = state.sessions.get(d.session);
  let result;
  if (!s || !s.idle) {
    result = { id: d.id, state: "queued" };
  } else {
    s.idle = false;
    s.active = Date.now();
    s.changes++;
    s.handing = true;
    try {
      await s.host.prompt(d.session, d.text, d.id);
      result = { id: d.id, state: "delivered" };
    } catch (err) {
      s.idle = true;
      result = { id: d.id, state: "failed", reason: `OpenCode refused the prompt: ${describe(err)}` };
      log("WARN", `message ${d.id} to ${d.session}: ${result.reason}`);
    }
    s.handing = false;
  }
  const res = await call("POST", "/v1/deliveries/result", result);
  if (res.status !== 204) log("WARN", refusal("/v1/deliveries/result", res));
}

// tend puts right, in OpenCode 2, what events alone can miss: a turn that ended, or a session deleted
// or archived, while no folder's plugins were loaded, and one in the service unused for days.
async function tend() {
  const check = async ([id, s]) => {
    if (s.handing) return; // OpenCode may not count its turn yet
    const changes = s.changes;
    let ended = false;
    try {
      const info = await s.host.get(id);
      // An event or a message handed over meanwhile is newer than this answer.
      if (s.changes !== changes) return;
      s.idle = !info.busy;
      ended = s.idle && info.archived;
    } catch (err) {
      ended = err && err._tag === "SessionNotFoundError";
      if (!ended) problem(`looking up session ${id}: ${describe(err)}`);
    }
    if (ended || (SERVICE && s.idle && Date.now() - s.active > QUIET_MAX)) await forget(id);
  };
  await Promise.all([...state.sessions].filter(([, s]) => s.host.version === 2).map(check));
}

// start runs the plugin's loop, once per process whatever loads it.
function start(version) {
  if (state.runner === SELF) return;
  state.runner = SELF;
  log("INFO", `loaded in OpenCode ${version}; daemon directory ${daemonDir()}`);
  wake();
  run();
}

async function run() {
  let backoff = 1000;
  let checked = false;
  while (state.runner === SELF) {
    try {
      if (!checked) {
        await checkIdentity();
        checked = true;
      }
      await tend();
      for (const [id, s] of state.sessions) if (!s.registered) await register(id, s);
      if (state.runner !== SELF) return;
      if (state.sessions.size === 0) {
        await sleep(1000);
        continue;
      }
      const idle = [...state.sessions].filter(([, s]) => s.registered && s.idle).map(([id]) => id);
      const ctl = new AbortController();
      state.poll = ctl;
      let res;
      try {
        res = await call("POST", "/v1/deliveries/next", { pid: process.pid, idle }, ctl.signal);
      } catch (err) {
        if (ctl.signal.aborted) continue;
        throw err;
      } finally {
        if (state.poll === ctl) state.poll = null;
      }
      // Not awaited: a prompt can wait on OpenCode loading the session's folder, and the other
      // sessions' messages shouldn't.
      if (res.status === 200) hand(res.body).catch((err) => problem(describe(err)));
      else if (res.status !== 204) throw new Error(refusal("/v1/deliveries/next", res));
      recovered();
      backoff = 1000;
    } catch (err) {
      problem(describe(err));
      // A daemon that went away may come back without its registrations.
      for (const s of state.sessions.values()) s.registered = false;
      checked = false;
      await sleep(backoff);
      backoff = Math.min(backoff * 2, BACKOFF_MAX);
    }
  }
}

// placed reports whether a system prompt's text already has the instructions, as when a host puts
// them in OpenCode's AGENTS.md.
function placed(text) {
  return typeof text === "string" && text.includes(INSTRUCTIONS_OPENING);
}

function hostV1(client) {
  return {
    version: 1,
    async get(id) {
      const r = await client.session.get({ path: { id } });
      if (r && r.error) throw r.error;
      return r && r.data;
    },
    async prompt(id, text) {
      const r = await client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } });
      // promptAsync reports a refusal as { error } rather than throwing.
      if (r && r.error) throw r.error;
    },
  };
}

// OpenCode 1's plugin.
export const AgentbusPlugin = async ({ client, directory }) => {
  const host = hostV1(client);
  start(1);
  return {
    event: async ({ event }) => {
      try {
        const p = event.properties || {};
        switch (event.type) {
          case "session.created":
          case "session.updated":
            if (p.info && p.info.id) add(p.info.id, p.info, host, directory);
            break;
          case "session.status":
            setIdle(await learn(p.sessionID, host, directory), p.status && p.status.type === "idle");
            break;
          case "session.idle":
            setIdle(await learn(p.sessionID, host, directory), true);
            break;
          case "session.deleted":
            if (p.info && p.info.id) await forget(p.info.id);
            break;
        }
      } catch (err) {
        log("WARN", `handling ${event && event.type}: ${describe(err)}`);
      }
    },
    "shell.env": async (input, output) => {
      try {
        if (input && input.sessionID) output.env[IDENTITY_VAR] = root(input.sessionID);
      } catch (err) {
        log("WARN", `shell.env: ${describe(err)}`);
      }
    },
    // OpenCode builds the system prompt afresh for each request, so the text is added to each.
    "experimental.chat.system.transform": async (input, output) => {
      try {
        // OpenCode gives no session ID when it generates an agent's definition: nobody to message.
        const id = input && input.sessionID;
        if (!id || !output || !Array.isArray(output.system)) return;
        // A host may place the text itself, as in OpenCode's AGENTS.md, which is in here by now.
        if (output.system.some(placed)) return;
        await learn(id, host, directory);
        // A reply goes to the top-level session, so a subagent would never see it.
        if (state.parents.has(id)) return;
        output.system.push(INSTRUCTIONS);
      } catch (err) {
        log("WARN", `experimental.chat.system.transform: ${describe(err)}`);
      }
    },
  };
};

// Where the service keeps the IDs of the sessions it has listed.
const STORED = "session:";

// OpenCode 2 has loaded plugins once per folder, and unloads a folder's after an hour without a turn.
// A context's session calls reach every session and go on working then, so any one will do for all.
function hostV2(ctx) {
  return {
    version: 2,
    async get(id) {
      const info = await ctx.session.get({ sessionID: id });
      const { busy = 0, idle = 0, updated, archived } = info.time;
      return {
        parentID: info.parentID,
        directory: info.location.directory,
        archived: archived !== undefined,
        // A turn a dead process left unfinished isn't running in this one.
        busy: busy > idle && busy >= STARTED,
        active: Math.max(busy, idle, updated),
      };
    },
    // OpenCode takes a prompt's ID once, so a message handed out again, as after the daemon was killed,
    // doesn't start a second turn. queue waits for a turn that has just begun.
    prompt: (id, text, message) =>
      ctx.session.prompt({ sessionID: id, id: `msg_agentbus_${message}`, text, delivery: "queue" }),
  };
}

// restore lists again the sessions the service had listed when it last stopped.
async function restore(host) {
  let after;
  do {
    const page = await state.storage.scan({ prefix: STORED, after, limit: 100 });
    for (const { key } of page.entries) {
      const id = key.slice(STORED.length);
      if (state.sessions.has(id)) continue;
      const info = await host.get(id).catch(() => null);
      if (info && !info.archived && Date.now() - info.active < QUIET_MAX) add(id, info, host);
      else await state.storage.remove(key);
    }
    after = page.next;
  } while (after);
}

const EVENTS_V2 = [
  "session.created",
  "session.forked",
  "session.execution.started",
  "session.execution.succeeded",
  "session.execution.failed",
  "session.execution.interrupted",
  "session.archived",
  "session.deleted",
];

async function eventV2(event, host) {
  const id = event.data.sessionID;
  switch (event.type) {
    case "session.archived":
    case "session.deleted":
      return forget(id);
    case "session.created":
    case "session.forked":
      await learn(id, host);
      return attach(id);
    default:
      setIdle(await learn(id, host), event.type !== "session.execution.started");
  }
}

// watch follows this process's sessions until OpenCode unloads the folder's plugins.
async function watch(ctx, host) {
  for await (const event of ctx.event.subscribe({ types: EVENTS_V2 })) {
    // Not awaited: the daemon being away mustn't hold up the next event.
    eventV2(event, host).catch((err) => log("WARN", `handling ${event.type}: ${describe(err)}`));
  }
}

// OpenCode 2's plugin.
async function setup(ctx) {
  // 1.19.6 calls this as well as server, with a context that has no sessions.
  if (!ctx.session) return;
  try {
    const host = hostV2(ctx);
    if (SERVICE) state.storage = ctx.storage;
    start(2);
    watch(ctx, host).catch((err) => log("WARN", `following OpenCode's events: ${describe(err)}`));
    // OpenCode gives a subagent's commands the subagent's own ID, after any plugin's shell hook.
    await ctx.tool.hook("execute.before", async ({ sessionID }) => {
      try {
        await learn(sessionID, host);
        await Promise.race([attach(sessionID), sleep(ATTACH_WAIT)]);
      } catch (err) {
        problem(describe(err));
      }
    });
    await ctx.session.hook("context", async (event) => {
      try {
        if (event.system.some((part) => placed(part.text))) return;
        await learn(event.sessionID, host);
        // A reply goes to the top-level session, so a subagent would never see it.
        if (state.parents.has(event.sessionID)) return;
        event.system.push({ type: "text", text: INSTRUCTIONS });
      } catch (err) {
        log("WARN", `context: ${describe(err)}`);
      }
    });
    if (SERVICE && !state.restored) {
      state.restored = true;
      restore(host).catch((err) => log("WARN", `listing the service's sessions again: ${describe(err)}`));
    }
  } catch (err) {
    log("WARN", `loading in OpenCode 2: ${describe(err)}`);
  }
}

// server is for OpenCode 1, which reads a default export's before a named one.
export default { id: "agentbus", setup, server: AgentbusPlugin };
