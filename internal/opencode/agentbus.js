// agentbus's OpenCode plugin. It registers this OpenCode process's sessions with the host's agentbus
// daemon, gives their commands OPENCODE_SESSION_ID so `agentbus send` knows which session sent, tells
// their agents how to use agentbus, and hands each session the messages the daemon has for it, only
// while the session is idle. Installed by `agentbus opencode install`; the protocol is in agentbus's
// docs/api.md (OpenCode).
//
// It never throws into OpenCode: OpenCode shows a plugin's errors on the TUI's screen, so they go to
// the plugin's own log, agentbus-plugin.log in OpenCode's log folder.
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

const PROTOCOL = "2.12";
// Longer than the daemon holds a poll (25 seconds).
const REQUEST_TIMEOUT = 60_000;
const BACKOFF_MAX = 30_000;
const LOG_MAX = 1 << 20;
const IDENTITY_VAR = "OPENCODE_SESSION_ID";
// instructions.Agent, as it stands; a test fails when they differ.
const INSTRUCTIONS =
  "To message another agent session, on this or another of the owner's workstations: `agentbus list` shows the sessions you can message, and `agentbus send <title> \"<message>\"` sends one (use host/title when a title is on more than one host). When you don't know a title, send by role instead: `agentbus send --role <role> --group <group> \"<message>\"`, where `agentbus list` shows each session's group and roles, such as the project and ci-engineer. A reply reaches this session as a new message once your turn ends, so don't wait or poll `agentbus inbox` for it: carry on with your work, or end your turn. A queued message arrives once its recipient can take it, so don't send it again. If a message you sent fails after `agentbus send` returned, an agentbus notice arrives the same way, saying why. Answer a message with `agentbus reply <thread> \"<message>\"`. A send or reply that fails saying nothing was sent can be sent again in a few minutes. `agentbus thread <thread>` shows a thread's messages in full; `agentbus threads` lists threads.";
// How every release's text opens, which finds a host's own copy from another release.
const INSTRUCTIONS_OPENING = "To message another agent session, on this or another of the owner's workstations:";

// One OpenCode process can load the plugin once per project it opens, and the daemon knows each
// process by its PID, so every load shares one set of sessions and one poll.
const state = (globalThis[Symbol.for("agentbus.opencode")] ??= {
  sessions: new Map(), // OpenCode session ID -> { client, title, idle, registered }
  parents: new Map(), // a subagent's session ID -> its parent's
  learning: new Map(), // session ID -> the lookup in flight
  poll: null, // the poll in flight's AbortController
  started: false,
});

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

function add(id, info, client, fallbackDir) {
  if (info && info.parentID) {
    state.parents.set(id, info.parentID);
    return null;
  }
  let s = state.sessions.get(id);
  if (!s) {
    const dir = (info && info.directory) || fallbackDir || "";
    // Set where OpenCode was started, as Claude Code's hook reads it (docs/api.md, Setup).
    const title = process.env.AGENTBUS_TITLE || path.basename(dir) || "opencode";
    s = { client, title, idle: true, registered: false, registering: null };
    state.sessions.set(id, s);
    // A failure is retried by run.
    register(id, s).catch(() => {});
  }
  return s;
}

// learn finds a session the plugin hasn't seen created, as one resumed from before it loaded.
async function learn(id, client, fallbackDir) {
  if (state.sessions.has(id)) return state.sessions.get(id);
  if (state.parents.has(id)) return null;
  if (!state.learning.has(id)) {
    state.learning.set(
      id,
      (async () => {
        let info = null;
        try {
          const r = await client.session.get({ path: { id } });
          if (r && r.error) log("WARN", `looking up session ${id}: ${describe(r.error)}`);
          else info = r && r.data;
        } catch (err) {
          log("WARN", `looking up session ${id}: ${describe(err)}`);
        }
        return add(id, info, client, fallbackDir);
      })().finally(() => state.learning.delete(id)),
    );
  }
  return state.learning.get(id);
}

// register registers s once, however many callers ask at the same time.
function register(id, s) {
  s.registering ??= (async () => {
    const res = await call("POST", "/v1/register", {
      id,
      title: s.title,
      harness: "opencode",
      // Set where OpenCode was started, as Claude Code's hook reads them (docs/api.md, Setup).
      group: process.env.AGENTBUS_GROUP || undefined,
      roles: (process.env.AGENTBUS_ROLES || "").split(",").map((r) => r.trim()).filter(Boolean),
      handle: { openCodeSession: id, pid: process.pid },
    });
    if (res.status !== 200) throw new Error(refusal("/v1/register", res));
    s.registered = true;
    log("INFO", `registered session ${id} as ${res.body && res.body.title}`);
    wake();
  })().finally(() => {
    s.registering = null;
  });
  return s.registering;
}

// wake ends the poll in flight, so the next one carries the sessions' current state.
function wake() {
  if (state.poll) state.poll.abort();
}

function setIdle(s, idle) {
  if (s && s.idle !== idle) {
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
    let r;
    try {
      r = await s.client.session.promptAsync({ path: { id: d.session }, body: { parts: [{ type: "text", text: d.text }] } });
    } catch (err) {
      r = { error: err };
    }
    // promptAsync reports a refusal as { error } rather than throwing.
    if (r && r.error) {
      s.idle = true;
      result = { id: d.id, state: "failed", reason: `OpenCode refused the prompt: ${describe(r.error)}` };
      log("WARN", `message ${d.id} to ${d.session}: ${result.reason}`);
    } else {
      result = { id: d.id, state: "delivered" };
    }
  }
  const res = await call("POST", "/v1/deliveries/result", result);
  if (res.status !== 204) log("WARN", refusal("/v1/deliveries/result", res));
}

async function run() {
  let backoff = 1000;
  let checked = false;
  for (;;) {
    try {
      if (!checked) {
        await checkIdentity();
        checked = true;
      }
      for (const [id, s] of state.sessions) if (!s.registered) await register(id, s);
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
        state.poll = null;
      }
      if (res.status === 200) await hand(res.body);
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

export const AgentbusPlugin = async ({ client, directory }) => {
  if (!state.started) {
    state.started = true;
    log("INFO", `loaded; daemon directory ${daemonDir()}`);
    run();
  }
  return {
    event: async ({ event }) => {
      try {
        const p = event.properties || {};
        switch (event.type) {
          case "session.created":
          case "session.updated":
            if (p.info && p.info.id) add(p.info.id, p.info, client, directory);
            break;
          case "session.status":
            setIdle(await learn(p.sessionID, client, directory), p.status && p.status.type === "idle");
            break;
          case "session.idle":
            setIdle(await learn(p.sessionID, client, directory), true);
            break;
          case "session.deleted": {
            const id = p.info && p.info.id;
            state.parents.delete(id);
            if (id && state.sessions.delete(id)) {
              const res = await call("POST", "/v1/unregister", { id });
              if (res.status !== 204 && res.status !== 404) log("WARN", refusal("/v1/unregister", res));
              wake();
            }
            break;
          }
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
        if (output.system.some((s) => typeof s === "string" && s.includes(INSTRUCTIONS_OPENING))) return;
        await learn(id, client, directory);
        // A reply goes to the top-level session, so a subagent would never see it.
        if (state.parents.has(id)) return;
        output.system.push(INSTRUCTIONS);
      } catch (err) {
        log("WARN", `experimental.chat.system.transform: ${describe(err)}`);
      }
    },
  };
};
