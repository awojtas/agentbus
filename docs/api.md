# Contracts

The types are in [`wire/wire.go`](../wire/wire.go). JSON field names are camelCase.

## Local endpoint

The daemon serves HTTP on its host's local endpoint (package `internal/endpoint`; hosts reach it through `local`):

| | Linux and WSL | Windows |
|---|---|---|
| Directory | `$XDG_RUNTIME_DIR/agentbus`, or `agentbus-<uid>` in the temp directory when that's unset; mode 0700 | `%LOCALAPPDATA%\agentbus`, with a protected DACL granting the current user only |
| Socket | `agentbus.sock` in that directory | The same, as `AF_UNIX` |
| Loopback fallback | Not used | Not served yet. `127.0.0.1` on a random port; `endpoint.json` in the directory holds `{"url", "token"}`, and each request carries `Authorization: Bearer <token>` |

A daemon takes `daemon.lock` in that directory before it listens, so two started together can't
both claim the socket; the second exits. Only the daemon listens; every client dials.

The daemon doesn't serve the loopback fallback yet; it's for a client that can't open a Unix socket
(in practice an OpenCode plugin on Windows, if Bun can't) and gets wired in when one needs it.
Clients already fall back to `endpoint.json` when the socket doesn't answer, but no daemon writes it.
Once served, a loopback request without the right token is 401 `unauthorized`.

## Local API (CLI and plugins to the daemon)

Every request carries `Agentbus-Protocol: <major.minor>`. The daemon accepts its own major version at
its own minor or the one before, and otherwise answers 400 with code `protocol`. Errors are a
`wire.Error` body with a 4xx or 5xx status.

A caller identifies itself with `from`, a `wire.Identity`: the values of the environment variables
`GET /v1/config` names. The daemon resolves it to a registered session, or answers 403
`unknown_sender`.

| Route | Body | Answer |
|---|---|---|
| `GET /v1/config` | | `wire.Config` |
| `POST /v1/register` | `wire.Registration` | `wire.Session` |
| `POST /v1/unregister` | `{"id"}` | 204 |
| `GET /v1/sessions` | | `[]wire.Session`, every host |
| `POST /v1/send` | `wire.SendRequest` | `wire.Message` |
| `POST /v1/inbox` | `wire.InboxRequest` | `[]wire.Message`, newest first |

`/v1/register`'s `id` is the session's identity: the first variable in `identityVars` that is set
in the session's environment, so the host lists its own variable (Spammy's `SPAMMY_SESSION_ID`)
before the harnesses' own. For Claude Code, the handle's `pid` is the number in the socket's name
(`<pid>.sock`), since the hook's parent process is a shell. A Codex session's `id` is its thread
(`handle.codexThread`, required), and a host lists `CODEX_THREAD_ID` first: a Codex thread run by
Codex's shared app-server daemon runs its commands in the daemon's environment, which holds the
variables of whichever session started the daemon, and only `CODEX_THREAD_ID` is the thread's own.

A title is how a session is messaged, so two live sessions on a host can't share one. A
registration whose title another live session on the host already has gets the first free `-2`,
`-3`… after it, and the answer's `title` is the one it got. Registering again keeps that suffix
while it stays free, and the daemon does the same at start for registrations it kept from before.
Sessions the host lists (`Config.Discover`) are taken as titled.

`/v1/send`:

- `to` is a title, or `host/title` to pin one. A title more than one live session has is 409
  `ambiguous_title`, with the candidates. An unknown one is 404 `unknown_recipient`.
- `thread` instead of `to` replies on that thread to its other participant; an unknown thread is
  404 `unknown_thread`, and a thread whose other participant has no session is 404 `unknown_recipient`.
- Text over `wire.MaxText` bytes is 413 `too_large`. A session messaging itself is 400 `self`.
- A recipient that already has `wire.MaxQueued` messages in state `queued` is 429 `queue_full`,
  whether the send starts a thread or replies; it takes messages again once the daemon reports a
  result for some. This also bounds what `pending` hands a daemon, and so its queue for that recipient.
- The broker stops runaway traffic. Each limit counts every message stored, whatever its state, and
  a host changes them with `Store.SetLimits` ([`embedding.md`](embedding.md#broker)):

  | Limit | Default | Refusal |
  |---|---|---|
  | Messages one session sends in any minute | 30 | 429 `sender_rate_limited` |
  | Messages two sessions exchange, both ways, in any minute | 10 | 429 `pair_rate_limited` |
  | Messages one thread holds | 50 | 409 `thread_turn_limit` |

  A rate refusal's message says how many seconds until the oldest counted message leaves the
  minute. A thread at its cap takes no more replies; a new thread starts its own count, but still
  counts toward both rates.
- `id` is the caller's, and a repeated `id` is the same message: the answer is its current state,
  and it isn't delivered twice.
- The answer waits up to `wire.SendWait` for the delivery result. A message still waiting by then
  comes back with state `queued`, and `/v1/inbox` shows its state from then on.

## Broker API (daemon to broker)

The broker's `Server.Handler` serves these routes from `/v1/`; the host mounts it under a prefix
(Spammy's relay: `/bus/`) behind its own authentication, since the broker does none. Requests carry
`Agentbus-Protocol` as above. A daemon reports its host's name in the path, as Spammy's listener
does on `/deliveries`, and the broker takes it as given.

| Route | Body | Answer |
|---|---|---|
| `PUT /v1/hosts/{host}/sessions` | `[]wire.Report` | 204. The list is all of the host's sessions: any other live session on it is marked gone |
| `GET /v1/hosts/{host}/pending[?since=V]` | | `[]wire.Message`: the host's queued messages, oldest first, with `Agentbus-Version: V` |
| `GET /v1/sessions` | | `[]wire.Session` |
| `POST /v1/send` | `wire.Post` | `wire.Message`, after waiting up to `wire.SendWait` for a result |
| `POST /v1/inbox` | `wire.Lookup` | `[]wire.Message`, newest first |
| `PUT /v1/messages/{id}/state` | `wire.StateUpdate` | 204 |

`pending` without `since` answers at once. With `since`, the version the last answer carried, it
waits up to `wire.PollWait` for a send or state change, then answers. The version is an in-memory
counter, so after a broker restart a daemon's `since` doesn't match and the next poll answers at
once.

## Daemon

`daemon.Run` takes the host's name, its identity variables and a broker client; the host (Spammy's
listener) runs it. It keeps its registrations in `registry.json` in its directory, so a restarted
daemon still reaches sessions registered before it, and every 30 seconds, and on each change, it
reports them to the broker, leaving out any whose process has ended.

A host that runs sessions itself can list them with `Config.Discover`, so they need no hook to
register: each report calls it, a session it stops listing is reported gone, and a registration
with the same ID takes precedence. A failed call keeps its last answer. No message is delivered
before the first report, so a restarted daemon knows its discovered sessions first.

Delivery: the daemon long-polls `pending` and keeps one queue per recipient, delivering in order and
one at a time, each only once the recipient is idle. It reports each result with `state`, retrying
until the broker takes or refuses it, or the daemon stops; an `internal` error or a non-JSON answer
from something in front of the broker is retried, not taken as a refusal. A message is remembered for an hour so a poll answered before its result
landed doesn't deliver it twice. It delivers to Claude Code and Codex; a message to any other
harness fails with the reason.

Claude Code: the daemon reads the session's status from `sessions/<pid>.json` in Claude Code's
configuration directory (`$CLAUDE_CONFIG_DIR` or `~/.claude`), and writes to its messaging
socket as Spammy's [Delivery](https://github.com/awojtas/spammy-agent/blob/main/docs/inter-agent-messaging.md#delivery)
describes, claiming no permission mode. It listens for receipts on `cc-socks/<its pid>.sock` in
`$XDG_RUNTIME_DIR` (or `claude-<pid>.sock` in its own directory without one), since Claude Code
writes a receipt only to the process that sent the message. A held receipt within 3 seconds makes
the answer `held`, and a later receipt updates it; no receipt means delivered.

Codex: the daemon starts its own `codex app-server` (embedded, with hooks and notify off) and calls
`thread/queue/add`. Codex keeps the queue on disk and starts a turn with the message once the
thread's current turn ends, never during one, whether the thread runs in its TUI or in Codex's
shared daemon. The message's `clientUserMessageId` is a UUID derived from its ID, and delivered
means the thread's rollout records a user message carrying it. Before queueing, the daemon looks for
that ID in the rollout and in the queue (`thread/queue/list`), so a message a stopped daemon left
queued isn't queued twice. While it waits, a session that stops being listed, or whose process
ends, has its message taken back off the queue (`thread/queue/delete`) and fails with "the session
has ended", so it can't surface when the thread is next resumed. The session's status is read from
the end of its rollout: busy after a `task_started` event, idle after `task_complete` or
`turn_aborted`.

## CLI

`agentbus <command>`; every command takes `--json` to print the answer as JSON.

| Command | Does |
|---|---|
| `list [--all]` | The sessions that can be messaged: host/title, harness, status, with the caller marked `(you)`. `--all` adds the sessions that have ended |
| `send <to> <text>` | Starts a thread. Text `-` reads standard input |
| `reply <thread> <text>` | Replies on a thread |
| `inbox [--limit N]` | The caller's recent messages and their states |
| `register --harness H [--title T] [--group G] [handle flags]` | Registers the calling session; hooks run it |
| `version` | This build's version: the release's tag, or `dev`. Doesn't need the daemon |

Exit codes: 0 done; 1 refused (the error's message, and for `ambiguous_title` the candidates, on
standard error), or the daemon's socket refused this process, as a sandbox does (Codex's without
network access); 2 usage; 3 the daemon isn't running.

Sessions are peers: any session can message any other, and every message is the same kind. `kind`
is always `message`; it stays on the wire because earlier senders always send it.

## Broker store

`broker.Store` keeps sessions, threads and messages in its own SQLite file, migrated forward on
open with `PRAGMA user_version`, so it can't share a file with a host's own migrated tables. It never
stores a session's handle. A sender ID with no session is `unknown_sender`; a recipient with no
session, whether named by `to` or as the other participant of a reply's thread, is
`unknown_recipient`. An unknown message ID is `not_found`. A thread has exactly two participants, fixed by its first message.
