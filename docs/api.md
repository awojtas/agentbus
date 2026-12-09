# Contracts

The types are in [`wire/wire.go`](../wire/wire.go). JSON field names are camelCase.

## Local endpoint

The daemon serves HTTP on its host's local endpoint (package `local`):

| | Linux and WSL | Windows |
|---|---|---|
| Directory | `$XDG_RUNTIME_DIR/agentbus`, or `agentbus-<uid>` in the temp directory when that's unset; mode 0700 | `%LOCALAPPDATA%\agentbus`, with a protected DACL granting the current user only |
| Socket | `agentbus.sock` in that directory | The same, as `AF_UNIX` |
| Loopback fallback | Not used | `127.0.0.1` on a random port; `endpoint.json` in the directory holds `{"url", "token"}`, and each request carries `Authorization: Bearer <token>` |

A daemon takes `daemon.lock` in that directory before it listens, so two started together can't
both claim the socket; the second exits. A loopback request without the right token is 401
`unauthorized`. The fallback is for clients that can't open a Unix socket (the OpenCode plugin, if Bun can't on
Windows). Only the daemon listens; every client dials.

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
| `POST /v1/children` | `wire.ChildrenRequest` | `[]wire.Child` |

`/v1/register`'s `id` is the session's identity: the first variable in `identityVars` that is set
in the session's environment, so the host lists its own variable (Spammy's `SPAMMY_SESSION_ID`)
before the harnesses' own. For Claude Code, the handle's `pid` is the number in the socket's name
(`<pid>.sock`), since the hook's parent process is a shell. A Codex session's `id` is its thread
(`handle.codexThread`, required), and a host lists `CODEX_THREAD_ID` first: a Codex thread run by
Codex's shared app-server daemon runs its commands in the daemon's environment, which holds the
variables of whichever session started the daemon, and only `CODEX_THREAD_ID` is the thread's own.

`/v1/send`:

- `to` is a title, or `host/title` to pin one. A title more than one live session has is 409
  `ambiguous_title`, with the candidates. An unknown one is 404 `unknown_recipient`.
- `thread` instead of `to` replies on that thread to its other participant; an unknown thread is
  404 `unknown_thread`.
- Text over `wire.MaxText` bytes is 413 `too_large`. A session messaging itself is 400 `self`.
- `id` is the caller's, and a repeated `id` is the same message: the answer is its current state,
  and it isn't delivered twice.
- The answer waits up to `wire.SendWait` for the delivery result. A message still waiting by then
  comes back with state `queued`, and `/v1/inbox` shows its state from then on. `?wait=0` answers
  as soon as the message is stored, for a caller that can't wait, such as a hook; a daemon or
  broker from before it ignores the parameter and waits.
- A `completion` or `progress` report with neither `to` nor `thread` goes to the sender's parent
  (`parentId` at registration), on the oldest thread the two share or a new one. A sender with no
  parent is 400 `bad_request`, one that is its own parent 400 `self`, and a parent that isn't
  running 404 `unknown_recipient`. Progress that isn't `urgent` is stored with state `recorded`:
  the parent reads it with `/v1/children` or `/v1/inbox`, and it is never delivered. A plain
  message still needs one of `to` and `thread`.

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
| `POST /v1/send[?wait=0]` | `wire.Post` | `wire.Message`, after waiting up to `wire.SendWait` for a result, or at once with `wait=0` |
| `POST /v1/inbox` | `wire.Lookup` | `[]wire.Message`, newest first |
| `POST /v1/children` | `wire.Lookup` | `[]wire.Child` |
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
until the broker takes it; a message is remembered for an hour so a poll answered before its result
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

Codex reports: Codex has no hook here, so the daemon reads each Codex session with a parent's
rollout every 2 seconds for `task_complete` events, and reports each one's `last_agent_message` to
the parent as `agentbus report` would, without waiting. It reads a session's rollout from the
start when it first sees it, since discovery can find a child after its first turn, and keeps how
far it has read in `reports.json`. A report's ID comes from its line's place in the rollout, so a
turn read twice isn't reported twice. A report is tried again while the broker can't be reached or
doesn't know the parent (its registration reaches the broker on its host's next sync), so a child
whose parent has ended holds at that turn; any other refusal skips the turn.

## CLI

`agentbus <command>`; every command takes `--json` to print the answer as JSON.

| Command | Does |
|---|---|
| `list` | Every session: host/title, harness, status |
| `send <to> <text>` | Starts a thread. Text `-` reads standard input |
| `reply <thread> <text>` | Replies on a thread |
| `inbox [--limit N]` | The caller's recent messages and their states |
| `register --harness H [--title T] [--group G] [--parent P] [handle flags]` | Registers the calling session; hooks run it |
| `report <text>` | Reports a turn's last message to the caller's parent, without waiting for its delivery: a done line (`===DONE===` or `===AGENTDECK_DONE===`, then `status=ok\|fail summary=…`) is an urgent completion, a `NEED:` line or a closing `?` urgent progress, anything else progress (package `report`) |
| `children` | The caller's children, their last completion and latest progress |

Exit codes: 0 done; 1 refused (the error's message, and for `ambiguous_title` the candidates, on
standard error), or the daemon's socket refused this process, as a sandbox does (Codex's without
network access); 2 usage; 3 the daemon isn't running.

Not yet: `--urgent` on `send`; urgency comes only from a report's content.

## Broker store

`broker.Store` keeps sessions, threads and messages in its own SQLite file, migrated forward on
open with `PRAGMA user_version`, so it can't share a file with a host's own migrated tables. It never
stores a session's handle. An unknown session or message ID is `not_found`. A thread has exactly two participants, fixed by its first message.
