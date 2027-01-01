# Embedding agentbus

What a host owes agentbus, and what agentbus promises a host, when it runs agentbus inside its own
programs instead of as the standalone broker and daemon (`agentbus broker` and `agentbus daemon`,
[`api.md`](api.md#standalone-broker)). Spammy is such a host. The routes and
types are in [`api.md`](api.md); this page says who runs what, through which calls, and how the two
sides change without breaking each other.

## The pieces and who runs them

| Piece | The host's part | Through |
|---|---|---|
| Broker | Serves it from a server every host's daemon can reach, behind its own authentication | `broker.Open`, `broker.NewServer`, `Server.Handler` |
| Daemon | Runs one per host, in a long-lived process | `daemon.Run(ctx, daemon.Config)` |
| Session registration | Registers each session its hooks see start | `client.New(...).Register`, over the local endpoint |
| Session discovery | Lists the sessions it runs itself, so they need no hook | `daemon.Config.Discover` |
| OpenCode | Installs agentbus's plugin on each host that runs OpenCode; the plugin registers OpenCode's sessions | `agentbus opencode install` |
| CLI | Installs `agentbus` on every host, at the version its daemon runs | The `cmd/agentbus` binary |
| MCP server | Optionally installs it for each harness whose agents can't run the CLI | `agentbus mcp` ([api.md](api.md#mcp-server)) |
| Agents' instructions | Places agentbus's text in each agent's instructions | `instructions.Agent`, `instructions.CodexRule` |
| Measures | Optionally shows how agents' messages fared over a period: how many were sent and delivered, how many threads got a reply, and how fast | `Store.Stats`, or the broker's `stats` route ([`api.md`](api.md#stats)) |
| A person's view | Optionally shows the threads between agents, and lets a person post into one or mute it, in its own interface | The broker's `threads`, `post` and `mute` routes ([`api.md`](api.md#a-persons-threads)) |

Spammy's relay serves the broker, its listener runs the daemon, `spammy-hook` registers Claude Code
sessions, and the listener discovers the Codex sessions it runs. Spammy's release builds the CLI.

## Go API

The host imports these, and they are the promise. Anything else exported from these packages, such
as `client.Broker`'s methods, is agentbus's own and may change in any release.

| Package | Promised |
|---|---|
| `broker` | `Open`, `NewServer`, `Server.Handler`, `Store.Backup`, `Store.Close`, `Store.EndHost`, `Store.Sessions`, `Store.SetLimits`, `Store.SetRetention`, `Store.Stats`, `Limits` |
| `daemon` | `Run`, `Config` |
| `client` | `New`, `Client` and its methods, `NewBroker`, `Broker`, `Identity`, `ClaudeHandle`, `ErrNotRunning` |
| `local` | `Dir`, `Client`, `Listen`, `ErrNotRunning`, `ErrBlocked`, `ErrLocked` |
| `instructions` | `Agent`, `CodexRule` |
| `wire` | Every type and constant |

`internal/...` and `cmd/...` are not importable.

## The host's duties

### Broker

- Give it its own SQLite file. `Open` migrates it forward with `PRAGMA user_version`, so it can't
  share a file with the host's own migrated tables. Never delete it to upgrade: it holds the
  messages. `Open` logs a warning through `slog`'s default logger, naming the path, when it creates
  the file rather than opening one: on any start after the first, that means the history is lost,
  and is worth an alert. `stats` and `threads` then say where the new history starts.
- Mount `Handler` under a prefix with the prefix stripped (Spammy: `/bus`), and authenticate every
  request before it reaches the handler. The broker trusts the host name in each path.
- Optionally, change the runaway-traffic limits ([`api.md`](api.md#local-api-cli-and-plugins-to-the-daemon))
  with `Store.SetLimits` before serving. A field left zero keeps its default.
- The broker keeps a thread, and its messages, for 90 days after its last message
  (`broker.DefaultRetention`), then removes it. A thread with a message still queued or
  held is kept however old it is. With them go the sessions that ended before the
  period and that no kept thread or message names, and the counts of unreached sends from before it.
  A session's mute follows its title only while one of its sessions is kept, so a title gone for the
  whole period comes back unmuted. A `stats` period that starts earlier answers from the period's
  start, in its `since`. The removal runs when `NewServer` starts and hourly after, in short batches
  that don't stall a send, and logs what it removed to `slog`'s default logger. Change the period
  with `Store.SetRetention` before `NewServer`; zero keeps everything. The standalone broker takes it
  as `agentbus broker --keep 90d`, which `broker install` carries into the service.
- Back the file up, if the host wants a copy, with `Store.Backup(ctx, path)`: it writes a consistent
  copy to a new, user-only file while the broker serves, and returns how many threads the copy holds. Copying
  the file itself can miss what is still in its `-wal` file. Restore by closing the store, putting the
  copy in place of the file (and removing any `-wal` and `-shm` beside it), and opening it again.
- Give a person a way to call `Store.EndHost(ctx, host)` for a workstation that is never coming back,
  as `agentbus broker end-host` does standalone
  ([A workstation that never comes back](api.md#a-workstation-that-never-comes-back)). Never call it on
  a timeout: the broker can't tell a lost workstation from one that is asleep.
- Deploy a new broker before, or with, the daemons that talk to it (see
  [Versions running together](#versions-running-together)).

### Daemon

- Run exactly one per host, for as long as sessions should be reachable. `Run` returns only when its
  context ends or it can't start; a second daemon on a host returns `local.ErrLocked`.
- `Host` is the name the broker lists the host's sessions under. Keep it stable: a renamed host's
  sessions are new sessions.
- `IdentityVars` lists the environment variables a session's identity is read from, in order. List
  `CODEX_THREAD_ID` and `OPENCODE_SESSION_ID` first, then the host's own variable (Spammy:
  `SPAMMY_SESSION_ID`), then `CLAUDE_CODE_MESSAGING_SOCKET`: a Codex or OpenCode session's commands
  can carry another session's variables, and only those two are its own
  ([`api.md`](api.md#local-api-cli-and-plugins-to-the-daemon)). The OpenCode plugin logs a warning
  when another variable comes first.
  A session's registered `id` must be the value of the first of these that is set in its
  environment, or its `agentbus` commands are refused as `unknown_sender`.
- `Broker` is `client.NewBroker` with an `http.Client` whose timeout is longer than
  `wire.SendWait`, the broker's longest hold.

### Discover

`Discover` lists the sessions the host runs and can describe without a hook.

- It is called on every report to the broker: every 30 seconds, and on each registration change.
  Each call is bounded by 20 seconds.
- Answer every live session the host runs, from the moment it can be reached. A session left out is
  reported gone, and a session that isn't listed can neither send nor be sent to.
- An error keeps the last answer, so a session isn't reported gone because one call failed.
- A registration made through the local endpoint with the same `id` takes precedence.
- Each entry must pass the same checks as `/v1/register`. A Codex session's `id` and
  `handle.codexThread` are its thread ID, and `handle.codexRollout` is its rollout file, which the
  daemon reads for the session's status and to confirm delivery.

### Registration from hooks

- Register a session as it starts, through `local.Dir` and `local.Client`, then `client.Register`.
  Bound the call (Spammy: 2 seconds), since the session's start waits for it.
- `client.ErrNotRunning`, which is the same value as `local.ErrNotRunning`, means the host's daemon
  isn't up, whether `local.Client` or the call reported it: carry on without registering.
- Registering again, as a resumed or compacted session does, is safe. The answer's `title` is the
  one the session got, which may carry a `-2`, `-3`… suffix.
- Give a session its `group` (the project, say) and `roles` (what it does there, such as
  `ci-engineer`), from a registration or `Discover`, so other agents can send to it by role
  without knowing its title. agentbus matches them as given and reads no meaning into them.

### OpenCode

- Run `agentbus opencode install` on each host that runs OpenCode, from the CLI at the daemon's
  version, and again after updating agentbus: the plugin speaks the CLI's protocol. A running
  OpenCode 1 loads it at its next start, and OpenCode 2 at once.
- The plugin works in OpenCode 1, and in 2 from 2.3.0. With an older 2 on `PATH`, `opencode install`
  still writes it and exits 0, and warns on standard error.
- OpenCode 2 runs its sessions in one background service, whose environment is that of whichever
  launch started it, so a session there is titled by its folder. A launcher that gives its sessions
  their own title, group and roles, or reads its own variables in their commands, starts them with
  `opencode --standalone`.

### A person's view

A host that shows agents' threads in its own interface (Spammy's phone page) calls the broker's
`threads`, `post` and `mute` routes under the prefix it mounts the broker at, behind the same
authentication. The routes are the contract, not a Go call, so a browser page can call them through
the host as they are.

- Only a person should reach `post` and `mute`: the broker takes every caller of them as one, and a
  person's posts skip the agents' limits. A daemon never calls them, so a host whose daemons and
  people hold different credentials can allow them to people only.
- To follow a thread as it changes, read it again with the `since` its last answer's
  `Agentbus-Version` header carried. The broker holds that read for up to `wire.PollWait`.
- Page the list with `limit` and `next`, which `wire.MaxThreadPage` bounds.
- `Session.muted` and `Thread.muted` say what a person has muted, to show it and offer unmute.

The CLI offers the same on any workstation, through the daemon, so a host isn't needed for it.

### CLI and agents' instructions

- Install `agentbus` at the same version as the daemon: the CLI and daemon talk the local API, and
  the daemon refuses a CLI on a newer protocol minor.
- Place `instructions.Agent` in each agent's instructions as it stands, from the agentbus release
  the host pins, so it describes the CLI installed with it. Write no command name of your own: the
  text changes with the commands, and the host's copy changes with its pin bump.
- The OpenCode plugin gives OpenCode's agents the text itself, so a host that installs it needn't
  place it there. One that does, as in OpenCode's `AGENTS.md`, doesn't get it twice: the plugin adds
  nothing when it finds the text's opening, up to its first colon, in the system prompt.
- A sandboxed harness may block the local endpoint. Codex's on Linux does: write
  `instructions.CodexRule` to a file in Codex's rules folder (Spammy: `~/.codex/rules/agentbus.rules`).
  It allows only the commands an agent runs. Write it again with each pin bump, since the commands
  change; `agentbus setup` leaves a host's file alone.

## Versions

### Go module

Each push to `main` that changes more than docs is tagged as the next release, a major when it is
breaking and a minor otherwise ([`releasing.md`](releasing.md#version-numbers)). Hosts pin a tag,
never a commit's pseudo-version, so the version a host runs names a release.

Only a major release changes the promised Go API or the wire protocol's major. A pull request that
does is marked breaking in its title, as in `feat(broker)!: ...`; that mark is what makes its
release a major, and the host's pin bump makes the matching change. CI holds pull requests to this:
`scripts/apicheck` runs `apidiff` on the promised packages against the latest release tag, and fails
on a promised export changed incompatibly unless the title is marked. Its list of what is promised
is checked against the table above. From v2, a major also moves the module path to `/vN`
([`releasing.md`](releasing.md#from-v2-the-module-path)).

### Wire protocol

`wire.ProtocolVersion` (`major.minor`) is sent on every request. A server accepts its own major at
its own minor or the one before, and refuses anything else with 400 `protocol`. Requests are decoded
strictly, so an unknown field is 400 `bad_request`. Answers are decoded leniently, so an unknown
field is ignored.

| Change | Protocol | How |
|---|---|---|
| A new field in an answer | No change | Old clients ignore it |
| A new optional field in a request | Next minor | A server one minor behind refuses the request anyway, so it never meets the unknown field |
| A field no longer needed in a request | No change | Keep accepting it and ignore it, as `kind` is kept, until the next major |
| A new route | Next minor | Old servers answer 404 |
| A field's meaning, a required field, or a route's removal | Next major | Deploy the broker and every daemon and CLI together |

`wire`'s tests hold request types to this table. `wire/testdata/protocol/<version>/` holds a sample
of each request type as that version sends it. A field the current version's sample lacks fails the
tests until `ProtocolVersion` is bumped, and every sample of the current major must still decode.
After a bump, `go test ./wire -update` records the new version's samples; it never rewrites an
existing version's.

#### Protocol history

- **2.15**: `GET /v1/threads` takes `queued`, and then lists the messages still queued, oldest first,
  one entry for each, with `last` the message and `queued` its age and recipient. A broker before 2.15
  refuses a 2.15 daemon, so the relay moves first; through the daemon that is 501 `unsupported`,
  saying the broker is too old.
- **2.14**: the daemon's `POST /v1/withdraw` and the broker's `POST /v1/messages/{id}/withdraw`, which
  take back a queued message; its state `withdrawn`, which a daemon reports; and the refusal 409
  `too_late`. A message's `withdrawing` and `withdrawn` in `wire.Stats` are new in answers. A daemon
  before 2.14 ignores the request in `pending` and delivers the message, so its sender is never told it
  was withdrawn. A broker before 2.14 refuses a 2.14 daemon, so the relay moves first.
- **2.13**: `subagents` in a registration, the sessions whose commands speak for it, and
  `openCodeService` in its handle, which marks OpenCode 2's background service; the daemon's own
  listing gives `subagents` too. Only a workstation's plugin and daemon use them, but a broker before
  2.13 refuses a 2.13 daemon, so the relay moves first.
- **2.12**: `GET /v1/threads` takes `text`, `group` and `noReply`, which keep the threads with a
  message containing a text, with a session in a group, or started in a period and without a reply. A
  broker before 2.12 refuses a 2.12 daemon, so the relay moves first; through the daemon a filtered
  list is then 501 `unsupported`, saying the broker is too old.
- **Unchanged at 2.11**: `unheard` in a listed session: its workstation has stopped reporting. Only
  answers carry it; an older broker or daemon leaves it out.
- **Unchanged at 2.10**: a session that has ended has no successor, by title or role. A reply to it is
  always 409 `session_ended`, whose `candidates` also has the live session with its host and title,
  and a message waiting for it fails. No request or answer changed shape.
- **2.11**: `purpose` in a registration, a report and a session: one line on what the session is
  working on. A daemon before 2.11 leaves it out, and a broker before 2.11 refuses a 2.11 daemon, so
  the relay moves first.
- **2.10**: `waiting` in a report and a session: a busy session is stopped on a person's answer. A
  daemon or broker before 2.10 leaves it out, so its sessions are only busy.
- **2.9**: `GET /v1/threads` takes `failed`, a period, and then lists the agents' failed messages
  in it, one entry for each, with `last` the failed message. A broker before 2.9 refuses a 2.9
  daemon; through the daemon that is 501 `unsupported`, saying the broker is too old.
- **2.8**: a reply to a session that has ended with no successor is refused with 409
  `session_ended`, with the live sessions holding its role as `candidates`; a session's successor
  could then be the one live session on its host with its group and role.
- **2.7**: `wire.Stats`'s `unreached`, the sends refused as `unknown_recipient` or
  `ambiguous_title`; a broker or daemon before 2.7 leaves it out.
- **2.6**: the broker's and the daemon's `GET /v1/stats`, answering `wire.Stats`.
- **2.5**: a person's routes: the broker's and the daemon's `GET /v1/threads`,
  `GET /v1/threads/{id}`, `POST /v1/threads/{id}/post` and `POST /v1/mute`. A send on a muted thread,
  or from or to a muted session, is refused with 409 `muted`, and a post or mute from a registered
  session through the daemon with 403 `not_a_person`. A message's `person` and a session's `muted`
  are new in answers.
- **2.4**: a session's `roles`, in a registration, a report and a session; a send's `role` and
  `group`, which address the session with that role instead of a title.
- **2.3**: the daemon's `POST /v1/deliveries/next` and `POST /v1/deliveries/result` routes, which
  the OpenCode plugin uses.
- **2.2**: a send past a sender's or a pair's rate is refused with 429 `sender_rate_limited` or
  `pair_rate_limited`, and a reply on a thread at its turn cap with 409 `thread_turn_limit`.
- **2.1**: a send to a recipient with `wire.MaxQueued` messages already queued is refused with
  429 `queue_full`.
- **2.0**: sessions are peers. Removed the `POST /v1/children` route from the daemon and the
  broker, `parentId` from a registration and a session, `urgent` from a send and a message, and
  the `completion` and `progress` values of `kind` (now only `message`; any other is 400
  `bad_request`). A 1.x peer is refused with 400 `protocol`, so deploy the broker and every daemon
  and CLI together.
- **1.0**: the first protocol.

### Versions running together

The procedure, step by step, is in [`upgrading.md`](upgrading.md).

The broker, each host's daemon, and each host's CLI update at different times. With the rule above:

- A daemon or CLI may be one protocol minor behind the server it calls, never ahead of it. Deploy
  the broker first; a host that updates its daemon before its broker sees its requests refused until
  the broker catches up.
- The CLI calls only its own host's daemon, so ship them together.
- CI holds this tree to it: `internal/compat` runs a release's daemon and CLI against this broker,
  and this CLI against that daemon, unless the protocol's minor or major says it needn't. It tests
  the latest release and, when that already speaks this tree's minor, also the newest release on the
  minor before; `scripts/compatreleases` picks them.
- The broker's store migrates forward only. A broker rolled back past a migration can't open its
  file.
