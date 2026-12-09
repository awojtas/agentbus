# Contracts

The types are in [`wire/wire.go`](../wire/wire.go). JSON field names are camelCase.

## Local endpoint

The daemon serves HTTP on its host's local endpoint (package `local`):

| | Linux and WSL | Windows |
|---|---|---|
| Directory | `$XDG_RUNTIME_DIR/agentbus`, or `agentbus-<uid>` in the temp directory when that's unset; mode 0700 | `%LOCALAPPDATA%\agentbus`, with a protected DACL granting the current user only |
| Socket | `agentbus.sock` in that directory | The same, as `AF_UNIX` |
| Loopback fallback | Not used | `127.0.0.1` on a random port; `endpoint.json` in the directory holds `{"url", "token"}`, and each request carries `Authorization: Bearer <token>` |

A loopback request without the right token is 401 `unauthorized`. The fallback is for clients that can't open a Unix socket (the OpenCode plugin, if Bun can't on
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
(`<pid>.sock`), since the hook's parent process is a shell.

`/v1/send`:

- `to` is a title, or `host/title` to pin one. A title more than one live session has is 409
  `ambiguous_title`, with the candidates. An unknown one is 404 `unknown_recipient`.
- `thread` instead of `to` replies on that thread to its other participant; an unknown thread is
  404 `unknown_thread`.
- Text over `wire.MaxText` bytes is 413 `too_large`. A session messaging itself is 400 `self`.
- `id` is the caller's, and a repeated `id` is the same message: the answer is its current state,
  and it isn't delivered twice.
- The answer waits up to `wire.SendWait` for the delivery result. A message still waiting by then
  comes back with state `queued`, and `/v1/inbox` shows its state from then on.

## CLI

`agentbus <command>`; every command takes `--json` to print the answer as JSON.

| Command | Does |
|---|---|
| `list` | Every session: host/title, harness, status |
| `send <to> <text>` | Starts a thread. Text `-` reads standard input |
| `reply <thread> <text>` | Replies on a thread |
| `inbox [--limit N]` | The caller's recent messages and their states |
| `register --harness H [--title T] [--group G] [--parent P] [handle flags]` | Registers the calling session; hooks run it |
| `children` | The caller's children, their last completion and latest progress |

Exit codes: 0 done; 1 refused (the error's message, and for `ambiguous_title` the candidates, on
standard error); 2 usage; 3 the daemon isn't running.

Not in phase 1: `--urgent`, and the routing of completion and progress messages to a sender's
parent, which arrive with completion routing in phase 3. Until then a completion needs an explicit
`to` or `thread`.

## Broker store

`broker.Store` keeps sessions, threads and messages in SQLite, migrated forward on open. It never
stores a session's handle. An unknown session or message ID is `not_found`. A thread has exactly two participants, fixed by its first message.
