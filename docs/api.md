# Contracts

The types are in [`wire/wire.go`](../wire/wire.go). JSON field names are camelCase.

## Local endpoint

The daemon serves HTTP on its host's local endpoint (package `internal/endpoint`; hosts reach it through `local`):

| | Linux and WSL | Windows |
|---|---|---|
| Directory | `$XDG_RUNTIME_DIR/agentbus`, or `agentbus-<uid>` in the temp directory when that's unset; mode 0700 | `%LOCALAPPDATA%\agentbus`, with a protected DACL granting the current user only |
| Socket | `agentbus.sock` in that directory | The same, as `AF_UNIX` |
| Loopback fallback | Not used | Also served. `127.0.0.1` on a random port; `endpoint.json` in the directory holds `{"url", "token"}`, and each request carries `Authorization: Bearer <token>` |

A daemon takes `daemon.lock` in that directory before it listens, so two started together can't
both claim the socket; the second exits. Only the daemon listens; every client dials.

On Windows the daemon serves the loopback fallback beside the socket, for the OpenCode plugin: it
runs in Bun, which can't be counted on to open an `AF_UNIX` socket there, so it always uses
loopback on Windows. Go clients dial the socket and fall back to `endpoint.json` when it doesn't
answer. A loopback request without the right token is 401 `unauthorized`.

## Local API (CLI and plugins to the daemon)

Every request carries `Agentbus-Protocol: <major.minor>`. The daemon accepts its own major version at
its own minor or the one before, and otherwise answers 400 with code `protocol`, except at
`GET /v1/config`: that answers whatever protocol the caller sends, in the same shape on every major,
so a CLI the daemon refuses can still read the daemon's protocol and say which side is older. (A
daemon from before this refuses it too; the CLI then reads the protocol from the refusal's message.)
Its `release` is the agentbus release the daemon was built from, read as `agentbus version` reads
the CLI's; a daemon from before it reported one leaves it out.
Errors are a `wire.Error` body with a 4xx or 5xx status.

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
| `POST /v1/withdraw` | `wire.WithdrawRequest` | `wire.Message` ([Withdrawing a message](#withdrawing-a-message)) |
| `POST /v1/inbox` | `wire.InboxRequest` | `[]wire.Message`, newest first |
| `POST /v1/deliveries/next` | `wire.DeliveryPoll` | `wire.Delivery`, or 204 when none came within 25 seconds |
| `POST /v1/deliveries/result` | `wire.DeliveryResult` | 204, or 404 `not_found` when the message isn't waiting on one |
| `GET /v1/threads[?session=S&text=T&group=G&noReply=D&limit=N&before=C]` | | `wire.ThreadPage`, from the broker's route |
| `GET /v1/threads/{id}[?limit=N&since=V]` | | `wire.ThreadView`, from the broker's route |
| `POST /v1/threads/{id}/post` | `wire.PersonPostRequest` | `[]wire.Message` |
| `POST /v1/mute` | `wire.MuteRequest` | 204 |
| `GET /v1/stats[?since=D]` | | `wire.Stats`, from the broker's route; 501 `unsupported` when the broker is too old to give it |

`/v1/register`'s `id` is the session's identity: the first variable in `identityVars` that is set
in the session's environment, so the host lists its own variable (Spammy's `SPAMMY_SESSION_ID`)
before the harnesses' own. For Claude Code, the handle's `pid` is the number in the socket's name
(`<pid>.sock`), or on Windows the process serving the named pipe, since the hook's parent process is a shell. A Codex session's `id` is its thread
(`handle.codexThread`, required), and a host lists `CODEX_THREAD_ID` first: a Codex thread run by
Codex's shared app-server daemon runs its commands in the daemon's environment, which holds the
variables of whichever session started the daemon, and only `CODEX_THREAD_ID` is the thread's own.
An OpenCode session's `id` is its session ID (`handle.openCodeSession`, with `handle.pid` the
OpenCode process's; a message to one registered without it fails), and a host lists `OPENCODE_SESSION_ID` before its own variable for the same
reason: one OpenCode process holds several sessions, all in one environment. OpenCode 2 gives a
subagent's commands the subagent's own ID, so a registration's `subagents` (at most
`wire.MaxSubagents`) lists the IDs that speak for its session as well as its own. A registration
replaces the last one's. `GET /v1/sessions` gives them for the host's own sessions, so the CLI knows
a subagent's caller; the broker never has them.

#### Session IDs

A session has a **local ID**, the `id` it registered with, and a **broker ID**, which the daemon
reports it under and sends and looks up as. They are the same, except for a Claude Code session
whose `id` is its own messaging socket's path (`handle.claudeSocket`). That path holds only a
process ID, which another workstation or a later process can have too, so its broker ID is
`claude-` and a hash of the host's name, the path and when the process started (Linux: field 22 of
`/proc/<pid>/stat`, with the boot's ID; Windows: its creation time; the host and path alone where
that can't be read).

- The local API takes and answers with local IDs for this host's sessions, in every route: a CLI, an
  MCP server or a hook never needs the broker ID. It takes the broker ID too, as another host shows it.
- Every other session shows under its broker ID. One that is also the local ID of a session here, as
  an ended session's from before broker IDs can be, shows as `other:` and the ID, and is named so.
- The same process registering again, as after a resume or compaction, is the same session. Another
  process with the same path is a new one, with none of the old one's threads or queued messages.
- A session with an ID its host gave it, or a Codex or OpenCode one, keeps it whatever its process.
- A session registered with a daemon from before broker IDs keeps its `id` as its broker ID until it ends.

A title is how a session is messaged, so two live sessions on a host can't share one. A
registration whose title another live session on the host already has gets the first free `-2`,
`-3`… after it, and the answer's `title` is the one it got. A registration whose title is free gets
it, whatever suffix the session had before. The daemon remembers the title each session asked for,
and once no other live session on the host holds it, its next sweep gives the session that title
back, as when a restart or `/clear` registers a new session while the old one still counts
as live; until then the session keeps its suffix. Threads follow the session, not its title.
Sessions the host lists (`Config.Discover`) are taken as titled, once cleaned.

A title is one printable line, since it goes in the header of each message the session sends. The
daemon cleans one that isn't, registered or listed by the host, rather than refuse it: each run of
spaces and unprintable characters, such as a line break, becomes one space, with none at either end.
The session is listed and messaged under the cleaned title. One that cleaning makes the same as
another's on the host gets a suffix, as above. A title with nothing printable in it counts as empty:
400 `bad_request` for a registration, and a session the host lists is left out.

A registration's `group` and `roles` are the host's or the session's to choose, such as the project
and `ci-engineer`; agentbus only matches them. A session has at most `wire.MaxRoles` roles, each 1 to
`wire.MaxName` bytes, as its ID, title and group are at most `wire.MaxName`; more is 400 `bad_request`. Its optional
`purpose` says what it is working on, in one printable line of at most `wire.MaxName`, for an agent
choosing whom to message; every session can read it, as it can a title.

Only a workstation's own daemon says its sessions have ended, or a person, for one that
[never comes back](#a-workstation-that-never-comes-back), so one that is switched off leaves them
listed as they last were. When a session ends, each message `held` for it becomes `unconfirmed`,
since nobody can approve it now: its reason says whether it was approved isn't known, because a
receipt goes only to the daemon process that delivered the message. It goes to no other session, and
no longer keeps its thread past the [retention period](embedding.md#broker). A receipt that arrives
later still updates it. A listed session that hasn't ended has `unheard` true when its last report,
`lastSeen`, is over 60 seconds old by the broker's clock, so at least two reports missed. A broker
from before `unheard` leaves it out.

`/v1/send`:

- `to` is a title, or `host/title` to pin one. A title more than one live session has is 409
  `ambiguous_title`, with the candidates. An unknown one is 404 `unknown_recipient`.
- `role` instead of `to` sends to a live session, other than the sender, that has that role, and
  `group` with it narrows that to the sessions in that group. None is 404 `unknown_recipient`. More
  than one is not refused: the broker picks an unmuted one if any is unmuted, then one whose
  workstation is still reporting if any is (not `unheard`), then one
  that isn't stopped on a person if any isn't (not `waiting`, which only Claude Code reports), then
  an `idle` one if any is idle, else from them all; among those, the one with the newest message sent
  or received, those with none last; then the newest registration. The answer's `toHost` and
  `toTitle` name the pick, and `picked` says how many it was picked from (absent when only one had
  the role). A `group` without a `role` is 400 `bad_request`,
  as is giving more than one of `to`, `role` and `thread`.
- `thread` instead of `to` replies on that thread to its other participant; an unknown thread, or one
  the sender isn't in, is 404 `unknown_thread`, and a thread whose other participant has no session
  is 404 `unknown_recipient`.
  A participant that has ended is 409 `session_ended`, even when it was restarted
  ([Broker API](#broker-api-daemon-to-broker)): nothing is stored, and the message names it and the
  live sessions the sender could start a new thread with, which are also the error's `candidates`:
  one with its host and title, and those in its group, on any host, with one of its roles.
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
  and it isn't delivered twice. A send without one is given one by the daemon.
- The answer waits up to `wire.SendWait` for the delivery result. A message still waiting by then
  comes back with state `queued`, and `/v1/inbox` shows its state from then on.
- While the broker doesn't answer (it can't be reached, drops the connection, answers `internal`,
  or something in front of it answers without a `wire.Error`, as a proxy does while it restarts),
  the daemon sends again with the same `id`, backing off, for 20 seconds, so a send made while the
  broker restarts goes through once it's back, once. A refusal is answered at once. Past 20
  seconds it is 502 `internal`: when no attempt can have reached the broker (each connection failed,
  or something in front of it turned the send away with a 4xx or a 503), saying nothing was sent and
  to send it again in a few minutes; otherwise saying the message, by its `id`, may have been sent, to
  check `threads` before sending it again, and how to withdraw it. A proxy's 502 or 504 counts as
  otherwise: it gives those too when the broker took the send and stopped before answering.
  The daemon answers within `wire.SendWait` plus 10 seconds in all, before the CLI stops waiting; a
  send still unanswered then is 502 `internal` too, worded the same way by whether an attempt can
  have reached the broker.
- When the daemon goes away without answering, as in a restart, the CLI's `send`, `reply` and `post`
  (and the MCP tools) post again with the same `id` until a daemon answers, so the message goes through once.
  `unknown_sender` is retried then too, since a daemon listens before it knows the sessions its host
  lists. If no answer settles it within the CLI's 45 seconds in all, the command exits 1, never 3,
  saying the message may have been sent and to check `agentbus threads` before sending it again, with
  a send's or reply's `id` and how to withdraw it. A
  send whose first attempt finds no daemon wasn't sent, and exits 3 at once. `client.Send` and
  `client.Post` don't retry: a host that wants this repeats the call with the same `id`.
- A send on a thread a person has muted, or from or to a session they have muted, is 409 `muted`.

### Withdrawing a message

`/v1/withdraw` takes back a message the caller sent, by its `id`, while it is `queued`. The message may
already be with the recipient's daemon, or in Codex's queue, so only that daemon can say whether it was
in time: the broker marks the message `withdrawing`, hands it out with that mark on `pending`, and
waits up to `wire.SendWait` for the daemon's result.

- `withdrawn`: it never arrives. It isn't a failure: its sender gets no notice, and `stats` counts it
  apart. Asking again gives the same answer.
- 409 `too_late`: it was delivered, is `held` for its recipient's owner, had failed, or is
  `unconfirmed`. The message says which.
- 404 `not_found`: the caller sent no message with that `id`, whether or not another session did. A
  person's post can't be withdrawn.
- Still `queued`, with `withdrawing` true: not settled. The recipient's workstation didn't answer in
  that time, or hasn't reported for 60 seconds, when this is answered at once. The request stands, across
  restarts of the broker and both daemons: the workstation's daemon takes the message back when it
  returns, before delivering anything, unless it had already delivered it. The sender gets no notice of
  which; `inbox` and `thread` show it.

A withdrawn message still counts toward the sending limits.

### A person's routes

A person's routes, `threads`, `post` and `mute`, are passed to the broker's
([A person's threads](#a-persons-threads)). The daemon refuses `post` and `mute` with 403
`not_a_person` when `from` names a session registered on its host, so an agent doesn't post as a
person, and past the limits, by mistake. It is a guard, not a boundary: a caller is what its
environment claims, and one that clears its identity variables passes. Reading threads needs no
identity.

## Broker API (daemon to broker)

The broker's `Server.Handler` serves these routes from `/v1/`; the host mounts it under a prefix
(Spammy's relay: `/bus/`) behind its own authentication, since `Server.Handler` does none; `agentbus broker`
serves it with its own ([Standalone broker](#standalone-broker)). Requests carry
`Agentbus-Protocol` as above. A daemon reports its host's name in the path, as Spammy's listener
does on `/deliveries`, and the broker takes it as given.

| Route | Body | Answer |
|---|---|---|
| `PUT /v1/hosts/{host}/sessions` | `[]wire.Report` | 204. The list is all of the host's sessions: any other live session on it is marked gone. The broker cleans [titles](#local-api-cli-and-plugins-to-the-daemon) as the daemon does, for a daemon from before it did; one left empty refuses the whole list, 400 `bad_request` |
| `GET /v1/hosts/{host}/pending[?since=V]` | | `[]wire.Message`: the host's queued messages, oldest first, with `Agentbus-Version: V` |
| `GET /v1/sessions` | | `[]wire.Session` |
| `POST /v1/send` | `wire.Post` | `wire.Message`, after waiting up to `wire.SendWait` for a result |
| `POST /v1/inbox` | `wire.Lookup` | `[]wire.Message`, newest first |
| `PUT /v1/messages/{id}/state` | `wire.StateUpdate` | 204 |
| `POST /v1/messages/{id}/withdraw` | `wire.Withdrawal` | `wire.Message`, after waiting up to `wire.SendWait` for the recipient's daemon |
| `GET /v1/threads[?session=S&text=T&group=G&noReply=D&limit=N&before=C]` | | `wire.ThreadPage` |
| `GET /v1/threads/{id}[?limit=N&since=V]` | | `wire.ThreadView`, with `Agentbus-Version: V` |
| `POST /v1/threads/{id}/post` | `wire.PersonPost` | `[]wire.Message`, at once |
| `POST /v1/mute` | `wire.Mute` | 204 |
| `GET /v1/stats[?since=D]` | | `wire.Stats` ([Stats](#stats)) |

Every session ID here is a broker ID ([Session IDs](#session-ids)). A thread is between two sessions, `a` and `b`, by ID, and nothing inherits it. A session that
restarts, or runs Claude Code's `/clear`, has a new ID and so is a new session: it starts fresh
threads, even under the same host and title. The broker can't tell a relaunched seat from the next of
a repo's workers, so it never guesses that one session stands for another:

- A `send` on a thread whose other party has ended is refused with 409 `session_ended`
  (`/v1/send` above), naming the live sessions to start a new thread with.
- A message already waiting for a party that then ends is recorded `failed` when its daemon reports
  it so, and goes to no other session.
- A `send` on the thread from any session but its two is 404 `unknown_thread`. Reading isn't limited
  to them: the new session can still read the old one's thread, with the CLI's `thread`.

A thread follows its sessions by ID, not title, so a session whose title changes keeps its threads.

`pending` without `since` answers at once. With `since`, the version the last answer carried, it
waits up to `wire.PollWait` for a send or state change, then answers. The version is an in-memory
counter, so after a broker restart a daemon's `since` doesn't match and the next poll answers at
once.

### Standalone broker

`agentbus broker` is the broker without a host. It keeps `broker.db` and `keys.pem` in the `broker`
folder of agentbus's configuration folder (`os.UserConfigDir()/agentbus`: `~/.config/agentbus`, or
`%APPDATA%\agentbus` on Windows), which is user-only as the local endpoint's directory is.
`keys.pem` holds a 32-byte secret, a self-signed ECDSA P-256 certificate and its key, made on first
use. It serves the routes above at `/v1/` over TLS 1.3, and refuses a request without
`Authorization: Bearer <secret>` with 401 `unauthorized`.

A daemon joins it with a join token: `agentbus1.` and the unpadded base64url of
`{"url", "token", "cert"}`, the broker's `https` URL, the secret in hex, and the SHA-256 of the
certificate's DER in hex. The daemon pins that certificate instead of checking it against a CA, so
its name and expiry don't matter. `agentbus setup` saves the token with the host name in
`daemon.json` in the configuration folder; `agentbus daemon` reads it and runs `daemon.Run` with
`CODEX_THREAD_ID`, `OPENCODE_SESSION_ID` and `CLAUDE_CODE_MESSAGING_SOCKET` as its identity
variables. No other command reads the token.

#### Backing up and restoring

`broker.db` is the broker's whole history, in WAL mode, so copying the file alone can miss what is
still in `broker.db-wal` or catch a write halfway through. `agentbus broker backup <file>`, run as
the user the broker runs as, writes a consistent copy to `<file>` while the broker keeps serving
(`Store.Backup`, SQLite's `VACUUM INTO`), readable by that user only, refuses a `<file>` that
already exists, and prints the copy's path, how many threads it holds, and the path of `keys.pem`,
which it leaves out; `--json` prints `{path, threads, keys}`. When and where to keep copies is the
host's to decide.

A new machine needs three files, in agentbus's configuration folder (`~/.config/agentbus`, or
`$XDG_CONFIG_HOME/agentbus` when that is set; `%APPDATA%\agentbus` on Windows):

| File | What | Copying it |
|---|---|---|
| `broker/broker.db` | The messages | `agentbus broker backup <file>`, as often as you can afford to lose what came since |
| `broker/keys.pem` | The secret and certificate the workstations' token names | Once, and again after changing the secret |
| `broker-setup.json` | The `--keep` and `--url` setup was given | Once, and again after giving either anew |

**Treat `keys.pem` as a password**: anyone holding it can read and send messages, and pose as the
broker. Keep every copy readable by its owner only, and move it over an encrypted channel such as
`scp`. The database copy holds every message, so keep that private too.

##### Restoring on the same machine

1. Stop the broker: `systemctl --user stop agentbus-broker`, or on Windows
   `schtasks /End /TN agentbus-broker`.
2. In the `broker` folder, delete any `broker.db-wal` and `broker.db-shm`, and put the copy in place
   of `broker.db`.
3. Start it: `systemctl --user start agentbus-broker`, or `schtasks /Run /TN agentbus-broker`.

##### Restoring onto a new machine

The files go in place **before** the first `agentbus setup broker`. Without them setup starts an
empty broker with a new secret, which every workstation refuses, and without `broker-setup.json` it
removes at once every restored thread quiet for longer than the default 90 days.

1. If the old machine still runs, stop its broker for good: run `agentbus setup --undo` there, which
   keeps the three files. Two brokers would each take some of the messages.
2. On the new machine, [install](../README.md#running-it-yourself) the release the old broker ran, or
   a newer one: a newer release migrates the copy forward, and an older one refuses it.
3. If the new machine was already a workstation, or `setup broker` has already run on it, run
   `agentbus setup --undo` there, then delete its `broker` folder and `broker-setup.json` if they are
   there.
4. Put the files in place, here from the folder they were copied to. On Linux and WSL:

   ```bash
   dir="${XDG_CONFIG_HOME:-$HOME/.config}/agentbus"
   install -d -m 700 "$dir" "$dir/broker"
   install -m 600 broker-copy.db "$dir/broker/broker.db"
   install -m 600 keys.pem "$dir/broker/keys.pem"
   install -m 600 broker-setup.json "$dir/broker-setup.json"
   ```

   On Windows, in PowerShell (setup then limits the folder to your user):

   ```powershell
   $dir = "$env:APPDATA\agentbus"
   New-Item -ItemType Directory -Force "$dir\broker" | Out-Null
   Copy-Item broker-copy.db "$dir\broker\broker.db"
   Copy-Item keys.pem "$dir\broker\keys.pem"
   Copy-Item broker-setup.json "$dir\broker-setup.json"
   ```

5. Run `agentbus setup broker`. Without a copy of `broker-setup.json`, give it the `--keep` the old
   broker had, or `--keep 0` if you don't know. Give it `--url https://<address>:7300` when
   workstations reach this machine by an address other than its own name or the one in
   `broker-setup.json`. Give it `--host <name>` again if step 3 undid a set-up that had one.
6. Open port 7300 in its firewall and, on Linux, turn lingering on, as for any broker
   ([README](../README.md#running-it-yourself)).
7. See to the workstations, as below, then delete the spare copies of `keys.pem`, except one kept
   safe as the backup.

What each other workstation needs:

- **Nothing**, when `keys.pem` is the old one and the new machine answers at the address the
  workstations joined with: it has the old machine's name, or the name in `--url` now points to it.
  Their daemons reconnect by themselves.
- **`agentbus setup workstation <token>`**, with the token step 5 printed, when either changed: the
  address, or the keys because there was no copy of `keys.pem`. The messages are there either way.

Then, if the old machine died with no `--undo` run there, end its sessions, as below, once
`agentbus list` shows the workstations that are up no longer `not heard from`: until each has reported
to the restored broker, it looks as lost as the dead one.

##### A workstation that never comes back

A machine that died, was wiped, or was renamed with `setup --host` can't say its sessions have ended,
so they stay listed, `not heard from since` its last report. A title that is also on another machine is
then ambiguous, and a message to one of them waits. On the broker's machine, as the user the broker
runs as, with the broker running or stopped:

```bash
agentbus broker end-host <host>
```

`<host>` is the name before the slash in `agentbus list`. It ends the sessions there, and each message
waiting for them is `failed`, so its sender gets a [notice](#daemon) saying why. A `held` one becomes
`unconfirmed`. It is refused for a machine that has reported in the last 60 seconds, and for one with
nothing to end, naming those not heard from.

Don't run it for a machine that is only off or asleep: its messages wait and arrive when it is back.
If it does come back, its sessions are listed again by themselves, but the failed messages stay failed.

##### Moving the broker

1. Install agentbus on the new machine, the same release or a newer one.
2. On the old machine, run `agentbus setup --undo`. It stops the broker, so nothing is written after
   the copy, and keeps its files.
3. There, run `agentbus broker backup broker-copy.db`, which works with the broker stopped, and copy
   `broker-copy.db`, `broker/keys.pem` and `broker-setup.json` to the new machine.
4. Follow [Restoring onto a new machine](#restoring-onto-a-new-machine) from step 3.
5. If the old machine stays a workstation, run `agentbus setup workstation <token>` on it with the
   new broker's token, whatever its address: it had joined its own broker on loopback. Add
   `--host <name>` if it was set up with one.
6. Once the new broker shows the old threads (`agentbus threads`), delete the `broker` folder and
   `broker-setup.json` on the old machine. To go back before then, run `agentbus setup --undo` on the new machine,
   then `agentbus setup --undo` and `agentbus setup broker` on the old one.

### A person's threads

The `threads`, `post` and `mute` routes are for a person watching the agents: a host shows them in
its own interface, and the CLI's `threads`, `thread`, `post`, `mute` and `unmute` call them through
the daemon. The broker takes whoever calls them as a person; the host's authentication is what
stands between them and anyone else. The standalone broker's only authentication is the secret its
daemons hold, so there a person reaches them through the CLI and their workstation's daemon.

- `threads` lists threads, newest activity first, each with its two sessions (`a` started it),
  how many messages it holds, whether it is muted, and its newest message. `session` keeps the
  threads one session is in, named by ID, title or `host/title`, live or gone. A title or
  `host/title` names every session on that host with that title, so a session that restarted or was
  `/clear`ed brings the threads of the sessions it replaced; a name no session has is 404
  `unknown_recipient`, and a title on more than one host is 409 `ambiguous_title`. A page
  holds `limit` threads, 50 when it is 0 or left out and never more than `wire.MaxThreadPage`. A
  page with more after it has `next`, which as `before` gets that page. Every page carries
  `history`, how far back the broker's database goes, as `stats` does ([Stats](#stats)).
  Three more filters combine with each other, `session` and paging:
  - `text` keeps the threads with a message containing it, the newest or not, a person's included.
    Case is ignored for ASCII letters only, so `café` doesn't find `CAFÉ`, and `%` and `_` stand for
    themselves. Text over `wire.MaxSearch` bytes, or that isn't valid UTF-8, is 400 `bad_request`.
  - `group` keeps the threads where either session, ended or not, is in that group, by the group the
    broker holds for it now.
  - `noReply`, a period as a Go duration such as `72h` (empty is `24h`, as for `stats`), keeps the
    threads started in the period that have no reply: exactly those `stats` counts as `unanswered`. `last`
    has the newest message's state. A period that doesn't parse or isn't positive is 400 `bad_request`.

  Through the daemon, a broker too old for these three (before 2.12) is 501 `unsupported`, saying so.

  With `failed`, a period as a Go duration such as `72h` (empty is `24h`, as for `stats`), it lists
  instead the agents' messages sent in the period that are now `failed`, newest first: the ones
  `stats` counts as `failed`, so not those a mute failed, nor a person's posts. Each is an entry of
  its own, the thread with `last` the failed message rather than its newest, so a thread with
  several appears once for each and a thread whose newest message is fine still appears. `session`,
  `limit` and `before` work as without it; `text`, `group` or `noReply` with it is 400
  `bad_request`. A period that doesn't parse or isn't positive is 400
  `bad_request`. Through the daemon, a broker that refuses the daemon's protocol as newer than its
  own (before 2.9), or answers with entries that aren't failed, is 501 `unsupported`, saying the
  broker is too old for `threads --failed`.

  With `queued=true` it lists instead every message still `queued`, oldest first, whenever it was
  sent, a person's posts included, which `stats` doesn't count. One `held` for its recipient's owner
  isn't listed. Each is an entry of its own, as with `failed`, with `queued` beside `last`:
  `ageSeconds`, how long it has waited by the broker's clock, and `recipient`, the `wire.Session` it
  waits for, whose `status`, `waiting`, `unheard` and `lastSeen` say why. `session`, either of the
  thread's two, and `limit` work as without it, and `before` gets the page of newer ones. `text`,
  `group`, `noReply` or `failed` with it, or another value, is 400 `bad_request`. Through the daemon,
  a broker too old for it (before 2.15) is 501 `unsupported`, saying so.
- `threads/{id}` is one thread and its newest `limit` messages, oldest first, with their states; 0
  or none is `wire.MaxThreadPage`. `since` holds it as on `pending`, so a page can wait for the
  thread to change without polling. An unknown thread is 404 `unknown_thread`.
- `post` is a person's message into the thread, to the session `to` names (its ID, title or
  `host/title`, which must be one of the thread's two) or, without `to`, one to each. A post to a
  session that has ended is 409 `session_ended`, as on `send`; without `to`, that is only when both
  have, and otherwise the ended one's message is stored as `failed`. Each is
  queued and delivered like an agent's, with `person: true`, no `from` and `fromTitle` `person`;
  with both, their IDs are the post's `id` with `-1` and `-2`, in the order of `a` and `b`. A
  repeated `id` is the same post. The recipient reads it marked as from a person, and its reply on
  the thread goes to the other agent, not to the person, who reads the thread. A post skips the
  rate limits and mutes, and doesn't count toward the thread's turn cap, but is still refused with
  `too_large` and `queue_full`. `to` naming neither session is 404 `unknown_recipient`.
  The daemon doesn't retry a post the broker doesn't answer: it is 502 `internal`, saying it may have
  been sent and to check `threads` unless it can't have reached the broker.
- `mute` mutes, or with `muted: false` unmutes, exactly one of `thread` and `session` (named as for
  `threads`). From then on an agent's send on the thread, or from or to the session, is 409
  `muted`, so a muted session's threads take no agent's sends either, though each thread's own
  `muted` stays as it was; unmuting lets sends through again. A mute follows the session across a
  restart or `/clear`: by title or `host/title` it acts on every session the title has been on its
  host, as for `threads`, and a session that takes an ended one's place, with its host and title,
  starts as muted as it was. By ID it acts on that one session, and a session that takes its place
  later starts as muted as it is.
  Muting fails the agents' messages still queued on it, with the reason that a person muted it; one
  a daemon has already taken may still arrive. A muted session's `muted` is set in `/v1/sessions`,
  and a thread's in `threads`.

### Stats

`stats` reports how the agents' messages sent over a period fared, the measures in
[`vision.md`](vision.md#how-well-know). `since` is the period, ending now, as a Go duration such as
`24h`; left out, it is `24h`, and one that doesn't parse or isn't positive is 400 `bad_request`. A
host calls `Store.Stats` for the same report from any start time.

- `since` and `until` are the period counted. A period that reaches before the retention period, or
  before the broker's history, starts there instead, so `since` can be later than asked.
- `history` is how far back the broker's database goes: `since`, when the broker created it, so it
  holds nothing sent earlier. A database created before the broker recorded this has `upgraded:
  true`, and its `since` is when the broker was upgraded, or the oldest message or hour of
  `unreached` sends it holds if that is earlier: the database may be older. A database recreated on
  a new volume, a moved host or after its file was deleted starts its history again, and
  `broker.Open` logs a warning naming the path whenever it creates one. `history` is absent when the broker, or the daemon passing the report on, is from a
  release before it reported one.

- `messages` counts the agents' messages sent in the period by the state each is in now. `failed`
  leaves out `muted`, the ones that failed because a person muted their thread or a session first, and
  `withdrawn`, the ones their senders [took back](#withdrawing-a-message).
- `asks` counts the threads started in the period (`asked`), those that got a reply (`answered`)
  and those with none (`unanswered`). A thread has a reply once its first message's recipient sends
  on it, and the reply time runs from the first message to that reply. A person's post on the
  thread isn't a reply. `replyMedianSeconds` and `replyP90Seconds` (nearest rank) are absent when no
  thread got one.

  No reply isn't the same as an unanswered question. agentbus doesn't read what a message asks for,
  so a status report that needs no reply counts as having none. So does a thread whose first message
  is still queued, failed, was muted or was withdrawn, and one answered on a new thread, which the count can't see.
- `delivery` is how long the agents' messages sent in the period and now `delivered` waited to reach
  a session: `waitMedianSeconds`, `waitP90Seconds` (nearest rank) and `waitLongestSeconds`, all
  absent when nothing was delivered. A wait runs from when the message was sent to when the broker
  first recorded it `delivered`, so it includes the
  time its recipient was busy or its owner held it. A daemon reporting `delivered` again doesn't
  lengthen it. `delivery` itself is absent when the broker, or the daemon passing the report on, is
  from a release before it reported one, and the CLI then prints no `delivery:` line.
- `personMessages` counts the messages a person posted, apart from the agents': a post to both of a
  thread's sessions is two.
- `unreached` counts the agents' sends the broker refused because what they named was no live
  session, `unknown_recipient`, or more than one, `ambiguous_title`: `unknownTitle` and
  `ambiguousTitle` for a send to a title, `unknownRole` and `ambiguousRole` for one to a role. A send
  to a role more than one session has picks one, so `ambiguousRole` counts only what a broker older
  than this rule refused, and is otherwise zero. A
  refused send stores no message, so these count in neither `messages` nor `asks`. They are kept by
  the hour, so a period counts the whole of each hour it overlaps. `unreached` is absent, not zero,
  when the broker, or the daemon passing the report on, is older than protocol 2.7.

The report holds counts and times only: no message's text, and no session's, thread's or role's name.
Through the daemon, a broker that lacks the route, or refuses the daemon's protocol as newer than
its own, is 501 `unsupported`, saying the broker is too old for stats.
Over the same period, `threads` with `failed` lists the messages `failed` counts, and with `noReply`
the threads `unanswered` counts ([A person's threads](#a-persons-threads)). `threads` with `queued`
lists every message still waiting, whatever the period.

## Daemon

`daemon.Run` takes the host's name, its identity variables and a broker client; the host (Spammy's
listener) runs it. It keeps its registrations in `registry.json` in its directory, so a restarted
daemon still reaches sessions registered before it, and every 30 seconds, and on each change, it
reports them to the broker, leaving out any whose process has ended. The file keeps each session's
broker ID and when its process started ([Session IDs](#session-ids)): a process ID that now belongs
to a process started at another time means the session has ended. A delivery that fails because
its session has ended, or isn't registered, reports the host's sessions again before its result, so
the broker knows of the end when it takes the result.

Every message waiting for a session that ended fails with "the session has ended", unless its harness
may already have it. The daemon keeps the broker IDs of the sessions it has reported in `reported.json`
beside `registry.json`, at most 1000, those longest gone dropped first, so it can tell after the session
has left the registry or the host's list, and after a restart. "The session isn't registered on <host>"
is for one it has no record of, or can't tell about because the host hasn't yet listed its sessions.

A host that runs sessions itself can list them with `Config.Discover`, so they need no hook to
register: each report calls it, a session it stops listing is reported gone, and a registration
with the same ID takes precedence. A failed call keeps its last answer. No message is delivered
before the first report, so a restarted daemon knows its discovered sessions first.

Delivery: the daemon long-polls `pending` and keeps one queue per recipient, delivering in order and
one at a time, each only once the recipient is idle. It reports each result with `state`, retrying
until the broker takes or refuses it, or the daemon has stopped; an `internal` error or a non-JSON answer
from something in front of the broker is retried, not taken as a refusal. A message's results go one
at a time, in the order they came, so a `held` that had to be retried never replaces the outcome after
it. A message is remembered until the broker has its result, and for at least an hour, so a poll
answered before the result landed doesn't deliver it twice.

Withdrawing: a message `pending` marks `withdrawing` is taken off its recipient's queue at once, whatever
is ahead of it there, and reported `withdrawn`. One whose delivery has started is withdrawn only up to
the point its harness has it for good; after that the delivery's own result stands:

- Claude Code: until the daemon writes to the session's socket.
- Codex: until a turn starts with it. The daemon removes it with `thread/queue/delete`, but Codex takes
  an item off its queue only after starting its turn, so `deleted` alone doesn't mean it was in time.
  The daemon then watches the rollout for ten seconds, and for as long as it ends in a turn that hasn't
  recorded its message, before it reports `withdrawn`. After ten minutes of such a turn it reports
  `unconfirmed`, since a Codex that died there never records it. A delete Codex never answered, as when
  the app-server exits, is tried again, and a message then gone from the queue is settled the same way,
  even if its session has ended since.
- OpenCode: until a poll is given it, or again once the plugin hands it back.

The daemon keeps the IDs of the messages it has given a harness, and each delivery's latest result, until
the broker has the result, in `handed.json` beside `registry.json`, never a message's text. A daemon
that starts reports the results kept there before it delivers anything. While the broker can't take
them it goes on retrying, and doesn't deliver their messages again. A message kept without a result was
being handed over when a daemon was killed, so it is reported `unconfirmed`, withdrawn or not, rather
than delivered again. For a Codex session that is still running, its queue and rollout are looked at
first. A message in neither may be one a turn is starting with, so it isn't queued again: the daemon
watches the rollout as for a withdrawal, and reports it `delivered` if it shows there and otherwise
`unconfirmed`. An entry is kept for 7 days, and at most 1000 are, the oldest dropped first. A file the
daemon can't read is logged, and it starts with an empty list, so those messages can be delivered twice.

The recipient reads a message as one header line, then its text. From an agent, and from a person:

```
[agent message from dev01/x · thread 58b3823c · reply: agentbus reply 58b3823c "…" · sent 2026-12-22 21:35:49 +00:00 (10m ago)]
[message from a person, who reads this thread · thread 58b3823c · agentbus reply 58b3823c "…" goes to the other agent in it · sent 2026-12-22 21:35:49 +00:00]
```

`sent` is when the broker took the message, in the recipient's host's time zone. The age follows when
the message is handed over a minute or more after that, by the host's clock, so a clock behind the
broker's gives a shorter age or none, never a negative one. A message to Codex waits in Codex's
queue with its text already written, so its age is a lower bound, `(over 8m ago)`, which the daemon
raises while the message waits.

The daemon delivers to Claude Code, Codex and OpenCode; a message to any other harness fails with
the reason.

Stopping: a daemon told to stop starts no more deliveries and has 5 seconds in all to answer the
local API's open requests and report the results it has. A message already written in full to Claude
Code still gets its 3 seconds for a receipt (below), and is reported as it would have been without the
stop: `delivered` when none comes, `held` or `failed` when one says so. It is reported `unconfirmed` if
the stop cut it off part-way, or if that takes longer than 4 of the 5 seconds, as when Claude Code is
slow to read it. So is a message taken by an OpenCode poll and not yet answered for. The next daemon
then doesn't deliver it again, and a sender being followed gets a notice. One not handed over yet stays
`queued` for the next daemon, as does one waiting in Codex's queue, which the next daemon finds there.
The next daemon reports, from `handed.json` (above), the results the broker didn't take in those 5
seconds, as when it can't be reached. That file covers a daemon that is killed too.

Follow-up: a send by one of the host's sessions that answers `queued` or `held` is followed, so its
sender hears if it then fails, or is still waiting half an hour later. The daemon reads each followed
send's thread from the broker every 15 seconds for the first hour, then every 5 minutes. One that ends
`delivered` is dropped quietly; one that ends `failed` or `unconfirmed` gives its sender a notice, put
on the sender's delivery queue like a message and framed as from agentbus rather than a session
(`[agentbus notice …]`, and `from-name="agentbus"` in Claude Code): to whom, on which thread, the
reason, and that it can resend to another session or ask its person. A `held` send is followed because
its recipient's owner may still deny it, which ends `failed`, or its recipient may end first, which
leaves it `unconfirmed`; one still held when following ends gets no notice, since it hasn't failed.

One still `queued` 30 minutes after it was sent gives its sender one notice that it is, naming the
message, its recipient and its thread, with the reason and the `agentbus withdraw` command in the words
of [a queued send](#a-queued-send). It is still followed, so a later failure gives its own notice. No
such notice goes out once the sender has asked to withdraw the message, and one a busy sender hasn't
taken is dropped when the message is no longer waiting.

A notice isn't a message: the broker never sees it, it is in no thread and counts toward no limit, it
never leaves the host, and one that can't be delivered gets no notice of its own. A notice's ID starts
with `agentbus-notice:`, so the daemon refuses a send whose ID does.

Followed sends are kept in `followed.json` beside `registry.json`: each one's ID, thread and expiry,
and whether its sender has been told it is still waiting, never its text. A send stays there until it
is delivered or withdrawn, the notice of its failure has been given, or it fails and its sender has
ended, so a restarted daemon goes on following it and gives a notice a busy sender hadn't taken. A
sender that ends and is back under the same ID before the failure still gets one, and one back while
the message still waits is told that. A notice the sender's harness refuses while the sender is still
running is tried again every 5 minutes, 3 times in all. A file the daemon can't read is logged, and it
starts with an empty list. Each send is followed for 7 days, then dropped without a notice. The daemon
follows at most 100 sends at once: a send past that goes out as usual but isn't followed, so its sender
gets no notice, and its outcome is only in the sender's `inbox`. A daemon killed as a notice is
delivered can give it twice.

Claude Code: the daemon reads the session's status from `sessions/<pid>.json` in Claude Code's
configuration directory (`$CLAUDE_CONFIG_DIR` or `~/.claude`). `idle` and `shell` (at its prompt
with background shells running) count as idle, since Claude Code runs a message as a turn in both;
`busy`, `waiting` and any other status count as busy, and `waiting` (a permission or input prompt)
is also reported as the session's `waiting`. It writes to its messaging socket as Spammy's [Delivery](https://github.com/awojtas/spammy-agent/blob/main/docs/inter-agent-messaging.md#delivery)
describes, claiming no permission mode. It listens for receipts on `cc-socks/<its pid>.sock` in
`$XDG_RUNTIME_DIR` (or `claude-<pid>.sock` in its own directory without one), since Claude Code
writes a receipt only to the process that sent the message. A held receipt within 3 seconds makes
the answer `held`, and a later receipt updates it; no receipt means delivered. The message's `msg_id`
is a UUID derived from its ID, since Claude Code leaves any other kind of ID out of its receipts.

On native Windows both sockets are named pipes, `\\.\pipe\LOCAL\cc-msg-<32 hex digits>`, and three
things differ (seen with Claude Code 2.1.357 and 2.1.358):

- Claude Code checks the token, and closes the pipe on one it doesn't know, which fails the message.
  The daemon sends the `peerToken` from the session's key file,
  `sessions/<pid>.<SHA-256 of the lower-cased pipe name>.key`, and fails the message if it can't read
  it. Claude Code also accepts the session's `CLAUDE_CODE_MESSAGING_TOKEN`, but takes a message sent
  with it as the session's own, so a session that bypasses permission prompts would run it instead of
  holding it for its person.
- It leaves the pipe open after reading a message, so the daemon doesn't wait for it to close.
- It sends receipts only to a pipe with a key file, so the daemon keeps one for its own in Claude
  Code's `sessions` folder, named the same way, and removes it when it stops. Claude Code clears one
  a killed daemon left. If the daemon can't write it, messages still arrive but a held one shows as
  delivered.

Codex: the daemon starts its own `codex app-server` (embedded, with hooks and notify off) and calls
`thread/queue/add`. Codex keeps the queue on disk and starts a turn with the message once the
thread's current turn ends, never during one, whether the thread runs in its TUI or in Codex's
shared daemon. The message's `clientUserMessageId` is a UUID derived from its ID, and delivered
means the thread's rollout records a user message carrying it. Before queueing, the daemon looks for
that ID in the rollout and in the queue (`thread/queue/list`), so a message a stopped daemon left
queued isn't queued twice, and one a turn was starting with isn't queued again ([Daemon](#daemon)).
While it waits, the daemon rewrites its text with its age (`thread/queue/update`) a minute after it was
sent, then each time that age doubles, at most an hour apart. A rewrite keeps the ID and the place in
the queue. Codex refuses one that comes after the turn has taken the message, which then reads with its
last bound.

Codex may have a message whose `thread/queue/add` it never answered, as when the app-server exits or 45
seconds pass, and one an earlier daemon handed over when the app-server can't be asked about it. Such a
message stays `queued`, never `failed`: the daemon goes on watching the rollout, and looks for it on the
queue again after 15 seconds, then at intervals that double up to 5 minutes, or at once when its sender
withdraws it. Found there, it is waited for like any other. In neither place, it is `unconfirmed` once the
rollout has been watched as for a withdrawal. One Codex refuses, or was never given because the
app-server didn't get that far, fails with the reason.

A session that stops being listed, whose process ends or whose Codex moves to another thread, has its
waiting message taken back off the queue (`thread/queue/delete`), so it can't surface when the thread is
next resumed. A turn may already have it, so the daemon watches the rollout as it does for a withdrawal
([Daemon](#daemon)): the message is `delivered` if it shows there, and otherwise fails with "the session
has ended". It is `unconfirmed` when that can't be told, as when the session registered no rollout, the
daemon stops meanwhile, or the app-server didn't confirm taking it off the queue. The session's status
is read from the end of its rollout: busy after a `task_started` event, idle after `task_complete` or
`turn_aborted`.

OpenCode: agentbus's plugin, installed by `agentbus opencode install`, delivers. One file serves
OpenCode 1 and, from 2.3.0, OpenCode 2, where [some things differ](#opencode-2). An OpenCode 1 before
1.3.4 logs an error for the part meant for version 2, and runs the rest. OpenCode loads
it once per process, and one process holds several sessions, so the plugin learns them from events:
it registers each top-level session as OpenCode reports it, under `AGENTBUS_TITLE` when it is set
where OpenCode was started, otherwise the name of the session's folder, and unregisters a deleted
one. Its `shell.env` hook gives each command `OPENCODE_SESSION_ID`, the top-level session's ID even
in a subagent's session. Its `experimental.chat.system.transform` hook adds `instructions.Agent` to
the system prompt of each request, since OpenCode builds that afresh each time. It adds nothing when
the prompt already holds the text, in any release's wording, as when a host placed it in OpenCode's
`AGENTS.md`; in a subagent's session, which would never see a reply; or when OpenCode gives no
session ID. It long-polls `/v1/deliveries/next` with its
process's ID and the sessions idle now, which also sets their status (a registered session it leaves
out is busy). The daemon hands each message to one poll only, and only to one that lists its
recipient as idle, as the text the other harnesses get. The plugin prompts the session with
`promptAsync` and reports the result: `delivered`; `failed` with OpenCode's error, since
`promptAsync` answers `{error}` rather than throwing; or `queued` when the session stopped being idle,
which offers the message again. A message handed out that gets no result within 30 seconds is
`unconfirmed`. One not yet handed out fails with "the session has ended" once its session is
unregistered or its process ends. The plugin never throws into OpenCode, which shows a plugin's errors
on the TUI's screen; it logs to `agentbus-plugin.log` in OpenCode's log folder instead, and warns
there when the host reads an identity variable before `OPENCODE_SESSION_ID`. It ships in the
binary, so it matches the CLI, and OpenCode doesn't fetch it from npm on its first launch.

#### OpenCode 2

Seen with OpenCode 2.6.7 on Linux and native Windows, and 2.3.0 on Linux. The plugin's part for
version 2 is its default export's `setup`, and it uses nothing OpenCode marks experimental.

- **Identity.** OpenCode sets `OPENCODE_SESSION_ID` on each command itself, after any plugin, to the
  session running it. A subagent has its own, so the plugin adds it to its top-level session's
  `subagents` before its first command runs (the `execute.before` tool hook), waiting at most 3
  seconds for the daemon.
- **Delivery.** `session.prompt` with `delivery: "queue"`, which waits for a turn that has just begun,
  and an ID made from the message's. OpenCode takes an ID once, so a message handed out twice runs
  one turn.
- **Idle, busy or ended.** The session events, and before each poll `session.get` for every session,
  since an event is missed while no folder's plugins are loaded.
- **Instructions.** The `context` session hook, under the same conditions as version 1's.
- **The background service.** Unless started with `--standalone`, every OpenCode 2 on a workstation
  shares one, which outlives them and has the environment of whichever launch started it. So there:
  - The plugin ignores `AGENTBUS_TITLE`, `AGENTBUS_GROUP` and `AGENTBUS_ROLES`; a session is titled by
    its folder. With `--standalone` they are read as in version 1.
  - Closing the TUI doesn't end a session. It leaves the list when it is deleted or archived, or after
    3 days without a turn, and is back with its next turn.
  - OpenCode unloads a folder's plugins an hour after its last use. The plugin goes on polling, and
    its prompt loads the folder again.
  - When the service stops, its sessions are listed as busy for a minute, so messages wait. The
    plugin keeps their IDs in OpenCode's plugin storage and registers them again once a folder is
    opened in the new service, as a TUI left open does. Past the minute they have ended, until then.
  - On Windows, a service first started in an SSH login stops when that login ends, since the SSH
    server ends what it started.

## CLI

`agentbus <command>`; every command takes `--json` to print the answer as JSON.

| Command | Does |
|---|---|
| `list [--all] [--role R] [--group G]` | The sessions that can be messaged: host/title, harness, status, group and roles, with the caller marked `(you)`, then its purpose if it has one. A busy session stopped on a person's answer (Claude Code only) is `busy, waiting on a person`; with `--json` its `status` is `busy` and `waiting` is true. A session whose workstation has stopped reporting has its last status and when it was last heard from, `idle, not heard from since 2026-12-20 12:59`; with `--json` its `status` is unchanged and `unheard` is true. A session a person has muted has `muted` after its status, `idle, muted`, until `unmute --session` lifts it. `--all` adds the sessions that have ended; `--role` and `--group` keep those that have them |
| `send <to> <text>` | Starts a thread. Text `-` reads standard input. A `to` no session has (404 `unknown_recipient`) is refused with up to three live sessions, other than the caller, whose `host/title` is closest to it, under `the closest live sessions:`, or with none when nothing is close; `--json` puts them in the error's `candidates`. Closest: has every word of `to`, or is within one edit per five characters of it; nearest by edit distance first. A `to` with a slash is compared with `host/title`, otherwise with the title. A title more than one live session has (409 `ambiguous_title`) is refused with those sessions, under `the matching live sessions:`. A session listed in a refusal whose workstation has stopped reporting has when it was last heard from after it, `host2/bob, not heard from since 2026-12-20 12:59`. Either refusal ends, below any sessions, with `not sent: <why>`. One that answers `queued` prints [why](#a-queued-send) above the `sent` line |
| `send --role R [--group G] <text>` | Starts a thread with a session that has role R, in group G when given. When more than one does, the broker picks one (`/v1/send`). No session having it is refused with `not sent: <why>`. The `sent` line ends with the recipient, and how many it was picked from when there was a choice: `sent <id> · thread <t> · <state> · to <host>/<title> (picked from N by role)`; the MCP `send` tool answers the same |
| `reply <thread> <text>` | Replies on a thread, to the other session. One whose other session has ended is refused (`session_ended`, exit 1) with a message naming it and the live sessions with its title or its role, to start a new thread with instead; the MCP `reply` tool answers the same. One whose other participant has no session (404 `unknown_recipient`) is refused with `not sent: <why>`. One that answers `queued` prints [why](#a-queued-send) above the `sent` line |
| `withdraw <message>` | Takes back a message the caller sent that is still queued, by the ID `send` printed ([Withdrawing a message](#withdrawing-a-message)). Prints `withdrawn <id> · thread <t> · <host>/<title> never gets it` and exits 0 only when that is certain. Too late, or not the caller's, is refused (exit 1). When the recipient's workstation doesn't answer it says on standard error that the request stands, ends with `not withdrawn yet: <id> · thread <t> · queued, withdrawal asked for`, and exits 1; `--json` then still prints the `wire.Message` |
| `inbox [--limit N]` | The caller's recent messages, newest first: each one's thread, time, sender and recipient, state (and why, when it failed, or its ID while it is queued), and first line, cut short. `thread` shows them in full |
| `register --harness H [--title T] [--group G] [--role R]... [--purpose P] [handle flags]` | Registers the calling session; hooks run it. The title defaults to `AGENTBUS_TITLE` when it is set and not empty, otherwise the name of the working folder. `--role` repeats for each role |
| `opencode install` | Writes the OpenCode plugin to `agentbus.js` in OpenCode's global plugins folder (`$XDG_CONFIG_HOME/opencode/plugins`, or `~/.config/opencode/plugins`, on Windows too) and prints its path; OpenCode 1 loads it when it next starts, and OpenCode 2 at once. When the `opencode` on `PATH` is a version 2 before 2.3.0, which it doesn't work in, it still writes it, exits 0 and warns on standard error; `--json` prints `{path, warning}`, `warning` absent otherwise. Doesn't need the daemon |
| `mcp` | Serves `list`, `send`, `reply`, `withdraw`, `inbox`, `thread` and `threads` as MCP tools over standard input and output ([MCP server](#mcp-server)) |
| `setup`, `setup broker [--keep 90d] [--url URL]`, `setup workstation <token>`, `setup --undo` | Sets this machine up as the broker or a workstation, doing only what isn't done yet, or with `--undo` removes everything it set up ([Setup](#setup)) |
| `hook claude\|codex` | What setup's hooks run, reading the hook's input from standard input ([Setup](#setup)). Exits 0 whatever happens |
| `status` | Whether this session can send and receive, checked in order and stopping at the first failure: the daemon answers (not running, or a sandbox blocks it), its host, release and protocol next to the CLI's (`unknown` for a daemon too old to report its release), the daemon reaches the broker (listing sessions succeeds), and this session is registered, as which `host/title` (the same lookup `list` uses for `(you)`). A failure ends with one line on standard error saying what to fix. Once the broker answers it adds where the broker's history starts (`broker   reachable, history since 2026-12-20 12:59`). `--json` prints one object, `{ok, host, daemonRelease, daemonProtocol, cliRelease, cliProtocol, broker, brokerHistory, session, problem}`, without `daemonRelease` or `brokerHistory` when the daemon or broker doesn't report it, on success or failure. Exits 0 when every check passes, 3 when the daemon isn't running, 1 otherwise |
| `broker [--listen ADDR] [--keep 90d] [--log FILE]` | Runs the standalone broker (below) until interrupted, on `:7300` by default; the service setup installs runs it. `--keep` is how long it keeps a thread after the thread's last message, in days (`90d`, the default) or as a Go duration (`720h`); a thread quiet that long is removed, and `0` keeps everything. A host embedding the broker sets the period with `Store.SetRetention`. `--log` appends its log to a file instead of standard error; on Windows it also lets go of the console, as the logon task needs |
| `broker backup <file>` | Writes a consistent copy of the standalone broker's database to a new file while the broker runs, and prints its path, how many threads it holds and the path of `keys.pem`, which it leaves out ([Backing up and restoring](#backing-up-and-restoring)) |
| `broker end-host <host>` | On the broker's machine, ends the sessions of a workstation that is never coming back and fails the messages waiting for them, and prints how many of each; `--json` prints `{host, sessions, failed}` ([A workstation that never comes back](#a-workstation-that-never-comes-back)) |
| `daemon [--log FILE]` | Runs the standalone daemon against the joined broker until interrupted; the service setup installs runs it |
| `version` | This build's release and the protocol it speaks: `v3.1.0 (protocol 2.8)`. The release is the one the build was stamped with, else the agentbus module's version in the binary's build info, whether agentbus is the binary's own module (`go install …@v3.1.0`) or a host's dependency; `dev` when neither knows. The MCP server reports the same. `--json` prints `{version, protocol}`. Doesn't need the daemon |
| `threads [--text T] [--group G] [--no-reply [--since D]] [--session S] [--limit N] [--before C]`, `threads --failed [--since D] [--session S] [--limit N] [--before C]`, `threads --queued [--session S] [--limit N] [--before C]`, `threads --follow [--session S]` | The threads between sessions, newest activity first: ID, newest message's time, the two sessions, message count, `muted` when the thread is, and the newest message's sender and first line. A session that is itself muted has `(muted)` after its name: `unmute --session` lifts that, and `unmute <thread>` the thread's. `--text` keeps the threads with a message containing T, ignoring the case of ASCII letters; `--group` those with a session in G; `--no-reply` those started in the last D (default `24h`) that have no reply, the ones `stats` counts, with the newest message's state before its sender. They combine, but not with `--failed`, `--queued` or `--follow`. A page with more after it ends with the command that gets it, its filters kept and quoted for the shell, and the list ends with where the broker's history starts (`history: since 2026-12-20 12:59`). `--follow` instead prints each message sent from then on, on any thread in the first page, as it arrives, polling every few seconds until Ctrl-C (exit 0): one line each with the same columns and the message's state, and again, once, when a message it printed queued or held changes state. While the daemon can't be reached it says so on standard error and keeps trying. With `--json` each is one `wire.Message` on a line. `--failed` instead lists each agent's message sent in the last D (default `24h`, as for `stats`) that failed, newest first, one line each: thread ID, when it was sent, sender → recipient, why it failed, and its first line; `--json` prints the page, each entry's `last` the failed message. `--queued` instead lists every message still waiting to be delivered, whenever it was sent and a person's posts included, oldest first, one line each: thread ID, when it was sent, its age (`3d2h`), sender → recipient, the recipient's state (`idle`, `busy`, `waiting on a person`, which only Claude Code reports, or `ended`, then `, not heard from since <time>` when its workstation has stopped reporting, and `, withdrawal asked for` when its sender has), and its first line; `--json` prints the page, each entry's `last` the message and `queued` its `{ageSeconds, recipient}` |
| `thread <thread> [--limit N] [--follow]` | One thread's messages, oldest first, under a line with its two sessions, message count and what is muted, marked as `threads` does: each one's time, sender and recipient, state (and reason, or its ID while it is queued), and text. `--follow` then prints each new message as it arrives, and each change to a printed message's state once, with what it was, until Ctrl-C (exit 0), waiting on the route's `since` and at least a few seconds between polls; the daemon being away is handled as for `threads --follow`. With `--json` every message, and every change, is one `wire.Message` on a line |
| `post <thread> [--to S] <text>` | Posts into a thread as a person, to session S of the two or to both. Text `-` reads standard input. Refused (exit 1) from inside an agent session |
| `mute <thread>`, `mute --session S` | Mutes a thread, or a session by title, `host/title` or ID. Refused from inside an agent session |
| `unmute <thread>`, `unmute --session S` | Undoes `mute` |
| `stats [--since D]` | How the agents' messages over the last D (default `24h`) fared: threads started, with a reply and with none, the reply time's median and 90th percentile, how long messages waited to be delivered (median, 90th percentile and longest), messages by state, and a person's posts ([Stats](#stats)). When D reaches before the broker's history starts, the period starts there and a line says so: `history:     since 2026-12-20 12:59; the period before that isn't held`. When any thread has no reply, or any message failed, it ends with the `threads --no-reply` or `threads --failed` command that lists them, and when any message is queued, with `threads --queued` |

Exit codes: 0 done; 1 refused (the error's message, and for `ambiguous_title` the candidates, on
standard error), or the daemon's socket refused this process, as a sandbox does (Codex's without
network access); 2 usage; 3 the daemon isn't running.

### A queued send

A `send` or `reply` that answers `queued` prints a first line saying why the message waits, what
happens next, not to send it again, and how to take it back, as the MCP tools do. The last line is still
`sent <id> · thread <t> · queued`, so reading only that tells whether the message went and on which
thread. The reason comes from the recipient in the sessions list, as its daemon last reported it, up
to 30 seconds before:

| Recipient | First line |
|---|---|
| Busy | ``queued: dev01/x is busy; it's delivered when its turn ends, so don't send it again; `agentbus withdraw <id>` takes it back until then`` |
| Busy, and `waiting` on a person's answer (Claude Code only) | `queued: dev01/x is waiting on a person; it's delivered once they answer and its turn ends, so …` |
| Last reported over 30 seconds before the send, or `unheard` since, so at least two reports missed | `queued: dev01/x's workstation hasn't been heard from since 2026-12-20 12:59; it's delivered once the agentbus daemon there is back and the session is idle, so …` |
| Ended | `queued: dev01/x has ended; no other session gets it, and a notice tells you when it fails, so …` |
| Listed idle or not at all, or the list can't be read | `queued: the broker holds it and delivers it when dev01/x is idle, so …` |

Reading the list is extra: when it fails the send still exits 0. `--json` prints the `wire.Message`
alone.

Sessions are peers: any session can message any other, and every message is the same kind. `kind`
is always `message`; it stays on the wire because earlier senders always send it.

## MCP server

`agentbus mcp` is an MCP server over stdio, for an agent that can't run the CLI or needs an approval
for each command it runs. Its tools run the CLI's own commands, without `--json`, and answer with
what the command prints; a command that fails answers with `isError` and what it printed on standard
error. So `send` to a name no session has answers with the closest live sessions, as the CLI prints
them.

| Tool | Arguments | Runs |
|---|---|---|
| `list` | `all`, `role`, `group`, all optional | `list` |
| `send` | `text`, and `to`, or `role` with optional `group` | `send` |
| `reply` | `thread`, `text` | `reply` |
| `withdraw` | `message` | `withdraw` |
| `inbox` | `limit`, optional | `inbox` |
| `thread` | `thread`, and `limit`, optional | `thread` |
| `threads` | `session`, `limit`, `before`, all optional | `threads` |

A call identifies its session as the CLI does, from the environment the harness started the server
with, except:

- Claude Code keeps one server across `/clear` and `/resume`, which change the session it holds but
  not the server's environment. On each call the server reads the session from Claude Code's record
  of its process, `sessions/<pid>.json` in `$CLAUDE_CONFIG_DIR` or `~/.claude`, and uses it as
  `CLAUDE_CODE_SESSION_ID`, the value the `SessionStart` hook sees after a `/clear`. It keeps the
  environment's value when the record is missing or names another messaging socket.
- Codex starts it with almost none of its environment and names the calling thread in each call's
  `_meta` (`x-codex-turn-metadata.thread_id`), which the server uses as `CODEX_THREAD_ID`.
- OpenCode names no session, and one OpenCode process runs many, so a call from OpenCode (`OPENCODE`
  set without `OPENCODE_SESSION_ID`) is refused. Its agents use the CLI, which the plugin identifies.

Installing it for a harness:

| Harness | Config |
|---|---|
| Claude Code | `claude mcp add --scope user agentbus -- agentbus mcp` |
| Codex | In `~/.codex/config.toml`: `[mcp_servers.agentbus]` with `command = "agentbus"`, `args = ["mcp"]` and `env_vars = ["XDG_RUNTIME_DIR", "LOCALAPPDATA"]`, so the server finds the daemon's local endpoint |

## Setup

`agentbus setup` makes this machine the broker or a workstation. With no argument it works out
which: a machine that has joined a broker keeps its role, one whose daemon a host runs (a daemon
answers but nothing has joined) only has its harnesses set up, and otherwise it asks at a terminal,
and refuses with usage (exit 2) without one. `setup broker` and `setup workstation <token>` say
which. Each step is skipped when it is already done:

1. For a broker: the `agentbus-broker` service (a systemd user unit, or on Windows a task at logon
   logging to `agentbus-broker.log` in the configuration folder) is left alone when the installed
   definition is the one this binary would write and the broker answers on `127.0.0.1:7300`;
   otherwise it is installed, or replaced, and started. The definition names the binary's build. The
   service runs `agentbus broker --follow <binary>`, the binary setup ran from; see [Upgrades](#upgrades).
   The broker's own daemon joins it on loopback.
2. The join: refused, saving nothing, when the broker doesn't answer or refuses. The error says
   which: the broker is older or newer than this workstation, can't be reached, or has another
   secret or certificate than the token's; and what to fix on which machine. A workstation already
   joined with the same token and host name is left alone. The host name is `--host`, else the one
   joined with, else the machine's name.
3. The `agentbus-daemon` service, as the broker's, checked by the daemon answering as that host;
   restarted when the join changed. Then the daemon must reach the broker, or setup fails with the
   same errors as the join.
4. The harnesses, as below.

A broker's setup runs the broker with `--keep` when it is given one, and ends with the token for
workstations, `https://<this machine's name>:7300` unless `--url` says otherwise. It keeps `--keep`
and `--url` in `broker-setup.json` in the configuration folder, so a later setup without them uses
them again; giving `--keep` anew replaces the broker service and restarts it. `--json` prints `{role, broker, joined, host, url, daemon, token, harnesses, warning, openCodeWarning, logout}`.
Going back to the default retention takes `--keep 90d`.

`--undo` removes the harnesses' set-up, both services and the join, and tells the broker this
machine's sessions are gone. When the broker can't be reached it says on standard error that they stay
listed, until [a person ends them](#a-workstation-that-never-comes-back), and still exits 0. A settings file left with nothing in it is removed too. It keeps the
`broker` folder, which holds the broker's messages and keys, and prints its path when either is there, on standard
error with `--json`. While `broker.db` is there it also keeps `broker-setup.json`: a broker set up
again without its `--keep` would prune the history to the default 90 days at once.

### Upgrades

A service follows the binary it was installed from. Every 30 seconds it reads that binary's build,
and once it is another build, read the same twice so a half-written binary isn't taken, the broker or
daemon stops and exits 75. The service manager, which restarts it on failure, then starts the new
binary: systemd after 5 seconds, Task Scheduler within a minute. On Windows the task runs a copy,
`%LOCALAPPDATA%\agentbus\service\agentbus-<broker|daemon>.exe`, because Windows won't let an upgrade
replace a running binary; before exiting, the service moves its running copy aside and copies the
new binary in its place. On starting, the daemon rewrites an installed OpenCode plugin that isn't
its build's.

A service set up by an agentbus without `--follow` needs `agentbus setup` once after upgrading. On
Windows its task runs the installed binary itself, so stop it first (`schtasks /End /TN
agentbus-daemon`, and `agentbus-broker`), or the upgrade can't replace the binary.

For the harnesses, setup sets
up each harness whose configuration folder exists or whose CLI is on `PATH`, leaves alone what is
already set up, and prints what it did to each item: `added`, `unchanged`, `skipped` (with why) or
`failed`. `--undo` removes only what setup wrote. Both exit 1 when an item failed, after doing the rest.

| Harness | What setup installs |
|---|---|
| Claude Code | A `SessionStart` hook, `agentbus hook claude`, in `settings.json` in `$CLAUDE_CONFIG_DIR` or `~/.claude`; the [MCP server](#mcp-server), through `claude mcp add` |
| Codex | `SessionStart` and `SessionEnd` hooks, `agentbus hook codex`, in `hooks.json` in `$CODEX_HOME` or `~/.codex`; `instructions.CodexRule` in `rules/agentbus.rules` there, replacing the rule an earlier release's setup wrote; a file setup didn't write, or one changed since, is left alone, and `skipped` when it lacks the current rule; the MCP server's table in `config.toml` there |
| OpenCode | The plugin, as `opencode install` writes it, which also gives agents [the instructions](#daemon) |

The Claude Code and Codex hooks run plain `agentbus`. When either harness is there and `agentbus`
isn't on the `PATH` setup itself has, setup warns that their sessions may not register, and gives the
folder and the command that adds it; `--json` has the same text in `warning`, absent otherwise. It is
only a warning, and exits 0: a harness started elsewhere can have another `PATH`.

Setup asks the `opencode` on `PATH` its version, which `--json` gives as `version` on OpenCode's item.
When it is a version 2 before 2.3.0, setup still installs the plugin, but warns that OpenCode's
sessions can't be messaged reliably and why, and exits 0; `--json` has the same text in
`openCodeWarning`, absent otherwise. When it can't read the version it warns of nothing.

On Linux, when `loginctl` says lingering is off for the user, setup ends with a warning naming the
services on this machine that stop when they log out, and the `sudo loginctl enable-linger` command
that keeps them running, which it never runs itself; `--json` has the same text in `logout`, absent
otherwise. When `loginctl` is missing or fails, or a host runs the daemon, it says nothing.

Codex runs a hook only once someone trusts it: at its next start it shows "Hooks need review", and
"Trust all and continue" trusts them. Trusted hooks run outside Codex's sandbox.

`agentbus hook` reads the harness's hook input, `hook_event_name`, `session_id`, `transcript_path`
and `cwd`. At `SessionStart` it registers the session as `register` does, titled with
`AGENTBUS_TITLE` when the session's environment sets it and not empty, otherwise the name of
`cwd`'s folder, and prints its answer and `instructions.Agent`, which the harness adds to the
agent's context. It does so on a resume, `/clear` or compaction too, which is safe.

- Claude Code runs the hook as its own child, so the session's environment is the hook's. The
  session's title is `AGENTBUS_TITLE`, its group `AGENTBUS_GROUP` and its roles `AGENTBUS_ROLES`,
  separated by commas, when set where Claude Code was started, so a launcher can name the session
  it starts. The OpenCode plugin reads the same three from OpenCode's environment, except
  in [OpenCode 2's background service](#opencode-2).
- Codex runs it in its shared app-server, whose environment and process are those of whichever
  session started the app-server. So a Codex session's thread is `session_id` and its rollout
  `transcript_path`, and `SessionEnd` unregisters it. Closing Codex's TUI doesn't end the session,
  which runs on in the app-server until it ends.
- Codex started with `codex --no-daemon` (Codex 0.156.0 or later) runs embedded, without the shared
  app-server, even when one is running: the TUI runs the hook as its own child, so the session's
  environment is the hook's. A `-c` override doesn't replace it: newer versions, such as
  0.178.0, refuse to start on a key they don't know, and some overrides, such as `--enable hooks`,
  leave the shared app-server in use.
  On Windows, 0.180.0 also runs embedded without the flag in a terminal run as administrator, an
  SSH login of one included, so a check of the flag there needs an ordinary terminal.
  When the Codex process that ran the hook, through any shell or agentbus's npm launcher, is a
  `codex` that isn't running `app-server`, the session's title, group and roles come from
  `AGENTBUS_TITLE`, `AGENTBUS_GROUP` and `AGENTBUS_ROLES` as for Claude Code, and it registers the
  TUI's process, so it is gone when the TUI exits even without `SessionEnd`. Otherwise, or when that
  process can't be read, it is titled after `cwd`'s folder and gets no group or roles: a wrong
  name or role is worse than none.

A hook never fails the session's start: when the daemon isn't running, or the input can't be read,
it says so on standard error and exits 0, still printing the instructions at `SessionStart`.

## Broker store

`broker.Store` keeps sessions, threads and messages in its own SQLite file, migrated forward on
open with `PRAGMA user_version`, so it can't share a file with a host's own migrated tables. It never
stores a session's handle. A sender ID with no session is `unknown_sender`; a recipient with no
session, whether named by `to` or as the other participant of a reply's thread, is
`unknown_recipient`, as is a role no live session other than the sender has. A reply to a party
that has ended is `session_ended`. An unknown message ID is `not_found`. A thread has exactly two participants, fixed by its first message; a person's posts into it don't change them.
