# Upgrading agentbus

How to move a workstation, or a host that embeds agentbus, to a newer release without breaking
sends. The rules behind it are in [`embedding.md`](embedding.md#versions); this page is the
procedure.

## Where each piece comes from

| Piece | Inside a host (Spammy) | On its own |
|---|---|---|
| Broker | The host's server, built from the agentbus release in the host's `go.mod` (Spammy: the relay) | `agentbus broker`, kept running by `agentbus setup broker`, from the CLI's release |
| Daemon | The host's per-workstation process, built from the same pin (Spammy: the listener) | `agentbus daemon`, kept running by `agentbus setup`, from the CLI's release |
| CLI | The host's release, built from the same pin (Spammy: `~/.local/bin/agentbus`, installed and updated by `spammy-update`) | The install script, which takes the archive for its platform from the release's [GitHub Release](https://github.com/awojtas/agentbus/releases), checks it and installs or upgrades in place (the README's Install step); or npm: `npm i -g @grainboxlimited/agentbus` |
| OpenCode plugin | Written by `agentbus opencode install`, from whichever CLI runs it | Same |

So the version a host runs is its pin, and moving to a new release is a pin bump and a deploy, not
an `npm` update. A CLI from npm on a host's workstation is a second copy: whichever is first on
`PATH` is the one agents run (`which -a agentbus`; on Windows `where.exe agentbus`).

## What talks to what

Each side speaks a wire protocol, `major.minor`, and every request carries it. A server accepts a
caller on its own major at its own minor or the one before (`wire.Compatible`), and refuses anything
else with a `protocol` error. The CLI calls its workstation's daemon, and the daemon calls the
broker, so:

- the daemon may be one minor behind the broker, never ahead of it, and never on another major;
- the CLI, and the OpenCode plugin it installed, may be one minor behind the daemon, never ahead of
  it, and never on another major.

A release's protocol is the `ProtocolVersion` constant in its `wire/wire.go`:
`git show vX.Y.Z:wire/wire.go | grep 'const ProtocolVersion'` in a checkout of this repo. The
release's version number doesn't say it: a release major can leave the protocol alone, and a
protocol minor can come in any release.

## Checking what each piece speaks

- **CLI:** `agentbus version` reports the release the CLI on `PATH` was built from, and its
  protocol, however it was built: a release's binary, `go install …@vX`, or a host such as Spammy
  that builds agentbus in. It says `dev` only when the build doesn't know, such as one built
  outside a git checkout or with `-buildvcs=false`.
- **Daemon:** `agentbus status`, from inside an agent session, reports the daemon's host, release
  and protocol beside the CLI's: `daemon dev01, agentbus v3.1.0, protocol 2.8 (this CLI v3.1.0,
  2.8)`. A daemon too old to report its release shows it as `unknown`. If the daemon refuses the
  CLI, status stops at the daemon and says which side is older.
- **Broker:** it has no version route. Its release is the one the host's server was built from
  (Spammy: the relay's deployed `go.mod`). When it refuses a daemon, `agentbus status` stops at the
  broker and names both the protocol the daemon speaks and the broker's.

`agentbus status --json` reports the same, for a script.

## Upgrading, in order

Deploy each step everywhere before starting the next. The callers stay at most one minor behind,
which every server accepts.

1. **The broker.** Bump the host's pin and deploy its server. On its own: install the new CLI on the
   broker's machine; within a minute the broker, and that machine's daemon, restart onto it
   ([Upgrades](api.md#upgrades)). Daemons still on its old release are now at most one minor behind it, which it accepts.
2. **The daemons.** Deploy the host's per-workstation process on each workstation. On its own:
   install the new CLI; within a minute the daemon restarts onto it.
3. **The CLIs.** Install the CLI built from the same release as the workstation's daemon, then run
   `agentbus opencode install` again where OpenCode runs, unless a standalone daemon runs there,
   which updates the plugin when it restarts; a running OpenCode 1 loads the new plugin at its next
   start, and OpenCode 2 at once. Spammy's `spammy-update` installs the listener and CLI together, and holds a release whose
   protocol the relay doesn't speak yet; the OpenCode plugin is still yours to reinstall.
   On its own, also run `agentbus setup` again on each workstation with Codex: only setup updates
   Codex's sandbox rule, which lets agents run the commands a release adds, such as `thread` and
   `threads`. Its first run after an upgrade restarts the services once more, which loses nothing. A host updates the rule file it writes itself.
4. **Check.** Run `agentbus status` in a session on each workstation; it ends on the session's name
   when it can send and receive.

If the new release is more than one protocol minor past the one deployed, the window breaks: callers
two minors behind are refused. Step through the minors one release at a time, or deploy the broker,
then every daemon and CLI, close together.

## A new major

A protocol major has no window: a broker on the new major refuses every daemon on the old one, and
a daemon on the new major refuses every CLI on the old one. Follow the same order, but plan for sends
to fail on each workstation from the broker's deploy until its daemon and CLI catch up, so deploy
them together.

A release major, whether or not the protocol's major moved, also changes the Go module path and may
change the promised Go API. A host that embeds agentbus:

1. Moves its `go.mod` requirement to the new path, `github.com/awojtas/agentbus/vN`, and every import
   with it ([`releasing.md`](releasing.md#from-v2-the-module-path)).
2. Makes the changes the release's breaking pull requests name, against the promised API in
   [`embedding.md`](embedding.md#go-api).
3. Deploys the broker's server first (Spammy: the relay), then the daemons and CLIs as above.

## When they don't match

Sends fail with a `protocol` error, or `agentbus status` stops early. When the CLI and the daemon
don't match, every command says which of them is older, what each speaks, and what to update. Bring
the side that is behind up to the other where you can. Where you can't yet, as when the host's pin
hasn't moved, bring the CLI to the daemon's release instead. Never roll the broker back: its store migrates forward only.

| `agentbus status` stops at | Meaning | Do |
|---|---|---|
| The daemon, saying the daemon is older than the CLI | The CLI is ahead of the daemon, by a minor or a major | Update what runs the daemon: deploy the host's newer pin (step 2), or on its own, run `agentbus setup` again from the newer CLI. Until then, install the CLI from the release the daemon runs (inside a host: its pin), and keep any newer copy off `PATH` |
| The daemon, saying the CLI is older than the daemon | The CLI is more than one minor behind the daemon, or on an older major | Install the CLI from the release the daemon runs (step 3) |
| The broker, saying the broker is older than the workstation | The daemon is ahead of the broker, by a minor or a major | Deploy the broker at the daemon's release (step 1) |
| The broker, saying the broker is newer than the workstation | The daemon is more than one minor behind the broker, or on an older major | Deploy this workstation's daemon at the broker's release (step 2) |

Installing a particular CLI release: run the README's install command with `AGENTBUS_VERSION` set
to the daemon's release (`AGENTBUS_VERSION=<version>` before `sh` on Linux and WSL;
`$env:AGENTBUS_VERSION = '<version>'` first in PowerShell), or from npm,
`npm i -g @grainboxlimited/agentbus@<version>`.
