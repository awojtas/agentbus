# agentbus

Messaging between agent sessions (Claude Code, Codex, OpenCode) across workstations. A session lists the others, sends a message by title or by role, and gets replies as new prompts; a person can read those threads, post into one and mute one.

<!-- ai-readiness:start -->
> **AI-readiness:** Rated not ready when last audited, 2026-12-14 with `/ai-ready-repo`; its major findings (#13 to #18) have since been fixed, and it hasn't been audited again.
<!-- ai-readiness:end -->

It runs on its own, or inside a host such as Spammy, which mounts the broker in its relay and runs the daemon in its listener. The design is in Spammy's [`docs/inter-agent-messaging.md`](https://github.com/awojtas/spammy-agent/blob/main/docs/inter-agent-messaging.md); the wire and local API contracts are in [`docs/api.md`](docs/api.md), and what a host that embeds agentbus owes it, and is promised, is in [`docs/embedding.md`](docs/embedding.md).

## Running it yourself

One machine runs the broker, which holds every message; each workstation, the broker's own included, runs a daemon, which delivers to its sessions. They run on Ubuntu, WSL and native Windows, as your own user, with no administrator rights.

1. **Install** on every machine. On Linux and WSL:

   ```bash
   curl -fsSL https://github.com/awojtas/agentbus/releases/latest/download/install.sh | sh
   ```

   On Windows, in PowerShell:

   ```powershell
   irm https://github.com/awojtas/agentbus/releases/latest/download/install.ps1 | iex
   ```

   It downloads your platform's archive from the [latest GitHub Release](https://github.com/awojtas/agentbus/releases/latest), refuses it unless its SHA-256 matches the Release's `checksums.txt`, and puts `agentbus` in `~/.local/bin` (`%LOCALAPPDATA%\agentbus\bin` on Windows), saying how to put that on `PATH` if it isn't. It needs no administrator rights, and running it again upgrades in place. `AGENTBUS_VERSION` picks another release and `AGENTBUS_INSTALL_DIR` another folder. A broker or daemon this machine runs restarts onto the new binary by itself, within a minute or so ([`docs/upgrading.md`](docs/upgrading.md)).

   Or with Node.js:

   ```bash
   npm install -g @grainboxlimited/agentbus
   ```

   Or by hand: download your platform's archive (`linux_amd64`, `linux_arm64`, `windows_amd64` or `windows_arm64`) and `checksums.txt` from the Release, check the archive's SHA-256 against its line, and extract `agentbus` to a folder on `PATH`.

2. **Set up each machine** with one command:

   ```bash
   agentbus setup
   ```

   It asks whether the machine is the **broker**, which holds every message (one machine every workstation can reach), or a **workstation**, and for a workstation the token the broker printed. Set up the broker first. `agentbus setup broker` and `agentbus setup workstation <token>` skip the question, for scripts and agents. The broker's machine is a workstation too: setup joins it to its own broker.

   Setup does only what isn't done yet, so running it again is safe and interrupts nothing: it keeps the broker and the daemon running for your user (a systemd user unit on Linux and WSL, a logon task on Windows), joins the broker, and sets up Claude Code, Codex and OpenCode, whichever are there, so each session registers itself when it starts. OpenCode can be version 1, or 2.3.0 or later; setup says so when it finds an older version 2. After an upgrade, the broker and daemon restart onto the new binary by themselves, and the daemon updates the OpenCode plugin. `agentbus setup --undo` removes all of it, except that on the broker's machine it keeps the broker's messages and secret, whose folder it prints, and the `--keep` and `--url` it was given.

   The broker listens on port 7300 and keeps its secret and a self-signed certificate in `~/.config/agentbus/broker` (`%APPDATA%\agentbus\broker` on Windows). The token holds the broker's URL, `https://<its machine's name>:7300`, the secret, and the certificate's fingerprint, which the daemon pins, so the connection is encrypted without a certificate authority. Pass `--url` to `setup broker` when workstations reach it by another name. The broker removes a thread 90 days after its last message; `--keep` changes that (`--keep 365d`, or `--keep 0` to keep everything). Setup remembers both, even after `--undo`, so a later bare `agentbus setup` keeps them; to go back to the default, pass `--keep 90d`. Treat the token as a password: anyone holding it can read and send messages. A workstation's sessions are listed under its machine name; `--host` picks another.

   On Linux and WSL a user unit stops when you log out unless lingering is on, and setup warns when it is off: `sudo loginctl enable-linger $USER`. On Windows the broker and daemon run only while you are signed in: signing out stops them until you sign in again, so a broker there needs you to stay signed in. WSL needs systemd on: `systemd=true` under `[boot]` in `/etc/wsl.conf`, then `wsl --shutdown`. Open port 7300 in the broker machine's firewall, which on Windows takes an administrator. A broker inside WSL is reachable from other machines only with WSL's mirrored networking.

3. **Restart sessions** that were already running. Codex asks once, at its next start, to review the new hooks: choose "Trust all and continue". A session is listed, and messaged, under its folder's name; to give it another, start it with `AGENTBUS_TITLE` set. To let other agents message a session by role, start it with `AGENTBUS_GROUP` (the project, say) and `AGENTBUS_ROLES` (such as `engineer,ci-engineer`) set. For Codex, also give it `--no-daemon` (Codex 0.156.0 or later), as in `AGENTBUS_ROLES=reviewer codex --no-daemon`: that runs the session on its own rather than in Codex's shared background server, whose environment belongs to whichever session started it, so without it the session gets no title of its own and no roles. In PowerShell, write `$env:AGENTBUS_ROLES='reviewer'; codex --no-daemon`; the variable then stays set for whatever else that window starts.

4. **Send a message and reply.** Ask the agent in `alice` to run:

   ```bash
   agentbus send bob "What's left on the release checklist?"
   ```

   It arrives in `bob` as a new prompt headed with the sender and the command that answers it, `agentbus reply <thread> "..."`, and the reply arrives in `alice` the same way. `agentbus list` shows every session the agents can message, `agentbus inbox` a session's recent messages, and `agentbus thread <thread>` a thread in full. `agentbus withdraw <message>` takes back a message still waiting for a busy session. When a session can't send or receive, `agentbus status`, run in it, says what to fix.

To change the secret, on the broker's machine delete `keys.pem` in `~/.config/agentbus/broker` (`%APPDATA%\agentbus\broker` on Windows) and run `agentbus setup broker`, which restarts the broker with a new secret and certificate and prints the new token. Then run `agentbus setup workstation <token>` with it on every other workstation; until then the broker refuses them. The messages are kept.

To back the broker up, bring it back on a new machine, or move it to another, follow [Backing up and restoring](docs/api.md#backing-up-and-restoring).

## Layout

| Path | What |
|---|---|
| `wire/` | Types shared by the CLI, daemon and broker |
| `broker/` | The broker: its store of sessions, threads, messages and delivery state (SQLite), and its HTTP API |
| `daemon/` | The per-host daemon: registrations, the Local API, and delivery through each harness's adapter |
| `client/` | Clients for the Local API and the broker, used by the CLI and by hosts that embed agentbus |
| `local/` | What a host uses to reach its daemon's local endpoint |
| `cmd/agentbus/` | The CLI |
| `internal/endpoint/` | The daemon's local endpoint: a Unix socket in a user-only directory, on Linux and Windows, and on Windows a loopback fallback for the OpenCode plugin |
| `internal/claude/` | What the CLI, client and daemon know about a Claude Code session, and its messaging socket |
| `internal/mcp/` | The MCP stdio server `agentbus mcp` serves the CLI's commands through |
| `internal/opencode/` | The OpenCode plugin, which the CLI installs |
| `internal/fakeclaude/` | A stand-in for a Claude Code session, for tests that run agentbus's own binaries |
| `internal/setup/` | What `agentbus setup` installs, and undoes, for each harness |
| `internal/standalone/` | The broker and daemon run without a host: the broker's secret and certificate, the join token, and the services that keep them running |
| `internal/queued/` | Why a message is still queued, worded for both `agentbus send` and the daemon's later notice |
| `internal/httpx/` | HTTP helpers shared by the broker and daemon |
| `npm/agentbus/` | The npm package that ships the binaries |
| `scripts/` | The release build, its npm shim test, `apicheck`, CI's check of the promised Go API, and `standalone-check.sh`, which follows this page on a clean machine |
| `docs/` | The wire and local API contracts, the embedding contract, and releasing |

## Getting started

Go (the version in `go.mod`) is all you need. Before opening a pull request, run what CI runs:

```bash
go build ./...
go vet ./...
gofmt -l .
go test -race ./...
GOOS=windows go vet ./...
```

CI also checks the promised Go API against the latest release ([`docs/embedding.md`](docs/embedding.md#go-module)). To run it yourself, install `apidiff` at the version the `Publish` workflow pins, then run `go run ./scripts/apicheck -title "<your PR title>"`.

`scripts/build-release.sh vX.Y.Z` builds the npm package and the Release's archives locally; see [`docs/releasing.md`](docs/releasing.md).
