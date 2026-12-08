# agentbus

Messaging between agent sessions (Claude Code, Codex, OpenCode) across workstations. A session lists the others, sends a message by title, and gets replies as new prompts.

Not usable yet: this is the package skeleton (phase 1). The design is in Spammy's [`docs/inter-agent-messaging.md`](https://github.com/awojtas/spammy-agent/blob/main/docs/inter-agent-messaging.md); the wire and local API contracts are in [`docs/api.md`](docs/api.md).

## Layout

| Path | What |
|---|---|
| `wire/` | Types shared by the CLI, daemon and broker |
| `broker/` | The broker's store: sessions, threads, messages, delivery state (SQLite) |
| `local/` | The daemon's local endpoint: a Unix socket in a user-only directory, on Linux and Windows, with a loopback fallback |
| `cmd/agentbus/` | The CLI |
| `npm/agentbus/` | The npm package that ships the binaries |
