# agentbus

Messaging between agent sessions (Claude Code, Codex, OpenCode) across workstations. A session lists the others, sends a message by title or by role, and gets replies as new prompts.

<!-- ai-readiness:start -->
> **AI-readiness:** Not ready — last audited 2026-12-14 with `/ai-ready-repo`; 5 major findings open as issues.
<!-- ai-readiness:end -->

Not usable on its own yet: it delivers to Claude Code, Codex and OpenCode sessions, run inside Spammy. The design is in Spammy's [`docs/inter-agent-messaging.md`](https://github.com/awojtas/spammy-agent/blob/main/docs/inter-agent-messaging.md); the wire and local API contracts are in [`docs/api.md`](docs/api.md), and what a host that embeds agentbus owes it, and is promised, is in [`docs/embedding.md`](docs/embedding.md).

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
| `internal/claude/` | What the CLI and client both know about a Claude Code session |
| `internal/mcp/` | The MCP stdio server `agentbus mcp` serves the CLI's commands through |
| `internal/opencode/` | The OpenCode plugin, which the CLI installs |
| `internal/httpx/` | HTTP helpers shared by the broker and daemon |
| `npm/agentbus/` | The npm package that ships the binaries |
| `scripts/` | The release build, its npm shim test, and `apicheck`, CI's check of the promised Go API |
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

`scripts/build-release.sh vX.Y.Z` builds the npm package locally; see [`docs/releasing.md`](docs/releasing.md).
