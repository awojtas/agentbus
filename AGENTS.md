# AGENTS.md

This file provides guidance to Agents (Claude Code, Copilot, Cursor, Codex, etc.) when working with code in this repository.

## Project Overview

agentbus lets agent sessions (Claude Code, Codex, OpenCode) on any workstation list each other, message each other and reply. A broker holds every message and its thread; a daemon on each workstation delivers messages into its sessions through each harness's own path; a CLI is how a session sends. Spammy's relay mounts the broker and its listener runs the daemon; the package also runs standalone. The design and its phases are in Spammy's [`docs/inter-agent-messaging.md`](https://github.com/awojtas/spammy-agent/blob/main/docs/inter-agent-messaging.md); this repo's own contracts are in [`docs/api.md`](docs/api.md).

Workstations are Ubuntu (directly or under WSL) and native Windows. Every piece runs on both: no Linux-only code (Unix permissions, `tmux`, systemd) without its Windows counterpart in the same change, and CI tests both.

**Repo posture:** Young — agent-written, no settled house standards; existing patterns aren't authoritative, so fix them up to standard. Not yet deployed. Once Spammy ships it, workstations and the relay update at different times, so the wire contract stays compatible across one minor protocol version. The Go packages are imported by Spammy, so an exported API change lands with the Spammy change that follows it.

**Breaking changes are the implementer's call, not the owner's.** When the right change breaks the wire protocol or a promised Go export, make it without asking: bump `wire.ProtocolVersion`'s major or mark the pull request's title breaking (`feat(wire)!: ...`), and the release is the next major ([`docs/releasing.md`](docs/releasing.md)).

## Documentation Guidelines

Keep documentation concise and focused.

- **Comment the *why*, not the *what*.** Code should be self-documenting; add a comment only for a non-obvious decision, gotcha, or constraint — never to restate what the code does, and never as a changelog ("now using X instead of Y"), which git already holds.
- Markdown files in the **repo root** are limited to `README.md`, `AGENTS.md`, and `CLAUDE.md`. Everything else lives under `/docs`.
- Filenames are kebab-case and descriptive.
- **Never embed counts in prose or docs.** Counts go stale the moment a list changes. Exception: numbered steps.

## Debugging and Troubleshooting Principles

1. **Start with discovery, not theory.** Verify what exists before assuming.
2. **Verify assumptions before building solutions.** Prove it with a simple command first.
3. **Reset when stuck.** After 2–3 failed attempts, list assumptions, verify each one, start fresh.

## The Live Spammy Page

Look at the owner's Spammy yourself; don't ask them for a screenshot or a setting. From any session, read-only: `spammy page get /settings/agentbus` for agentbus's state on each workstation, and `spammy page shot connections` for a picture. `spammy page --help` lists the rest. What it shows is private: never put it on an issue or pull request.

## Agent Guidelines

- Don't add features, refactor, or introduce abstractions beyond what the task requires.
- **Minimal parameters.** A value that can come from config comes from config, not a parameter.
- Validate at system boundaries (the local API, the broker's routes, harness output). Trust internal code.
- Don't create new GitHub issue labels; surface the gap instead.
- **Never edit the title or description of a pull request merged before #223; comment on it instead.** The edit runs the old workflow from its merge commit, which for #135, #138, #139, #143, #179 and #180 would publish that old code as the newest release ([`docs/releasing.md`](docs/releasing.md)).

## Adding Third-Party Packages

Verify the package exists and exports what you think it does, prefer the standard library, and build and test after adding. No cgo: SQLite is the pure-Go `modernc.org/sqlite`.

## Security

- No hardcoded secrets.
- Parameterised SQL only.
- The local API trusts the operating system's user boundary: its socket directory is readable by the current user only (mode 0700, or a protected DACL on Windows). On Windows the daemon also serves a loopback fallback guarded by a bearer token kept in that directory, for the OpenCode plugin, which runs in Bun and can't count on `AF_UNIX`.
- A sender's identity is what its environment claims; the broker records it as claimed.
- Bound everything a sender controls: message size, queue length, wait times.

## Seats

extra: principal-engineer
skip: coordinator, session-manager, issue-manager, architect-planner, ci-engineer, ux-designer, work-checker, shell

## Merge policy

auto

## Development Commands

```bash
go build ./...
go vet ./...
gofmt -l .
go test -race ./...
GOOS=windows go vet ./...
```
