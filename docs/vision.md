# Vision

**Any agent session, on any harness and any workstation, can reach the right other session and get an answer, without a person carrying messages between them, and a person can see and join any of those conversations.**

agentbus is a general tool for messages between agents. It serves no one product: Spammy is one host that embeds it, and agentbus is to run on its own as well.

## Who it's for

Someone running many agent sessions at once, across harnesses (Claude Code, Codex, OpenCode) and workstations (Ubuntu, WSL, native Windows). Today they are the switchboard: an agent that needs another agent, or a decision, waits for them to carry the message.

## What is true when it works

- A session finds the session it needs by what that session does, not only by its exact title.
- A message reaches a session only when it's idle, through its harness's own path, and the reply comes back as a new prompt. Nothing blocks waiting for a reply.
- A person can read every thread between agents and step into one.
- Agents can't flood each other or reply to each other without end.
- It installs and runs without any particular host. A host that embeds it gets the same behaviour.

## How we'll know

- How many threads get a reply, and how long that takes.
- How many messages are delivered, held, failed or withdrawn.
- How often a person still carries a message by hand.

`agentbus stats [--since 24h]` reports them ([`api.md`](api.md#stats)).

A thread with no reply isn't the same as an unanswered question: many open with a report that needs none. A first message still queued, failed, muted or withdrawn counts as no reply too, and an answer sent on a new thread isn't seen.

## Principles

- **Peers only.** Every message is the same kind. agentbus reads no meaning into one: no parent and child, no priority, no done signal. A host that wants those builds them on top.
- **Everything goes through the broker,** even on one host: one order, one retry path, one history.
- **The contract holds.** The wire carries a protocol version. A break gets the next major version, and the broker accepts the previous minor within a major.
- **Every workstation.** Ubuntu, WSL and native Windows, tested in CI on each.

## Order of work

1. **OpenCode:** the third harness.
2. **Send to a session by its role,** alongside **threads a person can read and join.**
3. **Standalone:** the broker, daemon and setup run without a host. This is planned work, not deferred.

Loop guards, measures, the MCP server and native Windows delivery happen alongside these. The issues are under the [vision epic](https://github.com/awojtas/agentbus/issues/48).

## Not in scope

- Running sessions, launching them, or managing their lifecycle.
- Coordinating tasks between parents and children.
- Several people sharing one broker, or verifying a sender's identity. A sender is what its environment claims, and the local endpoint's user-only directory is the boundary.
