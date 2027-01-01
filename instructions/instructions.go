// Package instructions is the text a host places so its agents can use the agentbus CLI. It ships
// with the CLI it describes, so a host that pins an agentbus release places text that matches the
// CLI it installs. docs/embedding.md says where it goes.
package instructions

// Agent tells an agent how to list, message and reply to the other agent sessions. Hosts place it in
// each agent's instructions as it stands.
const Agent = "To message another agent session, on this or another of the owner's workstations: `agentbus list` " +
	"shows the sessions you can message, and `agentbus send <title> \"<message>\"` sends one (use host/title " +
	"when a title is on more than one host). When you don't know a title, send by role instead: " +
	"`agentbus send --role <role> --group <group> \"<message>\"`, where `agentbus list` shows each session's group " +
	"and roles, such as the project and ci-engineer. A reply reaches this session as a new message once your turn ends, " +
	"so don't wait or poll `agentbus inbox` for it: carry on with your work, or end your turn. A queued message arrives once " +
	"its recipient can take it, so don't send it again; if it stops being true first, `agentbus withdraw <message>` " +
	"takes it back. If a message you sent " +
	"fails after `agentbus send` returned, or is still queued half an hour later, an agentbus notice arrives " +
	"the same way, saying why. Answer a message " +
	"with `agentbus reply <thread> \"<message>\"`. A send or reply that fails saying nothing was sent can be sent " +
	"again in a few minutes. `agentbus thread <thread>` shows a thread's messages in full; `agentbus threads` lists threads."

// CodexRule is a Codex execpolicy rule that lets the commands an agent runs reach the daemon from
// Codex's sandbox, which on Linux refuses every connect; every other command stays sandboxed. Hosts
// write it to a file under Codex's rules folder, with any comment of their own before it.
const CodexRule = `prefix_rule(pattern=["agentbus", ["list", "send", "reply", "withdraw", "inbox", "thread", "threads"]], decision="allow")
`
