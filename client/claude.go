package client

import (
	"github.com/awojtas/agentbus/v2/internal/claude"
	"github.com/awojtas/agentbus/v2/wire"
)

// ClaudeHandle is the handle of the Claude Code session whose environment is environ (in
// os.Environ's form), as its hook sees it. getppid is the fallback for the session's process ID.
func ClaudeHandle(environ []string, getppid func() int) wire.Handle {
	sock := lookup(environ, "CLAUDE_CODE_MESSAGING_SOCKET")
	return wire.Handle{
		ClaudeSocket: sock,
		ClaudeToken:  lookup(environ, "CLAUDE_CODE_MESSAGING_TOKEN"),
		PID:          claude.PID(sock, getppid),
	}
}
