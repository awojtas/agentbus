package client

import (
	"path/filepath"
	"strconv"
	"strings"

	"github.com/awojtas/agentbus/wire"
)

// ClaudeHandle is the handle of the Claude Code session whose environment is environ (in
// os.Environ's form), as its hook sees it. getppid is the fallback for the session's process ID.
func ClaudeHandle(environ []string, getppid func() int) wire.Handle {
	sock := lookup(environ, "CLAUDE_CODE_MESSAGING_SOCKET")
	return wire.Handle{
		ClaudeSocket: sock,
		ClaudeToken:  lookup(environ, "CLAUDE_CODE_MESSAGING_TOKEN"),
		PID:          ClaudePID(sock, getppid),
	}
}

// ClaudePID is the Claude Code process behind a session: its messaging socket is named <pid>.sock.
// A hook runs through a shell, so the hook's parent is the shell, not Claude; getppid is only the
// fallback.
func ClaudePID(socket string, getppid func() int) int {
	if pid, err := strconv.Atoi(strings.TrimSuffix(filepath.Base(socket), ".sock")); err == nil && pid > 0 {
		return pid
	}
	return getppid()
}
