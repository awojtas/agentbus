// Package claude holds what the CLI, client and daemon know about a Claude Code session, and its
// messaging socket: a Unix socket, or on Windows a named pipe.
package claude

import (
	"path/filepath"
	"strconv"
	"strings"
)

// PID is the Claude Code process behind a session: its messaging socket is named <pid>.sock, or on
// Windows is a named pipe that process serves. A hook runs through a shell, so the hook's parent is
// the shell, not Claude; getppid is only the fallback.
func PID(socket string, getppid func() int) int {
	if pid, err := strconv.Atoi(strings.TrimSuffix(filepath.Base(socket), ".sock")); err == nil && pid > 0 {
		return pid
	}
	if pid := pipeServer(socket); pid > 0 {
		return pid
	}
	return getppid()
}
