// Package claude holds what both the CLI and client know about a Claude Code session.
package claude

import (
	"path/filepath"
	"strconv"
	"strings"
)

// PID is the Claude Code process behind a session: its messaging socket is named <pid>.sock.
// A hook runs through a shell, so the hook's parent is the shell, not Claude; getppid is only the
// fallback.
func PID(socket string, getppid func() int) int {
	if pid, err := strconv.Atoi(strings.TrimSuffix(filepath.Base(socket), ".sock")); err == nil && pid > 0 {
		return pid
	}
	return getppid()
}
