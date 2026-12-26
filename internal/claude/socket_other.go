//go:build !windows

package claude

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
)

// Dial connects to a messaging socket.
func Dial(ctx context.Context, socket string) (Conn, error) {
	return new(net.Dialer).DialContext(ctx, "unix", socket)
}

// Listen serves a messaging socket at path, replacing one a stopped process left there.
func Listen(path string) (Listener, error) { return listenUnix(path) }

// ReceiptPath is where this process listens for receipts: where Claude Code keeps its own sockets
// when there is a runtime directory, and dir otherwise.
func ReceiptPath(dir string) string {
	name := strconv.Itoa(os.Getpid()) + ".sock"
	if rt := os.Getenv("XDG_RUNTIME_DIR"); rt != "" {
		return filepath.Join(rt, "cc-socks", name)
	}
	return filepath.Join(dir, "claude-"+name)
}

// Vouch does nothing: Claude Code answers a socket file without a key for it.
func Vouch(dir, socket string) (string, error) { return "", nil }

// PeerToken is for a named pipe, which only Windows has.
func PeerToken(dir, socket string, pid int) (string, error) { return "", errors.ErrUnsupported }

func pipeServer(string) int { return 0 }
