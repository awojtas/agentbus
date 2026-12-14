// Package local reaches the agentbus daemon on this host, for a host's hooks and test doubles. It is
// the promised part (docs/embedding.md) of internal/endpoint, which the daemon serves through.
package local

import (
	"net"
	"net/http"

	"github.com/awojtas/agentbus/v2/internal/endpoint"
)

// ErrNotRunning is returned by Client when no daemon answers in dir.
var ErrNotRunning = endpoint.ErrNotRunning

// ErrBlocked is returned by Client when the daemon's socket is there but this process may not
// connect to it: a sandbox, such as Codex's without network access, refuses the connection.
var ErrBlocked = endpoint.ErrBlocked

// ErrLocked is returned by daemon.Run when another daemon on this host holds the lock.
var ErrLocked = endpoint.ErrLocked

// Dir is the directory the daemon's endpoint is in: $XDG_RUNTIME_DIR/agentbus, or
// agentbus-<uid> in the temp directory when that's unset, and %LOCALAPPDATA%\agentbus on Windows.
func Dir() (string, error) { return endpoint.Dir() }

// Client returns an HTTP client for the daemon in dir and the base URL to put routes under. It
// returns an error wrapping ErrNotRunning when no daemon answers, or ErrBlocked when a sandbox
// refuses the connection.
func Client(dir string) (*http.Client, string, error) { return endpoint.Client(dir) }

// Listen makes dir user-only and listens on its socket, as the daemon does. It refuses with an
// error if a daemon already answers there.
func Listen(dir string) (net.Listener, error) { return endpoint.Listen(dir) }
