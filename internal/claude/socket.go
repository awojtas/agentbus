package claude

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Conn is a connection to a messaging socket.
type Conn interface {
	io.ReadWriteCloser
	SetDeadline(time.Time) error
}

// Listener accepts connections to a messaging socket.
type Listener interface {
	Accept() (Conn, error)
	Close() error
}

const pipePrefix = `\\.\pipe\`

// IsPipe reports whether a messaging socket is a named pipe, as Claude Code's is on Windows. A
// pipe has no half-close, and Claude Code leaves it open after reading a message.
func IsPipe(socket string) bool { return strings.HasPrefix(socket, pipePrefix) }

type unixListener struct{ net.Listener }

func (l unixListener) Accept() (Conn, error) { return l.Listener.Accept() }

func listenUnix(path string) (Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	os.Remove(path)
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	return unixListener{ln}, nil
}
