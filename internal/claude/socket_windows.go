package claude

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// pipeBuffer is each direction's buffer, enough for a receipt line.
const pipeBuffer = 64 << 10

// Dial connects to a messaging socket. Go's unix dial refuses a named pipe, so one is opened as a
// file.
func Dial(ctx context.Context, socket string) (Conn, error) {
	if !IsPipe(socket) {
		return new(net.Dialer).DialContext(ctx, "unix", socket)
	}
	h, err := openPipe(ctx, socket)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(h), socket), nil
}

// openPipe opens a pipe for overlapped I/O, which is what lets the os.File made from it take
// deadlines. The server may learn who this process runs as, but not act as them.
func openPipe(ctx context.Context, path string) (windows.Handle, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, err
	}
	for {
		h, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING,
			windows.FILE_FLAG_OVERLAPPED|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION, 0)
		if err == nil {
			return h, nil
		}
		// Busy: every instance is taken until the server makes its next.
		if !errors.Is(err, windows.ERROR_PIPE_BUSY) {
			return 0, &os.PathError{Op: "open", Path: path, Err: err}
		}
		select {
		case <-ctx.Done():
			return 0, &os.PathError{Op: "open", Path: path, Err: err}
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// ReceiptPath is where this process listens for receipts. Claude Code answers only an address of
// the form its own pipes have. dir is for the other platforms, whose sockets are files.
func ReceiptPath(dir string) string {
	b := make([]byte, 16)
	rand.Read(b)
	return fmt.Sprintf(`%sLOCAL\cc-msg-%x`, pipePrefix, b)
}

// Vouch makes Claude Code willing to send receipts to socket, a pipe this process serves, and returns
// the key file that does it, which the caller removes when it stops serving. Claude Code writes only
// to a pipe with a key beside its session records, as each session's own pipe has:
// sessions/<pid>.<SHA-256 of the lower-cased path>.key in dir, its configuration directory. It opens
// its connection with the key's token, which isn't checked here: only this user can open the pipe.
// Without a sessions directory Claude Code hasn't run, and nothing is written.
func Vouch(dir, socket string) (string, error) {
	sessions := filepath.Join(dir, "sessions")
	if _, err := os.Stat(sessions); err != nil || !IsPipe(socket) {
		return "", nil
	}
	path := keyFile(dir, socket, os.Getpid())
	if _, err := os.Stat(path); err == nil {
		return path, nil
	}
	host, err := os.Hostname()
	if err != nil {
		return "", err
	}
	var created, exited, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &created, &exited, &kernel, &user); err != nil {
		return "", err
	}
	token := make([]byte, 16)
	rand.Read(token)
	data, err := json.Marshal(map[string]string{
		"peerToken":   hex.EncodeToString(token),
		"procStartFt": strconv.FormatUint(uint64(created.HighDateTime)<<32|uint64(created.LowDateTime), 10),
		"pidDomain":   "win32:" + strings.ToLower(host),
	})
	if err != nil {
		return "", err
	}
	return path, os.WriteFile(path, data, 0o600)
}

// PeerToken is the token to open a connection to socket with, a session's pipe that process pid
// serves, from the key file the session keeps for it in dir. The session's own
// CLAUDE_CODE_MESSAGING_TOKEN is accepted too, but marks a message as from the session itself, which
// Claude Code then never holds for its person.
func PeerToken(dir, socket string, pid int) (string, error) {
	data, err := os.ReadFile(keyFile(dir, socket, pid))
	if err != nil {
		return "", err
	}
	var key struct {
		PeerToken string `json:"peerToken"`
	}
	if err := json.Unmarshal(data, &key); err != nil {
		return "", err
	}
	if key.PeerToken == "" {
		return "", errors.New("no peerToken in the session's key file")
	}
	return key.PeerToken, nil
}

// keyFile is where the process serving a pipe keeps its key.
func keyFile(dir, socket string, pid int) string {
	sum := sha256.Sum256([]byte(strings.ToLower(socket)))
	return filepath.Join(dir, "sessions", fmt.Sprintf("%d.%x.key", pid, sum))
}

// pipeServer is the process serving a named pipe, or 0 when it can't be told.
func pipeServer(socket string) int {
	if !IsPipe(socket) {
		return 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	h, err := openPipe(ctx, socket)
	if err != nil {
		return 0
	}
	defer windows.CloseHandle(h)
	var pid uint32
	if windows.GetNamedPipeServerProcessId(h, &pid) != nil {
		return 0
	}
	return int(pid)
}

// Listen serves a messaging socket at path, a named pipe only this user can open.
func Listen(path string) (Listener, error) {
	if !IsPipe(path) {
		return listenUnix(path)
	}
	u, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, err
	}
	sd, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + u.User.Sid.String() + ")")
	if err != nil {
		return nil, err
	}
	closed, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return nil, err
	}
	l := &pipeListener{path: path, sd: sd, closed: closed}
	// The first instance is made here, so a client can connect as soon as Listen returns.
	if l.next, err = l.instance(windows.FILE_FLAG_FIRST_PIPE_INSTANCE); err != nil {
		windows.CloseHandle(closed)
		return nil, err
	}
	return l, nil
}

// pipeListener serves a named pipe. Each connection takes one instance of the pipe, so another is
// made before a connection is handed over.
type pipeListener struct {
	path string
	sd   *windows.SECURITY_DESCRIPTOR
	// closed is an event Close sets, which ends an Accept. It is never closed itself: an Accept may
	// be about to wait on it.
	closed windows.Handle

	// accepting is held for the whole of an Accept, which owns next.
	accepting sync.Mutex
	next      windows.Handle
}

func (l *pipeListener) instance(flags uint32) (windows.Handle, error) {
	name, err := windows.UTF16PtrFromString(l.path)
	if err != nil {
		return 0, err
	}
	sa := &windows.SecurityAttributes{SecurityDescriptor: l.sd}
	sa.Length = uint32(unsafe.Sizeof(*sa))
	h, err := windows.CreateNamedPipe(name, windows.PIPE_ACCESS_DUPLEX|windows.FILE_FLAG_OVERLAPPED|flags,
		windows.PIPE_TYPE_BYTE|windows.PIPE_REJECT_REMOTE_CLIENTS, windows.PIPE_UNLIMITED_INSTANCES,
		pipeBuffer, pipeBuffer, 0, sa)
	if err != nil {
		return 0, &os.PathError{Op: "listen", Path: l.path, Err: err}
	}
	return h, nil
}

func (l *pipeListener) Accept() (Conn, error) {
	l.accepting.Lock()
	defer l.accepting.Unlock()
	if l.next == 0 {
		return nil, net.ErrClosed
	}
	for {
		err := l.connect(l.next)
		if errors.Is(err, net.ErrClosed) {
			windows.CloseHandle(l.next)
			l.next = 0
			return nil, err
		}
		next, ierr := l.instance(0)
		if ierr != nil {
			windows.CloseHandle(l.next)
			l.next = 0
			return nil, ierr
		}
		h := l.next
		l.next = next
		if err == nil {
			return os.NewFile(uintptr(h), l.path), nil
		}
		// The client went before it was accepted: its instance is spent, and the next one waits.
		windows.CloseHandle(h)
	}
}

// connect waits for a client on h, or for Close.
func (l *pipeListener) connect(h windows.Handle) error {
	ev, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(ev)
	ov := &windows.Overlapped{HEvent: ev}
	err = windows.ConnectNamedPipe(h, ov)
	switch {
	case errors.Is(err, windows.ERROR_PIPE_CONNECTED):
		return nil
	case !errors.Is(err, windows.ERROR_IO_PENDING):
		return err
	}
	var n uint32
	i, err := windows.WaitForMultipleObjects([]windows.Handle{l.closed, ev}, false, windows.INFINITE)
	if err != nil || i == windows.WAIT_OBJECT_0 {
		// The kernel writes to ov until the cancelled wait has finished.
		windows.CancelIoEx(h, ov)
		windows.GetOverlappedResult(h, ov, &n, true)
		return net.ErrClosed
	}
	return windows.GetOverlappedResult(h, ov, &n, false)
}

func (l *pipeListener) Close() error {
	if err := windows.SetEvent(l.closed); err != nil {
		return err
	}
	// With no Accept running, nothing else would close the waiting instance.
	l.accepting.Lock()
	defer l.accepting.Unlock()
	if l.next != 0 {
		windows.CloseHandle(l.next)
		l.next = 0
	}
	return nil
}
