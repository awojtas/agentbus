// Package endpoint is the daemon's endpoint on its own host: an HTTP server on a Unix socket in a
// directory only the current user can open, and a loopback fallback guarded by a bearer token for
// clients that can't open a Unix socket, which the daemon doesn't serve yet. docs/api.md ("Local
// endpoint") is the contract. Package local exposes the part a host may use.
package endpoint

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/awojtas/agentbus/wire"
)

const (
	socketName   = "agentbus.sock"
	endpointName = "endpoint.json"

	// dialTimeout bounds connecting to a local endpoint, which answers at once or not at all.
	dialTimeout = 2 * time.Second
)

// RequestTimeout bounds a request to the daemon. It leaves room for /v1/send, which may wait
// wire.SendWait for its delivery result.
const RequestTimeout = wire.SendWait + 15*time.Second

// ErrNotRunning is returned by Client when no daemon answers in dir, and wrapped by package client
// when a request finds none: client and local export this one value, so a host checks either name.
var ErrNotRunning = errors.New("agentbus daemon isn't running on this host")

// ErrBlocked is returned by Client when the daemon's socket is there but this process may not
// connect to it: a sandbox, such as Codex's without network access, refuses the connection.
var ErrBlocked = errors.New("this process may not connect to the agentbus daemon; a sandbox may be blocking it")

// Listen makes dir user-only and listens on its socket. It refuses with an error if a daemon
// already answers there, and removes a socket nothing answers on.
func Listen(dir string) (net.Listener, error) {
	if err := userOnlyDir(dir); err != nil {
		return nil, err
	}
	sock := filepath.Join(dir, socketName)
	if c, err := net.DialTimeout("unix", sock, dialTimeout); err == nil {
		c.Close()
		return nil, fmt.Errorf("an agentbus daemon is already running on %s", sock)
	}
	if err := os.Remove(sock); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("remove stale socket: %w", err)
	}
	return net.Listen("unix", sock)
}

type endpoint struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}

// ListenLoopback listens on a random loopback port and records it, with a new random token, in
// dir's endpoint.json. Serve the handler through RequireToken. Closing the listener removes
// endpoint.json unless a later daemon has replaced it.
//
// No daemon calls it yet. It's kept, with its tests, for a client that can't open a Unix socket
// (in practice an OpenCode plugin on Windows), so wiring it in is a daemon change, not a rewrite.
func ListenLoopback(dir string) (net.Listener, string, error) {
	if err := userOnlyDir(dir); err != nil {
		return nil, "", err
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return nil, "", err
	}
	token := hex.EncodeToString(b)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", err
	}
	data, err := json.Marshal(endpoint{URL: "http://" + ln.Addr().String(), Token: token})
	if err != nil {
		ln.Close()
		return nil, "", err
	}
	path := filepath.Join(dir, endpointName)
	if err := WriteAtomic(path, data); err != nil {
		ln.Close()
		return nil, "", err
	}
	return &loopbackListener{Listener: ln, path: path, data: data}, token, nil
}

type loopbackListener struct {
	net.Listener
	path string
	data []byte
}

func (l *loopbackListener) Close() error {
	if cur, err := os.ReadFile(l.path); err == nil && string(cur) == string(l.data) {
		os.Remove(l.path)
	}
	return l.Listener.Close()
}

// WriteAtomic writes through a temporary file in the same user-only directory, so a client never
// reads half a file. os.CreateTemp makes the file 0600 on Unix; on Windows it inherits the
// directory's DACL.
func WriteAtomic(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

// RequireToken passes on only requests carrying "Authorization: Bearer <token>".
func RequireToken(token string, h http.Handler) http.Handler {
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrUnauthorized, Message: "missing or wrong bearer token"})
			return
		}
		h.ServeHTTP(w, r)
	})
}

// Client returns an HTTP client for the daemon in dir and the base URL to put routes under. It
// dials the socket, and falls back to the loopback endpoint in endpoint.json when the socket can't
// be dialed; no daemon writes that file yet (see ListenLoopback). It returns an error wrapping
// ErrNotRunning when neither answers.
func Client(dir string) (*http.Client, string, error) {
	if err := checkDir(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", fmt.Errorf("%w: %s doesn't exist", ErrNotRunning, dir)
		}
		return nil, "", err
	}
	sock := filepath.Join(dir, socketName)
	sockErr := probe("unix", sock)
	if sockErr == nil {
		d := net.Dialer{Timeout: dialTimeout}
		tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return d.DialContext(ctx, "unix", sock)
		}}
		return &http.Client{Transport: tr, Timeout: RequestTimeout}, "http://agentbus", nil
	}
	ep, err := readEndpoint(filepath.Join(dir, endpointName))
	if err != nil {
		if errors.Is(sockErr, os.ErrPermission) {
			return nil, "", fmt.Errorf("%w: %v", ErrBlocked, sockErr)
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", fmt.Errorf("%w: %v", ErrNotRunning, sockErr)
		}
		return nil, "", err
	}
	u, _ := url.Parse(ep.URL)
	if err := probe("tcp", u.Host); err != nil {
		return nil, "", fmt.Errorf("%w: %v; %v", ErrNotRunning, sockErr, err)
	}
	tr := &http.Transport{DialContext: (&net.Dialer{Timeout: dialTimeout}).DialContext}
	return &http.Client{
		Transport: bearer{token: ep.Token, next: tr},
		Timeout:   RequestTimeout,
	}, ep.URL, nil
}

func probe(network, addr string) error {
	c, err := net.DialTimeout(network, addr, dialTimeout)
	if err != nil {
		return err
	}
	return c.Close()
}

// readEndpoint accepts only a loopback http URL, so a tampered file can't send the token elsewhere.
func readEndpoint(path string) (endpoint, error) {
	var ep endpoint
	data, err := os.ReadFile(path)
	if err != nil {
		return ep, err
	}
	if err := json.Unmarshal(data, &ep); err != nil {
		return ep, fmt.Errorf("%s: %w", path, err)
	}
	u, err := url.Parse(ep.URL)
	if err != nil || u.Scheme != "http" || u.Path != "" || ep.Token == "" {
		return ep, fmt.Errorf("%s: malformed endpoint", path)
	}
	if ip := net.ParseIP(u.Hostname()); ip == nil || !ip.IsLoopback() || u.Port() == "" {
		return ep, fmt.Errorf("%s: endpoint isn't a loopback address", path)
	}
	return ep, nil
}

type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}
