// Package compat tests a previous release's daemon and CLI against this tree, as hosts update apart
// from the broker (docs/embedding.md, Versions running together).
package compat

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/wire"
)

const idVar = "AGENTBUS_TEST_ID"

// TestPreviousRelease runs the daemon of the release AGENTBUS_PREVIOUS names against this tree's
// broker, and both that release's CLI and this tree's against that daemon, through the calls a host
// depends on.
func TestPreviousRelease(t *testing.T) {
	tag := os.Getenv("AGENTBUS_PREVIOUS")
	if tag == "" {
		t.Skip("AGENTBUS_PREVIOUS names no release tag to test against")
	}
	root := strings.TrimSpace(run(t, "", "git", "rev-parse", "--show-toplevel"))
	old := filepath.Join(t.TempDir(), "old")
	run(t, root, "git", "worktree", "add", "--detach", old, tag)
	t.Cleanup(func() { exec.Command("git", "-C", root, "worktree", "remove", "--force", old).Run() })

	oldProto := protocolOf(t, old)
	oldMaj, oldMin := splitVersion(t, oldProto)
	maj, min := splitVersion(t, wire.ProtocolVersion)
	if oldMaj != maj {
		t.Skipf("%s speaks protocol %s and this tree %s: a new major needn't talk to the old one", tag, oldProto, wire.ProtocolVersion)
	}

	src, err := os.ReadFile(filepath.Join(root, "internal", "compat", "rundaemon", "main.go"))
	if err != nil {
		t.Fatal(err)
	}
	runner := filepath.Join(old, "internal", "compat", "rundaemon")
	if err := os.MkdirAll(runner, 0o755); err != nil {
		t.Fatal(err)
	}
	// The runner imports this tree's module path, which a major release moves.
	src = bytes.ReplaceAll(src, []byte(`"`+modulePath(t, root)+`/`), []byte(`"`+modulePath(t, old)+`/`))
	if err := os.WriteFile(filepath.Join(runner, "main.go"), src, 0o644); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	oldCLI, oldDaemon, newCLI := exe(bin, "agentbus-old"), exe(bin, "rundaemon-old"), exe(bin, "agentbus-new")
	run(t, old, "go", "build", "-o", oldCLI, "./cmd/agentbus")
	run(t, old, "go", "build", "-o", oldDaemon, "./internal/compat/rundaemon")
	run(t, root, "go", "build", "-o", newCLI, "./cmd/agentbus")

	bs := startBroker(t)

	// The daemon's endpoint is under XDG_RUNTIME_DIR, or LOCALAPPDATA on Windows; a Unix socket's
	// path is limited to about 100 bytes, so it is a short directory.
	rt := shortDir(t)
	claudeDir := t.TempDir()
	env := []string{"XDG_RUNTIME_DIR=" + rt, "LOCALAPPDATA=" + rt, "CLAUDE_CONFIG_DIR=" + claudeDir}
	cc := newFakeClaude(t, claudeDir)
	startDaemon(t, oldDaemon, env, bs.URL)

	t.Run("previous CLI", func(t *testing.T) { exercise(t, oldCLI, env, cc, "old") })
	t.Run("this CLI", func(t *testing.T) {
		if oldMin != min {
			t.Skipf("%s's daemon speaks protocol %s and refuses this CLI's %s, as documented", tag, oldProto, wire.ProtocolVersion)
		}
		exercise(t, newCLI, env, cc, "new")
	})

	newDaemon := exe(bin, "rundaemon-new")
	run(t, root, "go", "build", "-o", newDaemon, "./internal/compat/rundaemon")
	rt, claudeDir = shortDir(t), t.TempDir()
	env = []string{"XDG_RUNTIME_DIR=" + rt, "LOCALAPPDATA=" + rt, "CLAUDE_CONFIG_DIR=" + claudeDir}
	cc = newFakeClaude(t, claudeDir)
	// Its own broker: the previous daemon is still taking h1's messages from the other.
	startDaemon(t, newDaemon, env, startBroker(t).URL)
	t.Run("previous CLI, this daemon", func(t *testing.T) { exerciseSocketID(t, oldCLI, env, cc, "old") })
	t.Run("this CLI, this daemon", func(t *testing.T) { exerciseSocketID(t, newCLI, env, cc, "new") })
}

// exerciseSocketID checks what a Claude Code session that goes by its socket's path sees through cli:
// the daemon gives the broker another ID for it (docs/api.md, Session IDs), which cli never meets.
func exerciseSocketID(t *testing.T, cli string, env []string, cc *fakeClaude, prefix string) {
	peer, title := prefix+"-peer", prefix+"-socket"
	peerEnv := append(slices.Clone(env), idVar+"="+peer)
	me := append(slices.Clone(env), idVar+"="+cc.sock)
	var s wire.Session
	jsonOut(t, cli, peerEnv, &s, "register", "--harness", "other", "--title", peer)
	jsonOut(t, cli, me, &s, "register", "--harness", "claude", "--title", title,
		"--claude-socket", cc.sock, "--claude-token", "tok", "--pid", strconv.Itoa(os.Getpid()))
	if s.ID != cc.sock {
		t.Fatalf("registered as %s, want %s", s.ID, cc.sock)
	}
	text := func(args ...string) string {
		cmd := exec.Command(cli, args...)
		cmd.Env = append(os.Environ(), me...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("agentbus %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	you := regexp.MustCompile(`(?m)^h1/` + title + `\b.*\(you\)`)
	for deadline := time.Now().Add(10 * time.Second); !you.MatchString(text("list")); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("list never showed %s as (you):\n%s", title, text("list"))
		}
	}
	if out := text("status"); !strings.Contains(out, "h1/"+title) {
		t.Errorf("status = %s", out)
	}

	var m wire.Message
	jsonOut(t, cli, peerEnv, &m, "send", title, "hello "+prefix)
	if m.State != wire.StateDelivered || m.To != cc.sock {
		t.Fatalf("send answered %+v, want delivered to %s", m, cc.sock)
	}
	cc.next(t)
	var inbox []wire.Message
	jsonOut(t, cli, me, &inbox, "inbox")
	if !slices.ContainsFunc(inbox, func(x wire.Message) bool { return x.ID == m.ID && x.To == cc.sock }) {
		t.Errorf("inbox = %+v, want %s", inbox, m.ID)
	}
	var page wire.ThreadPage
	jsonOut(t, cli, env, &page, "threads", "--session", cc.sock)
	if !slices.ContainsFunc(page.Threads, func(th wire.Thread) bool { return th.ID == m.Thread && th.B.ID == cc.sock }) {
		t.Errorf("threads --session = %+v, want %s", page, m.Thread)
	}
	for _, mute := range []bool{true, false} {
		cmd := exec.Command(cli, map[bool]string{true: "mute", false: "unmute"}[mute], "--session", cc.sock)
		cmd.Env = append(os.Environ(), env...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("mute %v: %v\n%s", mute, err, out)
		}
		var sessions []wire.Session
		jsonOut(t, cli, peerEnv, &sessions, "list")
		if !slices.ContainsFunc(sessions, func(s wire.Session) bool { return s.ID == cc.sock && s.Title == title && s.Muted == mute }) {
			t.Errorf("after mute %v, list = %+v", mute, sessions)
		}
	}
}

// exercise registers a sender and a Claude Code recipient through cli, then lists, sends, replies
// and reads the inbox, checking the daemon delivered the message and reported it to the broker.
func exercise(t *testing.T, cli string, env []string, cc *fakeClaude, prefix string) {
	sender, recv := prefix+"-sender", prefix+"-recv"
	as := func(id string) []string { return append(slices.Clone(env), idVar+"="+id) }
	senderEnv, recvEnv := as(sender), as(recv)

	var s wire.Session
	jsonOut(t, cli, senderEnv, &s, "register", "--harness", "other", "--title", sender)
	if s.ID != sender || s.Title != sender {
		t.Fatalf("registered %+v, want id and title %s", s, sender)
	}
	jsonOut(t, cli, recvEnv, &s, "register", "--harness", "claude", "--title", recv,
		"--claude-socket", cc.sock, "--claude-token", "tok", "--pid", strconv.Itoa(os.Getpid()))

	// Registering answers before the daemon's sync reaches the broker, and list reads the broker.
	deadline := time.Now().Add(10 * time.Second)
	for {
		var sessions []wire.Session
		jsonOut(t, cli, senderEnv, &sessions, "list")
		idle := slices.ContainsFunc(sessions, func(s wire.Session) bool { return s.Title == recv && s.Status == wire.StatusIdle })
		if idle && slices.ContainsFunc(sessions, func(s wire.Session) bool { return s.Title == sender }) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("list never showed %s and %s idle: %+v", sender, recv, sessions)
		}
		time.Sleep(100 * time.Millisecond)
	}

	var m wire.Message
	jsonOut(t, cli, senderEnv, &m, "send", recv, "hello from "+prefix)
	if m.State != wire.StateDelivered || m.To != recv {
		t.Fatalf("send answered %+v, want delivered to %s", m, recv)
	}
	if got := cc.next(t); !strings.Contains(got, m.Text) {
		t.Fatalf("Claude Code got %q, want %q in it", got, m.Text)
	}

	var r wire.Message
	jsonOut(t, cli, recvEnv, &r, "reply", m.Thread, "hello back")
	if r.Thread != m.Thread || r.To != sender {
		t.Fatalf("reply answered %+v, want thread %s to %s", r, m.Thread, sender)
	}

	var inbox []wire.Message
	jsonOut(t, cli, recvEnv, &inbox, "inbox")
	i := slices.IndexFunc(inbox, func(x wire.Message) bool { return x.ID == m.ID })
	if i < 0 || inbox[i].State != wire.StateDelivered || inbox[i].Text != "hello from "+prefix {
		t.Fatalf("inbox = %+v, want %s delivered", inbox, m.ID)
	}
}

func startBroker(t *testing.T) *httptest.Server {
	t.Helper()
	store, err := broker.Open(filepath.Join(t.TempDir(), "bus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	bs := httptest.NewServer(broker.NewServer(store).Handler())
	t.Cleanup(bs.Close)
	return bs
}

func startDaemon(t *testing.T, bin string, env []string, brokerURL string) {
	t.Helper()
	cmd := exec.Command(bin, "-host", "h1", "-broker", brokerURL, "-identity-vars", idVar)
	cmd.Env = append(os.Environ(), env...)
	var log syncBuffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
		if t.Failed() {
			t.Logf("daemon log:\n%s", log.String())
		}
	})
}

// jsonOut runs cli with --json and decodes its answer into v.
func jsonOut(t *testing.T, cli string, env []string, v any, args ...string) {
	t.Helper()
	// The daemon may still be starting: the CLI says so with exit code 3.
	deadline := time.Now().Add(10 * time.Second)
	for {
		cmd := exec.Command(cli, append(args, "--json")...)
		cmd.Env = append(os.Environ(), env...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err == nil {
			if err := json.Unmarshal(out, v); err != nil {
				t.Fatalf("agentbus %s: decode %q: %v", strings.Join(args, " "), out, err)
			}
			return
		}
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 3 || time.Now().After(deadline) {
			t.Fatalf("agentbus %s: %v\n%s", strings.Join(args, " "), err, stderr.Bytes())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func run(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return string(out)
}

func exe(dir, name string) string {
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(dir, name)
}

var protocolConst = regexp.MustCompile(`const ProtocolVersion = "([^"]+)"`)

// protocolOf reads the protocol version the tree in dir speaks.
func protocolOf(t *testing.T, dir string) string {
	t.Helper()
	src, err := os.ReadFile(filepath.Join(dir, "wire", "wire.go"))
	if err != nil {
		t.Fatal(err)
	}
	m := protocolConst.FindSubmatch(src)
	if m == nil {
		t.Fatalf("no ProtocolVersion in %s's wire/wire.go", dir)
	}
	return string(m[1])
}

func splitVersion(t *testing.T, v string) (int, int) {
	t.Helper()
	a, b, _ := strings.Cut(v, ".")
	maj, err1 := strconv.Atoi(a)
	min, err2 := strconv.Atoi(b)
	if err1 != nil || err2 != nil {
		t.Fatalf("protocol version %q isn't major.minor", v)
	}
	return maj, min
}

func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("", "ab")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

// fakeClaude stands in for an idle Claude Code session run by this test's process: it keeps
// sessions/<pid>.json and takes messages on its socket without sending a receipt, which Claude
// Code does for a message it delivers at once.
type fakeClaude struct {
	sock string
	got  chan string
}

func newFakeClaude(t *testing.T, claudeDir string) *fakeClaude {
	t.Helper()
	f := &fakeClaude{sock: filepath.Join(shortDir(t), "cc.sock"), got: make(chan string, 10)}
	record := filepath.Join(claudeDir, "sessions", strconv.Itoa(os.Getpid())+".json")
	if err := os.MkdirAll(filepath.Dir(record), 0o700); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "status": "idle", "messagingSocketPath": f.sock})
	if err := os.WriteFile(record, data, 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", f.sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(conn)
		}
	}()
	return f
}

// serve reads the auth line and the message, and records the message's text.
func (f *fakeClaude) serve(conn net.Conn) {
	defer conn.Close()
	sc := bufio.NewScanner(conn)
	var content string
	for sc.Scan() {
		var line struct {
			Type    string `json:"type"`
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(sc.Bytes(), &line) == nil && line.Type == "user" {
			content = line.Message.Content
		}
	}
	f.got <- content
}

func (f *fakeClaude) next(t *testing.T) string {
	t.Helper()
	select {
	case content := <-f.got:
		return content
	case <-time.After(10 * time.Second):
		t.Fatal("Claude Code got no message")
		return ""
	}
}

// syncBuffer is a bytes.Buffer the daemon's output can be written to while the test reads it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// modulePath is the module path in dir's go.mod.
func modulePath(t *testing.T, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^module\s+(\S+)`).FindSubmatch(b)
	if m == nil {
		t.Fatalf("no module line in %s/go.mod", dir)
	}
	return string(m[1])
}
