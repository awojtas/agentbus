package e2e

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// shortDir is a temporary directory with a short path: a Unix socket's path is limited to about
// 100 bytes, and t.TempDir's can be longer.
func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("", "ab")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

// prompt is a message a fake session was handed.
type prompt struct {
	id      string
	content string
}

// fakeClaude stands in for a Claude Code session, as daemon/daemon_test.go's does: it listens on a
// messaging socket, keeps sessions/<pid>.json in its configuration directory, and answers each
// message with a delivered receipt, as Claude Code does for one it hands an idle session.
type fakeClaude struct {
	t      *testing.T
	sock   string
	record string
	// pid is this process, which a real session's would be: the daemon checks it is alive. Each
	// host's session has its own configuration directory, so sharing it doesn't matter.
	pid int
	got chan prompt
}

func newFakeClaude(t *testing.T, claudeDir string) *fakeClaude {
	t.Helper()
	f := &fakeClaude{
		t:    t,
		sock: filepath.Join(shortDir(t), "cc.sock"),
		pid:  os.Getpid(),
		got:  make(chan prompt, 10),
	}
	f.record = filepath.Join(claudeDir, "sessions", strconv.Itoa(f.pid)+".json")
	if err := os.MkdirAll(filepath.Dir(f.record), 0o700); err != nil {
		t.Fatal(err)
	}
	f.setStatus("idle")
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

// setStatus is Claude Code recording the session idle or busy.
func (f *fakeClaude) setStatus(st string) {
	data, err := json.Marshal(map[string]any{"pid": f.pid, "status": st, "messagingSocketPath": f.sock})
	if err != nil {
		f.t.Fatal(err)
	}
	// Written in place: the daemon reads half a record as busy, and looks again. A rename over it
	// could fail on Windows while the daemon has it open.
	if err := os.WriteFile(f.record, data, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

// serve reads one message, an auth line then the message line, and answers it.
func (f *fakeClaude) serve(conn net.Conn) {
	var lines []map[string]any
	sc := bufio.NewScanner(conn)
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			f.t.Errorf("not JSON: %q", sc.Text())
			conn.Close()
			return
		}
		lines = append(lines, m)
	}
	conn.Close()
	if len(lines) != 2 || lines[0]["type"] != "auth" || lines[1]["type"] != "user" {
		f.t.Errorf("got %v, want an auth line then a user message", lines)
		return
	}
	id, _ := lines[1]["msg_id"].(string)
	body, _ := lines[1]["message"].(map[string]any)
	content, _ := body["content"].(string)
	f.got <- prompt{id: id, content: content}

	from, _ := lines[1]["from"].(string)
	c, err := net.Dial("unix", strings.TrimPrefix(from, "uds:"))
	if err != nil {
		f.t.Errorf("dial the receipt socket %q: %v", from, err)
		return
	}
	defer c.Close()
	if err := json.NewEncoder(c).Encode(map[string]any{"type": "control", "action": "peer_message_status",
		"status": "delivered", "orig_msg_id": id, "msgV": 1}); err != nil {
		f.t.Errorf("write a receipt: %v", err)
	}
}

// next waits for the session's next prompt.
func (f *fakeClaude) next(t *testing.T) prompt {
	t.Helper()
	select {
	case p := <-f.got:
		return p
	case <-time.After(wait):
		t.Fatal("the session was handed nothing")
		return prompt{}
	}
}

// none checks the session is handed nothing for d, or has nothing waiting when d is 0.
func (f *fakeClaude) none(t *testing.T, d time.Duration) {
	t.Helper()
	// Checked first without waiting: select picks at random between a prompt already waiting and a
	// timer that has fired.
	select {
	case p := <-f.got:
		t.Fatalf("the session was handed %s:\n%s", p.id, p.content)
	default:
	}
	if d == 0 {
		return
	}
	select {
	case p := <-f.got:
		t.Fatalf("the session was handed %s:\n%s", p.id, p.content)
	case <-time.After(d):
	}
}
