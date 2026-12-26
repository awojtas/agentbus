// Package fakeclaude stands in for an idle Claude Code session, for tests that run agentbus's own
// binaries as other processes.
package fakeclaude

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strconv"
)

// Session is an idle Claude Code session run by this process: it keeps sessions/<pid>.json and takes
// messages on its socket without sending a receipt, which Claude Code does for a message it delivers
// at once.
type Session struct {
	ln     net.Listener
	record string
}

// Start serves socket as this process's session, with claudeDir as Claude Code's configuration
// folder, and calls got with the content of each message it is sent.
func Start(claudeDir, socket string, got func(content string)) (*Session, error) {
	s := &Session{record: filepath.Join(claudeDir, "sessions", strconv.Itoa(os.Getpid())+".json")}
	if err := os.MkdirAll(filepath.Dir(s.record), 0o700); err != nil {
		return nil, err
	}
	data, err := json.Marshal(map[string]any{"pid": os.Getpid(), "status": "idle", "messagingSocketPath": socket})
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(s.record, data, 0o600); err != nil {
		return nil, err
	}
	if s.ln, err = net.Listen("unix", socket); err != nil {
		os.Remove(s.record)
		return nil, err
	}
	go func() {
		for {
			conn, err := s.ln.Accept()
			if err != nil {
				return
			}
			go serve(conn, got)
		}
	}()
	return s, nil
}

// Close ends the session, taking its record with it.
func (s *Session) Close() error {
	os.Remove(s.record)
	return s.ln.Close()
}

// serve reads the auth line and the message, and passes on the message's content.
func serve(conn net.Conn, got func(string)) {
	defer conn.Close()
	sc := bufio.NewScanner(conn)
	sc.Buffer(nil, 1<<20)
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
	got(content)
}
