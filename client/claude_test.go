package client

import "testing"

func TestClaudeHandle(t *testing.T) {
	h := ClaudeHandle([]string{"CLAUDE_CODE_MESSAGING_SOCKET=/s/77.sock", "CLAUDE_CODE_MESSAGING_TOKEN=t"}, func() int { return 1 })
	if h.ClaudeSocket != "/s/77.sock" || h.ClaudeToken != "t" || h.PID != 77 {
		t.Fatalf("got %+v", h)
	}
}
