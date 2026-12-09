package client

import "testing"

func TestClaudePID(t *testing.T) {
	ppid := func() int { return 4242 }
	for socket, want := range map[string]int{
		"/run/user/1000/cc-socks/1860160.sock": 1860160,
		"/tmp/cc.sock":                         4242,
		"":                                     4242,
	} {
		if got := ClaudePID(socket, ppid); got != want {
			t.Errorf("ClaudePID(%q) = %d, want %d", socket, got, want)
		}
	}
}

func TestClaudeHandle(t *testing.T) {
	h := ClaudeHandle([]string{"CLAUDE_CODE_MESSAGING_SOCKET=/s/77.sock", "CLAUDE_CODE_MESSAGING_TOKEN=t"}, func() int { return 1 })
	if h.ClaudeSocket != "/s/77.sock" || h.ClaudeToken != "t" || h.PID != 77 {
		t.Fatalf("got %+v", h)
	}
}
