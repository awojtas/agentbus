package claude

import "testing"

func TestPID(t *testing.T) {
	ppid := func() int { return 4242 }
	for socket, want := range map[string]int{
		"/run/user/1000/cc-socks/1860160.sock": 1860160,
		"/tmp/cc.sock":                         4242,
		"":                                     4242,
	} {
		if got := PID(socket, ppid); got != want {
			t.Errorf("PID(%q) = %d, want %d", socket, got, want)
		}
	}
}
