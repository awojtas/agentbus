package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/wire"
)

// Exit 0 means the message never arrives, so a script or an agent that reads only that isn't misled.
func TestWithdraw(t *testing.T) {
	start(t)
	r := runCLI("", env, "withdraw", "m1")
	if r.code != 0 || r.stderr != "" || r.stdout != "withdrawn m1 · thread t1 · host2/bob never gets it\n" {
		t.Errorf("withdraw = %d %q %q", r.code, r.stdout, r.stderr)
	}
	r = runCLI("", env, "withdraw", "late")
	if r.code != 1 || r.stdout != "" || !strings.Contains(r.stderr, "too late to withdraw late") {
		t.Errorf("a late withdraw = %d %q %q", r.code, r.stdout, r.stderr)
	}
	r = runCLI("", env, "withdraw", "away")
	if r.code != 1 || r.stdout != "" || !strings.Contains(r.stderr, "The request stands") ||
		!strings.HasSuffix(r.stderr, "\nnot withdrawn yet: away · thread t1 · queued, withdrawal asked for\n") {
		t.Errorf("an unsettled withdraw = %d %q %q", r.code, r.stdout, r.stderr)
	}
	var m wire.Message
	r = runCLI("", env, "withdraw", "away", "--json")
	if r.code != 1 || json.Unmarshal([]byte(r.stdout), &m) != nil || !m.Withdrawing {
		t.Errorf("an unsettled withdraw --json = %d %q %q", r.code, r.stdout, r.stderr)
	}
	for _, args := range [][]string{{"withdraw"}, {"withdraw", ""}, {"withdraw", "a", "b"}} {
		if r := runCLI("", env, args...); r.code != 2 {
			t.Errorf("%q = %d, want 2", args, r.code)
		}
	}
}

func TestMCPWithdraw(t *testing.T) {
	startMCP(t)
	_, res := mcpCalls(t, env,
		`{"name":"withdraw","arguments":{"message":"m1"}}`,
		`{"name":"withdraw","arguments":{"message":"away"}}`,
		`{"name":"withdraw","arguments":{}}`,
	)
	for i, want := range []struct {
		isError bool
		text    string
	}{{false, "withdrawn m1"}, {true, "not withdrawn yet: away"}, {true, "message is required"}} {
		if res[i].isError != want.isError || !strings.Contains(res[i].text, want.text) {
			t.Errorf("call %d = %+v, want %+v", i, res[i], want)
		}
	}
}

func TestListedSaysAQueuedMessagesID(t *testing.T) {
	for want, m := range map[string]wire.Message{
		"queued, message m1":                       {ID: "m1", State: wire.StateQueued},
		"queued, withdrawal asked for, message m1": {ID: "m1", State: wire.StateQueued, Withdrawing: true},
		"withdrawn": {ID: "m1", State: wire.StateWithdrawn},
	} {
		if got := listed(m); got != want {
			t.Errorf("listed = %q, want %q", got, want)
		}
	}
}
