package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/wire"
)

// startMCP is start's fake daemon, but naming CODEX_THREAD_ID and CLAUDE_CODE_SESSION_ID among its
// identity variables, as a host with Codex sessions, or without Spammy, does.
func startMCP(t *testing.T) *fakeDaemon {
	t.Helper()
	d := &fakeDaemon{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/config" {
			_ = json.NewEncoder(w).Encode(wire.Config{Protocol: wire.ProtocolVersion, Host: "host1",
				IdentityVars: []string{"CODEX_THREAD_ID", "SPAMMY_SESSION_ID", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_MESSAGING_SOCKET"}})
			return
		}
		d.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
	return d
}

type toolResult struct {
	text    string
	isError bool
}

// mcpCalls runs `agentbus mcp` on a tools/list and then one tools/call per call, each
// `{"name": ..., "arguments": ..., "_meta": ...}` as raw JSON, and returns the tool names listed and
// each call's result.
func mcpCalls(t *testing.T, env []string, calls ...string) ([]string, []toolResult) {
	t.Helper()
	lines := []string{
		`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
	}
	for i, c := range calls {
		lines = append(lines, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":%s}`, i+2, c))
	}
	r := runCLI(strings.Join(lines, "\n")+"\n", env, "mcp")
	if r.code != 0 || r.stderr != "" {
		t.Fatalf("mcp = %d %q", r.code, r.stderr)
	}
	var names []string
	var results []toolResult
	sc := bufio.NewScanner(strings.NewReader(r.stdout))
	for sc.Scan() {
		var resp struct {
			ID     int
			Result struct {
				Tools   []struct{ Name string }
				Content []struct{ Text string }
				IsError bool
			}
			Error any
		}
		if err := json.Unmarshal(sc.Bytes(), &resp); err != nil || resp.Error != nil {
			t.Fatalf("response %q: %v", sc.Text(), err)
		}
		switch {
		case resp.ID == 1:
			for _, tl := range resp.Result.Tools {
				names = append(names, tl.Name)
			}
		case resp.ID >= 2:
			if len(resp.Result.Content) != 1 {
				t.Fatalf("response %q has %d contents", sc.Text(), len(resp.Result.Content))
			}
			results = append(results, toolResult{resp.Result.Content[0].Text, resp.Result.IsError})
		}
	}
	if len(results) != len(calls) {
		t.Fatalf("got %d results for %d calls: %q", len(results), len(calls), r.stdout)
	}
	return names, results
}

func TestMCPToolsAreTheCLIs(t *testing.T) {
	d := startMCP(t)
	names, res := mcpCalls(t, env,
		`{"name":"list","arguments":{}}`,
		`{"name":"list","arguments":{"role":"sre","all":true}}`,
		`{"name":"send","arguments":{"to":"host2/bob","text":"-5 degrees\nand a second line\n"}}`,
		`{"name":"send","arguments":{"role":"ci-engineer","group":"agentbus","text":"hi"}}`,
		`{"name":"reply","arguments":{"thread":"t9","text":"ok"}}`,
		`{"name":"inbox","arguments":{"limit":5}}`,
	)
	if !slices.Equal(names, []string{"list", "send", "reply", "withdraw", "inbox", "thread", "threads"}) {
		t.Fatalf("tools = %q", names)
	}
	for i, r := range res {
		if r.isError {
			t.Fatalf("call %d failed: %q", i, r.text)
		}
	}
	// The answers are what the CLI prints.
	if want := runCLI("", env, "list").stdout; res[0].text != want {
		t.Errorf("list = %q, want %q", res[0].text, want)
	}
	if res[1].text != "host2/bob  codex  busy  agentbus  ci-engineer,sre\n" {
		t.Errorf("list role = %q", res[1].text)
	}
	if !sentLine.MatchString(res[2].text) {
		t.Errorf("send = %q", res[2].text)
	}
	if !strings.HasPrefix(res[5].text, "t1  ") {
		t.Errorf("inbox = %q", res[5].text)
	}
	sends := d.sends[:3]
	// Text reaches the daemon as given: a leading dash is text, and only one trailing newline, which
	// is how standard input ends, is dropped.
	if sends[0].To != "host2/bob" || sends[0].Text != "-5 degrees\nand a second line" || sends[0].From["SPAMMY_SESSION_ID"] != "spammy-1" {
		t.Errorf("send reached the daemon as %+v", sends[0])
	}
	if sends[1].Role != "ci-engineer" || sends[1].Group != "agentbus" || sends[1].To != "" {
		t.Errorf("send by role reached the daemon as %+v", sends[1])
	}
	if sends[2].Thread != "t9" || sends[2].Text != "ok" {
		t.Errorf("reply reached the daemon as %+v", sends[2])
	}
	if len(d.inboxes) != 1 || d.inboxes[0].Limit != 5 {
		t.Errorf("inbox reached the daemon as %+v", d.inboxes)
	}
}

// inbox and threads cut a message to its first line and 80 characters; thread is how an agent reads
// it whole.
func TestMCPReadsAThreadBack(t *testing.T) {
	d := startThreads(t)
	_, res := mcpCalls(t, env,
		`{"name":"thread","arguments":{"thread":"long"}}`,
		`{"name":"thread","arguments":{"thread":"t1","limit":1}}`,
		`{"name":"threads","arguments":{}}`,
		`{"name":"threads","arguments":{"session":"host2/bob","limit":2,"before":"42"}}`,
		`{"name":"thread","arguments":{}}`,
		`{"name":"thread","arguments":{"thread":"nope"}}`,
		`{"name":"threads","arguments":{"limit":-1}}`,
	)
	if res[0].isError || !strings.Contains(res[0].text, longText) {
		t.Errorf("thread = %+v, want the whole of %q", res[0], longText)
	}
	if want := runCLI("", env, "threads").stdout; res[2].isError || res[2].text != want {
		t.Errorf("threads = %+v, want %q", res[2], want)
	}
	for _, q := range []string{"GET /v1/threads/t1?limit=1", "GET /v1/threads?before=42&limit=2&session=host2%2Fbob"} {
		if !slices.Contains(d.queries, q) {
			t.Errorf("no query %q in %q", q, d.queries)
		}
	}
	for i, want := range map[int]string{4: "thread is required", 5: "no thread", 6: "--limit can't be negative"} {
		if !res[i].isError || !strings.Contains(res[i].text, want) {
			t.Errorf("call %d = %+v, want an error containing %q", i, res[i], want)
		}
	}
}

func TestMCPRefusals(t *testing.T) {
	d := startMCP(t)
	_, res := mcpCalls(t, env,
		`{"name":"send","arguments":{"to":"bob","text":"hi"}}`,
		`{"name":"reply","arguments":{"thread":"nope","text":"ok"}}`,
		`{"name":"send","arguments":{"to":"host2/bob","role":"sre","text":"hi"}}`,
		`{"name":"send","arguments":{"to":"host2/bob","text":"  "}}`,
		`{"name":"send","arguments":{"to":"host2/bob","txt":"hi"}}`,
		`{"name":"inbox","arguments":{"limit":-1}}`,
		`{"name":"reply","arguments":{"text":"ok"}}`,
		`{"name":"send","arguments":{"to":"carl","text":"hi"}}`,
	)
	want := []string{
		"the matching live sessions:\n  host1/bob\n  host2/bob, not heard from since " + brokerStart.Local().Format("2006-01-02 15:04") + "\nnot sent: more than one session is titled \"bob\"",
		"no thread nope",
		"give to or role, not both",
		"agentbus send: text is empty",
		`json: unknown field "txt"`,
		"agentbus inbox: --limit can't be negative",
		"thread is required",
		// A near miss is refused with the closest live sessions, as the CLI shows them.
		"the closest live sessions:\n  host2/carol\nnot sent: no session is \"carl\"",
	}
	for i, w := range want {
		if !res[i].isError || !strings.Contains(res[i].text, w) {
			t.Errorf("call %d = %+v, want an error containing %q", i, res[i], w)
		}
		// The CLI's usage text names its flags, which a tool's caller can't give.
		if strings.Contains(res[i].text, "usage:") {
			t.Errorf("call %d's error carries the CLI's usage: %q", i, res[i].text)
		}
	}
	if len(d.sends) != 3 {
		t.Errorf("a refused call reached the daemon: %+v", d.sends[3:])
	}

	setConnect(t, func() (*http.Client, string, error) { return nil, "", fmt.Errorf("dial: %w", client.ErrNotRunning) })
	if _, res = mcpCalls(t, env, `{"name":"list","arguments":{}}`); !res[0].isError || !strings.Contains(res[0].text, "daemon") {
		t.Errorf("list with no daemon = %+v", res[0])
	}
}

// Codex starts an MCP server with almost none of its environment and names the calling thread in
// each call's _meta.
func TestMCPCodexThread(t *testing.T) {
	d := startMCP(t)
	codexEnv := []string{"PATH=/bin", "CODEX_THREAD_ID=stale"}
	_, res := mcpCalls(t, codexEnv,
		`{"name":"send","arguments":{"to":"host2/bob","text":"hi"},"_meta":{"x-codex-turn-metadata":{"thread_id":"th-1","turn_id":"x"}}}`,
		`{"name":"inbox","arguments":{},"_meta":{"x-codex-turn-metadata":{"thread_id":"th-2"}}}`,
	)
	for i, r := range res {
		if r.isError {
			// The fake daemon refuses a sender without SPAMMY_SESSION_ID; only the identity matters here.
			if !strings.Contains(r.text, "isn't registered") {
				t.Errorf("call %d = %+v", i, r)
			}
		}
	}
	if len(d.sends) != 1 || d.sends[0].From["CODEX_THREAD_ID"] != "th-1" {
		t.Errorf("send's identity = %+v", d.sends)
	}
	if len(d.inboxes) != 1 || d.inboxes[0].From["CODEX_THREAD_ID"] != "th-2" {
		t.Errorf("inbox's identity = %+v", d.inboxes)
	}
}

// Claude Code keeps one MCP server across /clear and /resume, with the environment of the session it
// started in, while sessions/<pid>.json follows the session the process now holds.
func TestMCPClaudeSessionFollowsClear(t *testing.T) {
	d := startMCP(t)
	dir := t.TempDir()
	record := func(id, socket string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(dir, "sessions"), 0o700); err != nil {
			t.Fatal(err)
		}
		data := fmt.Sprintf(`{"pid":4242,"sessionId":%q,"messagingSocketPath":%q,"status":"idle"}`, id, socket)
		if err := os.WriteFile(filepath.Join(dir, "sessions", "4242.json"), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const sock = "/tmp/cc-socks/4242.sock"
	claudeEnv := []string{"CLAUDE_CONFIG_DIR=" + dir, "CLAUDE_CODE_SESSION_ID=before-clear",
		"CLAUDE_CODE_MESSAGING_SOCKET=" + sock, "CLAUDE_CODE_MESSAGING_TOKEN=tok"}
	send := `{"name":"send","arguments":{"to":"host2/bob","text":"hi"}}`
	inbox := `{"name":"inbox","arguments":{}}`

	record("after-clear", sock)
	mcpCalls(t, claudeEnv, send, inbox)
	// A record for another socket is another Claude Code process that reused the PID.
	record("someone-else", "/tmp/cc-socks/other.sock")
	mcpCalls(t, claudeEnv, send)
	os.Remove(filepath.Join(dir, "sessions", "4242.json"))
	mcpCalls(t, claudeEnv, send)

	var got []string
	for _, s := range d.sends {
		got = append(got, s.From["CLAUDE_CODE_SESSION_ID"])
	}
	if want := []string{"after-clear", "before-clear", "before-clear"}; !slices.Equal(got, want) {
		t.Errorf("sends' identities = %q, want %q", got, want)
	}
	if len(d.inboxes) != 1 || d.inboxes[0].From["CLAUDE_CODE_SESSION_ID"] != "after-clear" {
		t.Errorf("inbox's identity = %+v", d.inboxes)
	}
}

// OpenCode runs many sessions in one process and doesn't tell an MCP server which one is calling, so
// the server must not send as whichever session its environment happens to name.
func TestMCPRefusesOpenCode(t *testing.T) {
	d := startMCP(t)
	_, res := mcpCalls(t, append(slices.Clone(env), "OPENCODE=1"), `{"name":"send","arguments":{"to":"host2/bob","text":"hi"}}`)
	if !res[0].isError || !strings.Contains(res[0].text, "OpenCode") || len(d.sends) != 0 {
		t.Fatalf("send from OpenCode = %+v; daemon got %+v", res[0], d.sends)
	}
	// A command OpenCode runs, which its plugin gives OPENCODE_SESSION_ID, knows its session.
	_, res = mcpCalls(t, append(slices.Clone(env), "OPENCODE=1", "OPENCODE_SESSION_ID=ses_1"), `{"name":"list","arguments":{}}`)
	if res[0].isError {
		t.Fatalf("list with OPENCODE_SESSION_ID = %+v", res[0])
	}
}

// initializeInstructions is the instructions the MCP server answers initialize with.
func initializeInstructions(t *testing.T) string {
	t.Helper()
	startMCP(t)
	r := runCLI(`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`+"\n", env, "mcp")
	var resp struct{ Result struct{ Instructions string } }
	if err := json.Unmarshal([]byte(r.stdout), &resp); err != nil {
		t.Fatalf("initialize = %q: %v", r.stdout, err)
	}
	return resp.Result.Instructions
}

func TestMCPQueuedSaysWhy(t *testing.T) {
	d := startMCP(t)
	d.queue = true
	d.sessions = []wire.Session{{ID: "s2", Host: "host2", Title: "bob", Status: wire.StatusBusy, Waiting: true, LastSeen: sent}}
	_, res := mcpCalls(t, env,
		`{"name":"send","arguments":{"role":"ci-engineer","text":"hi"}}`,
		`{"name":"reply","arguments":{"thread":"t9","text":"ok"}}`,
	)
	const why = "queued: host2/bob is waiting on a person; it's delivered once they answer and its turn ends, so don't send it again; `agentbus withdraw "
	for i, last := range []string{" · thread t1 · queued · to host2/bob\n", " · thread t9 · queued\n"} {
		if r := res[i]; r.isError || !strings.HasPrefix(r.text, why) || !strings.HasSuffix(r.text, last) {
			t.Errorf("call %d = %+v", i, r)
		}
	}
	if got := initializeInstructions(t); !strings.Contains(got, "A queued message arrives once its recipient can take it, so don't send it again; if it stops being true first, withdraw takes it back.") {
		t.Errorf("instructions = %q", got)
	}
}

// An agent told not to poll for a reply also needs to know a send that fails or still waits later comes back to it,
// as instructions.Agent says.
func TestMCPInstructionsSayAFailedOrWaitingSendComesBack(t *testing.T) {
	if got := initializeInstructions(t); !strings.Contains(got, "fails after send returned, or is still queued half an hour later, an agentbus notice arrives the same way") {
		t.Errorf("instructions = %q", got)
	}
}

// A send that never reached the broker is safe to make again, as instructions.Agent
// says; without that an agent either gives up or retries a send that may already have gone.
func TestMCPInstructionsSayASendThatSentNothingCanBeSentAgain(t *testing.T) {
	if got := initializeInstructions(t); !strings.Contains(got, "A send or reply that fails saying nothing was sent can be sent again in a few minutes.") {
		t.Errorf("instructions = %q", got)
	}
}
