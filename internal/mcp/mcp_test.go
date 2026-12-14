package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func testServer(calls *[]string) *Server {
	return &Server{
		Name:         "agentbus",
		Version:      "v1.2.3",
		Instructions: "use the tools",
		Tools: []Tool{{
			Name:        "echo",
			Description: "echoes",
			InputSchema: map[string]any{"type": "object"},
			Call: func(_ context.Context, args, meta json.RawMessage) Result {
				*calls = append(*calls, string(args)+" "+string(meta))
				var a struct{ Text string }
				_ = json.Unmarshal(args, &a)
				return Result{Text: a.Text, IsError: a.Text == "fail"}
			},
		}},
	}
}

// exchange serves the request lines and returns each response line, decoded.
func exchange(t *testing.T, s *Server, lines ...string) []map[string]any {
	t.Helper()
	var out strings.Builder
	if err := s.Serve(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	var got []map[string]any
	sc := bufio.NewScanner(strings.NewReader(out.String()))
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("response %q isn't JSON: %v", sc.Text(), err)
		}
		if m["jsonrpc"] != "2.0" {
			t.Errorf("response %q isn't JSON-RPC 2.0", sc.Text())
		}
		got = append(got, m)
	}
	return got
}

func errCode(m map[string]any) float64 {
	e, _ := m["error"].(map[string]any)
	c, _ := e["code"].(float64)
	return c
}

func TestInitialize(t *testing.T) {
	var calls []string
	got := exchange(t, testServer(&calls),
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"c","version":"1"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":"two","method":"initialize","params":{"protocolVersion":"1999-01-01"}}`,
		`{"jsonrpc":"2.0","id":3,"method":"ping"}`,
	)
	if len(got) != 3 {
		t.Fatalf("got %d responses, want 3 (none to a notification): %v", len(got), got)
	}
	r := got[0]["result"].(map[string]any)
	if got[0]["id"] != float64(1) || r["protocolVersion"] != "2025-06-18" || r["instructions"] != "use the tools" {
		t.Errorf("initialize = %v", got[0])
	}
	if info := r["serverInfo"].(map[string]any); info["name"] != "agentbus" || info["version"] != "v1.2.3" {
		t.Errorf("serverInfo = %v", info)
	}
	if _, ok := r["capabilities"].(map[string]any)["tools"]; !ok {
		t.Errorf("capabilities = %v, want tools", r["capabilities"])
	}
	// A version the server doesn't know gets the newest it does; the client decides whether to go on.
	if got[1]["id"] != "two" || got[1]["result"].(map[string]any)["protocolVersion"] != versions[0] {
		t.Errorf("initialize with an unknown version = %v", got[1])
	}
	if _, ok := got[2]["result"].(map[string]any); !ok || got[2]["id"] != float64(3) {
		t.Errorf("ping = %v", got[2])
	}
}

func TestTools(t *testing.T) {
	var calls []string
	got := exchange(t, testServer(&calls),
		`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"progressToken":0}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hi"},"_meta":{"k":"v"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"text":"fail"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nope","arguments":{}}}`,
	)
	if len(got) != 4 {
		t.Fatalf("got %d responses: %v", len(got), got)
	}
	tools := got[0]["result"].(map[string]any)["tools"].([]any)
	tool := tools[0].(map[string]any)
	if len(tools) != 1 || tool["name"] != "echo" || tool["description"] != "echoes" || tool["inputSchema"].(map[string]any)["type"] != "object" {
		t.Errorf("tools/list = %v", got[0])
	}
	text := func(m map[string]any) (string, bool) {
		r := m["result"].(map[string]any)
		c := r["content"].([]any)[0].(map[string]any)
		if c["type"] != "text" {
			t.Errorf("content %v isn't text", c)
		}
		isErr, _ := r["isError"].(bool)
		return c["text"].(string), isErr
	}
	if s, isErr := text(got[1]); s != "hi" || isErr {
		t.Errorf("call = %v", got[1])
	}
	if s, isErr := text(got[2]); s != "fail" || !isErr {
		t.Errorf("failing call = %v", got[2])
	}
	if errCode(got[3]) != codeInvalidParams {
		t.Errorf("unknown tool = %v", got[3])
	}
	if len(calls) != 2 || calls[0] != `{"text":"hi"} {"k":"v"}` {
		t.Errorf("tool got %q", calls)
	}
}

func TestBadRequests(t *testing.T) {
	var calls []string
	got := exchange(t, testServer(&calls),
		`not json`,
		`[{"jsonrpc":"2.0","id":1,"method":"ping"}]`,
		`{"jsonrpc":"2.0","id":2,"method":"server/discover"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":"x"}`,
		`{"jsonrpc":"2.0","method":"notifications/unknown"}`,
		``,
		`{"jsonrpc":"2.0","id":4,"method":"ping"}`,
	)
	want := []float64{codeParse, codeInvalidRequest, codeMethodNotFound, codeInvalidParams, 0}
	if len(got) != len(want) {
		t.Fatalf("got %d responses, want %d: %v", len(got), len(want), got)
	}
	for i, w := range want {
		if errCode(got[i]) != w {
			t.Errorf("response %d = %v, want code %v", i, got[i], w)
		}
	}
	if got[0]["id"] != nil {
		t.Errorf("a parse error's id = %v, want null", got[0]["id"])
	}
}

func TestLineTooLong(t *testing.T) {
	var calls []string
	var out strings.Builder
	in := `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":"` + strings.Repeat("a", MaxLine) + `"}}` + "\n"
	if err := testServer(&calls).Serve(context.Background(), strings.NewReader(in), &out); !errors.Is(err, bufio.ErrTooLong) {
		t.Fatalf("Serve = %v, want %v", err, bufio.ErrTooLong)
	}
}
