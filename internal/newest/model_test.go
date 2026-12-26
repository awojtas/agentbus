//go:build linux || windows

package newest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

// stubModel answers every request to OpenAI's Responses API, which Codex uses, or Anthropic's Messages
// API, which Claude Code does, with one line of text. It holds a turn
// whose conversation has a holdPrompt open until its title is released.
type stubModel struct {
	*httptest.Server
	mu sync.Mutex
	// asked is each request's user messages, oldest request first.
	asked [][]string
	held  map[string]chan struct{}
}

func holdPrompt(title string) string { return "[hold " + title + "] Say hello." }

func startStubModel(t *testing.T) *stubModel {
	t.Helper()
	s := &stubModel{held: map[string]chan struct{}{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/responses", s.respond)
	mux.HandleFunc("POST /v1/messages", s.message)
	s.Server = httptest.NewServer(mux)
	t.Cleanup(func() {
		s.CloseClientConnections()
		s.Close()
	})
	return s
}

func (s *stubModel) gate(title string) chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held[title] == nil {
		s.held[title] = make(chan struct{})
	}
	return s.held[title]
}

func (s *stubModel) release(title string) { close(s.gate(title)) }

// conversation is the user messages of the latest request that has text in one, or nil.
func (s *stubModel) conversation(text string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, texts := range slices.Backward(s.asked) {
		if count(texts, text) > 0 {
			return texts
		}
	}
	return nil
}

func (s *stubModel) respond(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	var req struct {
		Input []struct {
			Role    string `json:"role"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"input"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var texts []string
	for _, in := range req.Input {
		for _, c := range in.Content {
			if in.Role == "user" {
				texts = append(texts, c.Text)
			}
		}
	}
	s.mu.Lock()
	s.asked = append(s.asked, texts)
	s.mu.Unlock()

	w.Header().Set("Content-Type", "text/event-stream")
	sendEvent(w, "response.created", `"response":{"id":"r1"}`)
	if !s.hold(r, texts) {
		return
	}
	sendEvent(w, "response.output_item.done", `"item":{"type":"message","role":"assistant","id":"m1","content":[{"type":"output_text","text":"Hello."}]}`)
	sendEvent(w, "response.completed", `"response":{"id":"r1","usage":{"input_tokens":1,"input_tokens_details":null,"output_tokens":1,"output_tokens_details":null,"total_tokens":2}}`)
}

// message answers a request to the Messages API. Only a turn's carries tools, so one without, such as
// for the session's title, is answered but isn't the conversation.
func (s *stubModel) message(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Tools    []json.RawMessage `json:"tools"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var texts []string
	for _, m := range req.Messages {
		if m.Role != "user" {
			continue
		}
		var text string
		var blocks []struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(m.Content, &text) == nil {
			texts = append(texts, text)
		} else if json.Unmarshal(m.Content, &blocks) == nil {
			for _, b := range blocks {
				texts = append(texts, b.Text)
			}
		}
	}
	turn := len(req.Tools) > 0
	if turn {
		s.mu.Lock()
		s.asked = append(s.asked, texts)
		s.mu.Unlock()
	}

	w.Header().Set("Content-Type", "text/event-stream")
	sendEvent(w, "message_start", `"message":{"id":"m1","type":"message","role":"assistant","model":"stub","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":1}}`)
	if turn && !s.hold(r, texts) {
		return
	}
	sendEvent(w, "content_block_start", `"index":0,"content_block":{"type":"text","text":""}`)
	sendEvent(w, "content_block_delta", `"index":0,"delta":{"type":"text_delta","text":"Hello."}`)
	sendEvent(w, "content_block_stop", `"index":0`)
	sendEvent(w, "message_delta", `"delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":1}`)
	sendEvent(w, "message_stop", `"stop":true`)
}

// hold waits for the release of each title the conversation has a holdPrompt for, and reports whether
// the harness is still there for an answer.
func (s *stubModel) hold(r *http.Request, texts []string) bool {
	for _, text := range texts {
		_, rest, ok := strings.Cut(text, "[hold ")
		title, _, closed := strings.Cut(rest, "]")
		if !ok || !closed {
			continue
		}
		select {
		case <-s.gate(title):
		case <-r.Context().Done():
			return false
		}
	}
	return true
}

func sendEvent(w http.ResponseWriter, kind, data string) {
	fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q,%s}\n\n", kind, kind, data)
	w.(http.Flusher).Flush()
}
