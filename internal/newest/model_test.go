//go:build linux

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

// stubModel answers every request to OpenAI's Responses API with one line of text, and holds a turn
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
	event := func(kind, data string) {
		fmt.Fprintf(w, "event: %s\ndata: {\"type\":%q,%s}\n\n", kind, kind, data)
		w.(http.Flusher).Flush()
	}
	event("response.created", `"response":{"id":"r1"}`)
	for _, text := range texts {
		_, rest, ok := strings.Cut(text, "[hold ")
		title, _, closed := strings.Cut(rest, "]")
		if !ok || !closed {
			continue
		}
		select {
		case <-s.gate(title):
		case <-r.Context().Done():
			return
		}
	}
	event("response.output_item.done", `"item":{"type":"message","role":"assistant","id":"m1","content":[{"type":"output_text","text":"Hello."}]}`)
	event("response.completed", `"response":{"id":"r1","usage":{"input_tokens":1,"input_tokens_details":null,"output_tokens":1,"output_tokens_details":null,"total_tokens":2}}`)
}
