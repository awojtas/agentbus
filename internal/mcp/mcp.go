// Package mcp serves tools over the Model Context Protocol's stdio transport: JSON-RPC 2.0, one
// message per line. It holds only what a tools-only server needs.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"slices"
)

// MaxLine bounds one message from the client. A message's text is at most wire.MaxText, which JSON
// escaping can grow sixfold, so this leaves ample room.
const MaxLine = 1 << 20

// versions are the protocol versions the server speaks, newest first.
var versions = []string{"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}

const (
	codeParse          = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
)

// Server is an MCP server with a fixed set of tools.
type Server struct {
	Name, Version string
	// Instructions is what the client may give its model about the server as a whole.
	Instructions string
	Tools        []Tool
}

// Tool is one tool. Call gets the call's arguments and its _meta, either of which may be empty, and
// is run one at a time.
type Tool struct {
	Name        string
	Description string
	InputSchema any
	Call        func(ctx context.Context, args, meta json.RawMessage) Result
}

// Result is a tool's answer. IsError tells the model the call failed, with Text saying why.
type Result struct {
	Text    string
	IsError bool
}

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Serve answers the requests read from in on out until in ends, returning nil then. It returns an
// error when a line is longer than MaxLine or in or out fails.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64<<10), MaxLine)
	enc := json.NewEncoder(out)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		resp := s.handle(ctx, line)
		if resp == nil {
			continue
		}
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return sc.Err()
}

// handle answers one line, or returns nil for a notification, which gets no answer.
func (s *Server) handle(ctx context.Context, line []byte) *response {
	null := json.RawMessage("null")
	if line[0] == '[' {
		// Batches left the protocol in 2025-06-18; no client this serves sends one.
		return &response{JSONRPC: "2.0", ID: null, Error: &rpcError{codeInvalidRequest, "batches aren't supported"}}
	}
	var req request
	if err := json.Unmarshal(line, &req); err != nil {
		return &response{JSONRPC: "2.0", ID: null, Error: &rpcError{codeParse, err.Error()}}
	}
	if len(req.ID) == 0 || string(req.ID) == "null" {
		return nil
	}
	resp := &response{JSONRPC: "2.0", ID: req.ID}
	result, err := s.dispatch(ctx, req)
	if err != nil {
		resp.Error = err
	} else {
		resp.Result = result
	}
	return resp
}

func (s *Server) dispatch(ctx context.Context, req request) (any, *rpcError) {
	switch req.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &p)
		v := versions[0]
		if slices.Contains(versions, p.ProtocolVersion) {
			v = p.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": v,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]string{"name": s.Name, "version": s.Version},
			"instructions":    s.Instructions,
		}, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		tools := make([]map[string]any, len(s.Tools))
		for i, t := range s.Tools {
			tools[i] = map[string]any{"name": t.Name, "description": t.Description, "inputSchema": t.InputSchema}
		}
		return map[string]any{"tools": tools}, nil
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
			Meta      json.RawMessage `json:"_meta"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, &rpcError{codeInvalidParams, err.Error()}
		}
		i := slices.IndexFunc(s.Tools, func(t Tool) bool { return t.Name == p.Name })
		if i < 0 {
			return nil, &rpcError{codeInvalidParams, "no tool " + p.Name}
		}
		r := s.Tools[i].Call(ctx, p.Arguments, p.Meta)
		return map[string]any{
			"content": []map[string]string{{"type": "text", "text": r.Text}},
			"isError": r.IsError,
		}, nil
	}
	return nil, &rpcError{codeMethodNotFound, "no method " + req.Method}
}
