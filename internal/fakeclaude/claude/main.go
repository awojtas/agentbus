// Command claude stands in for Claude Code where agentbus runs as a person installs it, with no
// sign-in (scripts/standalone-check.sh). It does what agentbus relies on:
//
//	claude                                               a session in this folder, until terminated
//	claude mcp add --scope user <name> -- <command>...   as `agentbus setup` runs it
//	claude mcp remove --scope user <name>                as `agentbus setup --undo` runs it
//
// A session runs the SessionStart hooks in settings.json, then writes session.env in its folder, the
// environment its agent's commands have, and appends each message it gets to inbox.txt there.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/awojtas/agentbus/v3/internal/fakeclaude"
)

func main() {
	home, err := os.UserHomeDir()
	if err == nil {
		switch a := os.Args[1:]; {
		case len(a) == 0:
			err = session(filepath.Join(home, ".claude"))
		case len(a) > 6 && slices.Equal(a[:4], []string{"mcp", "add", "--scope", "user"}) && a[5] == "--":
			err = editMCP(home, a[4], map[string]any{"type": "stdio", "command": a[6], "args": a[7:]})
		case len(a) == 5 && slices.Equal(a[:4], []string{"mcp", "remove", "--scope", "user"}):
			err = editMCP(home, a[4], nil)
		default:
			err = fmt.Errorf("the stand-in for Claude Code doesn't know %q", a)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "claude:", err)
		os.Exit(1)
	}
}

func session(claudeDir string) error {
	// agentbus reads the session's process from the socket's name.
	socket := filepath.Join(os.Getenv("XDG_RUNTIME_DIR"), fmt.Sprintf("%d.sock", os.Getpid()))
	s, err := fakeclaude.Start(claudeDir, socket, func(content string) {
		f, err := os.OpenFile("inbox.txt", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err == nil {
			_, err = fmt.Fprintln(f, content)
			err = errors.Join(err, f.Close())
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "claude:", err)
		}
	})
	if err != nil {
		return err
	}
	defer s.Close()
	const token = "stand-in"
	os.Setenv("CLAUDE_CODE_MESSAGING_SOCKET", socket)
	os.Setenv("CLAUDE_CODE_MESSAGING_TOKEN", token)
	if err := startHooks(claudeDir); err != nil {
		return err
	}
	env := fmt.Sprintf("export CLAUDE_CODE_MESSAGING_SOCKET='%s' CLAUDE_CODE_MESSAGING_TOKEN='%s'\n", socket, token)
	if err := os.WriteFile("session.env", []byte(env), 0o600); err != nil {
		return err
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, os.Interrupt)
	<-stop
	return nil
}

// startHooks runs settings.json's SessionStart hooks through a shell, as Claude Code does.
func startHooks(claudeDir string) error {
	data, err := os.ReadFile(filepath.Join(claudeDir, "settings.json"))
	if err != nil {
		return err
	}
	var settings struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(data, &settings); err != nil {
		return err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	in, err := json.Marshal(map[string]string{"hook_event_name": "SessionStart", "session_id": "stand-in", "cwd": cwd})
	if err != nil {
		return err
	}
	for _, group := range settings.Hooks["SessionStart"] {
		for _, h := range group.Hooks {
			cmd := exec.Command("sh", "-c", h.Command)
			cmd.Stdin = bytes.NewReader(in)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if err := cmd.Run(); err != nil {
				return fmt.Errorf("SessionStart hook %q: %w", h.Command, err)
			}
		}
	}
	return nil
}

// editMCP sets, or with a nil server removes, name in .claude.json's user-scope MCP servers.
func editMCP(home, name string, server map[string]any) error {
	path := filepath.Join(home, ".claude.json")
	doc := map[string]any{}
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if len(data) > 0 {
		if err := json.Unmarshal(data, &doc); err != nil {
			return err
		}
	}
	servers, _ := doc["mcpServers"].(map[string]any)
	if servers == nil {
		servers = map[string]any{}
	}
	if server == nil {
		delete(servers, name)
	} else {
		servers[name] = server
	}
	doc["mcpServers"] = servers
	if data, err = json.MarshalIndent(doc, "", "  "); err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}
