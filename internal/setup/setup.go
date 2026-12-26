// Package setup installs, and undoes, what each harness on a workstation needs to use agentbus
// without a host: hooks that register its sessions and give its agents the instructions, Codex's
// sandbox rule, the MCP server, and the OpenCode plugin (docs/api.md, Setup).
package setup

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"

	"github.com/awojtas/agentbus/v3/instructions"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/opencode"
)

// Result is what setup did to one item.
type Result string

const (
	Added     Result = "added"
	Removed   Result = "removed"
	Unchanged Result = "unchanged"
	Skipped   Result = "skipped"
	Failed    Result = "failed"
)

// Step is one item of one harness's setup.
type Step struct {
	Harness string `json:"harness"`
	Item    string `json:"item"`
	Path    string `json:"path,omitempty"`
	Result  Result `json:"result"`
	Detail  string `json:"detail,omitempty"`
	// Version is the harness's own, where Install reads it: OpenCode's, or empty when it can't.
	Version string `json:"version,omitempty"`
}

// HookPrefix starts every hook command setup writes, which is how undo finds them.
const HookPrefix = "agentbus hook "

// marker heads what setup writes into a file the user also edits, so undo removes only its own.
const marker = "# Written by agentbus setup."

// codexMCP is Codex's MCP server table. Codex starts the server with almost none of its
// environment, so it passes on what locates the daemon's local endpoint.
const codexMCP = marker + `
[mcp_servers.agentbus]
command = "agentbus"
args = ["mcp"]
env_vars = ["XDG_RUNTIME_DIR", "LOCALAPPDATA"]
`

const codexMCPHeader = "[mcp_servers.agentbus]"

// codexRule is the rule file's content: the rule, after a comment naming its writer.
const codexRule = marker + " It lets agents reach the daemon from Codex's sandbox.\n" + instructions.CodexRule

// ownRule matches the rule file any release's setup writes, whichever commands its rule allows, and
// not one with anything added.
var ownRule = regexp.MustCompile(`^` + regexp.QuoteMeta(marker) + `[^\n]*\nprefix_rule\(pattern=\["agentbus", \[[^\]\n]*\]\], decision="allow"\)\n$`)

// lookPath and run find and run a CLI, and openCodeVersion asks OpenCode its version; tests replace
// them.
var (
	lookPath        = exec.LookPath
	run             = runCommand
	openCodeVersion = opencode.Version
)

func runCommand(name string, args ...string) error {
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, bytes.TrimSpace(out))
	}
	return nil
}

// Install sets up every harness on this workstation, and leaves alone what is already set up. It
// carries on past an item that fails, and returns an error naming every failure.
func Install() ([]Step, error) { return apply(true) }

// Undo removes what Install wrote, and nothing it didn't.
func Undo() ([]Step, error) { return apply(false) }

func apply(install bool) ([]Step, error) {
	var steps []Step
	var errs []error
	add := func(harness, item, path string, f func() (Result, string, error)) {
		r, detail, err := f()
		if err != nil {
			r, detail = Failed, err.Error()
			errs = append(errs, fmt.Errorf("%s %s: %w", harness, item, err))
		}
		steps = append(steps, Step{Harness: harness, Item: item, Path: path, Result: r, Detail: detail})
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}

	claudeDir := envOr("CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"))
	if present(claudeDir, "claude") {
		settings := filepath.Join(claudeDir, "settings.json")
		add("Claude Code", "hooks", settings, func() (Result, string, error) {
			return editHooks(settings, install, map[string]hook{"SessionStart": {HookPrefix + "claude", 10}})
		})
		// Claude Code keeps its user-scope MCP servers in .claude.json, beside its folder unless
		// CLAUDE_CONFIG_DIR moves both.
		claudeJSON := filepath.Join(home, ".claude.json")
		if d := os.Getenv("CLAUDE_CONFIG_DIR"); d != "" {
			claudeJSON = filepath.Join(d, ".claude.json")
		}
		add("Claude Code", "MCP server", claudeJSON, func() (Result, string, error) {
			return claudeMCP(claudeJSON, install)
		})
	}

	codexDir := envOr("CODEX_HOME", filepath.Join(home, ".codex"))
	if present(codexDir, "codex") {
		hooks := filepath.Join(codexDir, "hooks.json")
		add("Codex", "hooks", hooks, func() (Result, string, error) {
			// Codex runs hooks in its shared app-server, whose process outlives the session, so the
			// session's end is what unregisters it. Codex cuts a SessionEnd hook off at 3 seconds.
			return editHooks(hooks, install, map[string]hook{
				"SessionStart": {HookPrefix + "codex", 10},
				"SessionEnd":   {HookPrefix + "codex", 3},
			})
		})
		rule := filepath.Join(codexDir, "rules", "agentbus.rules")
		add("Codex", "sandbox rule", rule, func() (Result, string, error) { return codexRuleFile(rule, install) })
		config := filepath.Join(codexDir, "config.toml")
		add("Codex", "MCP server", config, func() (Result, string, error) { return codexConfig(config, install) })
	}

	plugin, err := opencode.PluginPath()
	if err != nil {
		return steps, err
	}
	// The plugin's folder is plugins/ in OpenCode's configuration folder.
	if present(filepath.Dir(filepath.Dir(plugin)), "opencode") || exists(plugin) {
		add("OpenCode", "plugin", plugin, func() (Result, string, error) { return openCodePlugin(plugin, install) })
		if install {
			steps[len(steps)-1].Version = openCodeVersion()
		}
	}
	return steps, errors.Join(errs...)
}

// PathWarning is what to tell someone whose Claude Code or Codex Install just set up, when their
// hooks, which run plain `agentbus`, may not find it; otherwise it is empty. It asks only whether
// some agentbus is on PATH: npm's shim is never the binary it runs.
func PathWarning(steps []Step) (string, error) {
	hooked := false
	for _, s := range steps {
		hooked = hooked || s.Harness == "Claude Code" || s.Harness == "Codex"
	}
	if !hooked {
		return "", nil
	}
	if _, err := lookPath("agentbus"); err == nil {
		return "", nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	dir := filepath.Dir(exe)
	// The same commands as scripts/install.sh and install.ps1 give.
	where, add, reload := "", `echo 'export PATH="`+dir+`:$PATH"' >>~/`+loginProfile(), "log in again"
	if runtime.GOOS == "windows" {
		where = " in PowerShell"
		add = `[Environment]::SetEnvironmentVariable('Path', "` + dir + `;" + [Environment]::GetEnvironmentVariable('Path', 'User'), 'User')`
		reload = "open a new terminal"
	}
	return fmt.Sprintf("agentbus isn't on this shell's PATH, so Claude Code and Codex sessions may not register: their hooks run it by name. Add its folder, %s, to PATH%s:\n\n  %s\n\nThen %s and restart your sessions.",
		dir, where, add, reload), nil
}

// loginProfile is the file in the home folder a login shell reads: for bash, only the first of these
// that exists.
func loginProfile() string {
	if home, err := os.UserHomeDir(); err == nil {
		for _, f := range []string{".bash_profile", ".bash_login"} {
			if exists(filepath.Join(home, f)) {
				return f
			}
		}
	}
	return ".profile"
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// present reports whether a harness is on this workstation: its configuration folder exists, or
// its CLI is on PATH.
func present(dir, program string) bool {
	if exists(dir) {
		return true
	}
	_, err := lookPath(program)
	return err == nil
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// readFile reads path, answering nil for a file that doesn't exist.
func readFile(path string) ([]byte, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return b, err
}

func writeFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return endpoint.WriteAtomic(path, data)
}

// removeEmptied removes a settings file that held only what setup wrote. Setup may have created it,
// and a harness reads a missing file as it does an empty one.
func removeEmptied(path string) (Result, string, error) {
	if err := os.Remove(path); err != nil {
		return "", "", err
	}
	return Removed, "", nil
}

// hook is one command hook for an event.
type hook struct {
	command string
	timeout int
}

// editHooks adds the hooks to a hooks file, Claude Code's settings.json or Codex's hooks.json,
// which share a shape, or with install false removes every hook setup wrote. Everything else in the
// file is kept.
func editHooks(path string, install bool, hooks map[string]hook) (Result, string, error) {
	data, err := readFile(path)
	if err != nil {
		return "", "", err
	}
	if data == nil && !install {
		return Unchanged, "", nil
	}
	doc := map[string]any{}
	if len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, &doc); err != nil {
			return "", "", fmt.Errorf("can't read %s, so it was left as it is: %w", path, err)
		}
	}
	all, _ := doc["hooks"].(map[string]any)
	if all == nil {
		if _, ok := doc["hooks"]; ok {
			return "", "", fmt.Errorf("%s: hooks isn't an object, so it was left as it is", path)
		}
		all = map[string]any{}
	}

	changed := false
	if install {
		for event, h := range hooks {
			groups, _ := all[event].([]any)
			if hasCommand(groups, h.command) {
				continue
			}
			all[event] = append(groups, map[string]any{
				"hooks": []any{map[string]any{"type": "command", "command": h.command, "timeout": h.timeout}},
			})
			changed = true
		}
	} else {
		for event, v := range all {
			groups, ok := v.([]any)
			if !ok {
				continue
			}
			kept, removed := withoutOurs(groups)
			if !removed {
				continue
			}
			changed = true
			if len(kept) == 0 {
				delete(all, event)
			} else {
				all[event] = kept
			}
		}
	}
	if !changed {
		return Unchanged, "", nil
	}
	if len(all) == 0 {
		delete(doc, "hooks")
	} else {
		doc["hooks"] = all
	}
	if len(doc) == 0 && !install {
		return removeEmptied(path)
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return "", "", err
	}
	if err := writeFile(path, b.Bytes()); err != nil {
		return "", "", err
	}
	return result(install), "", nil
}

func result(install bool) Result {
	if install {
		return Added
	}
	return Removed
}

// hasCommand reports whether any group of an event's hooks runs command.
func hasCommand(groups []any, command string) bool {
	for _, g := range groups {
		gm, _ := g.(map[string]any)
		hs, _ := gm["hooks"].([]any)
		for _, h := range hs {
			if hm, _ := h.(map[string]any); hm["command"] == command {
				return true
			}
		}
	}
	return false
}

// withoutOurs drops setup's hooks from an event's groups, and any group left empty.
func withoutOurs(groups []any) ([]any, bool) {
	kept := make([]any, 0, len(groups))
	removed := false
	for _, g := range groups {
		gm, _ := g.(map[string]any)
		hs, ok := gm["hooks"].([]any)
		if !ok {
			kept = append(kept, g)
			continue
		}
		var left []any
		for _, h := range hs {
			hm, _ := h.(map[string]any)
			if c, _ := hm["command"].(string); strings.HasPrefix(c, HookPrefix) {
				removed = true
				continue
			}
			left = append(left, h)
		}
		if len(left) == len(hs) {
			kept = append(kept, g)
		} else if len(left) > 0 {
			gm["hooks"] = left
			kept = append(kept, gm)
		}
	}
	return kept, removed
}

// claudeMCP adds or removes the MCP server through Claude Code's own CLI, reading .claude.json only
// to see whether it is there.
func claudeMCP(path string, install bool) (Result, string, error) {
	data, err := readFile(path)
	if err != nil {
		return "", "", err
	}
	var cfg struct {
		MCPServers map[string]json.RawMessage `json:"mcpServers"`
	}
	if len(data) > 0 {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return "", "", fmt.Errorf("can't read %s: %w", path, err)
		}
	}
	_, there := cfg.MCPServers["agentbus"]
	if there == install {
		return Unchanged, "", nil
	}
	if _, err := lookPath("claude"); err != nil {
		return Skipped, "the claude CLI isn't on PATH", nil
	}
	args := []string{"mcp", "remove", "--scope", "user", "agentbus"}
	if install {
		args = []string{"mcp", "add", "--scope", "user", "agentbus", "--", "agentbus", "mcp"}
	}
	if err := run("claude", args...); err != nil {
		return "", "", err
	}
	return result(install), "", nil
}

// codexRuleFile writes the rule, replacing one an earlier release's setup wrote. A file from anyone
// else, such as Spammy's, is theirs to update, so it is left alone; undo removes only setup's own.
func codexRuleFile(path string, install bool) (Result, string, error) {
	data, err := readFile(path)
	if err != nil {
		return "", "", err
	}
	if !install {
		if !ownRule.Match(data) {
			return Unchanged, "", nil
		}
		if err := os.Remove(path); err != nil {
			return "", "", err
		}
		return Removed, "", nil
	}
	if bytes.Contains(data, []byte(instructions.CodexRule)) {
		return Unchanged, "", nil
	}
	if len(bytes.TrimSpace(data)) > 0 && !ownRule.Match(data) {
		return Skipped, "setup didn't write this file as it stands, and it lacks agentbus's current rule: " +
			strings.TrimSpace(instructions.CodexRule), nil
	}
	if err := writeFile(path, []byte(codexRule)); err != nil {
		return "", "", err
	}
	return Added, "", nil
}

// codexConfig appends the MCP server's table to config.toml when it has none, or with install
// false takes out the table setup wrote, with any subtables Codex added under it. A table the user
// wrote is theirs either way.
func codexConfig(path string, install bool) (Result, string, error) {
	data, err := readFile(path)
	if err != nil {
		return "", "", err
	}
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	lines := strings.SplitAfter(text, "\n")
	at := -1
	for i, l := range lines {
		if strings.TrimSpace(l) == codexMCPHeader {
			at = i
			break
		}
	}
	if install {
		if at >= 0 {
			return Unchanged, "", nil
		}
		if text != "" && !strings.HasSuffix(text, "\n") {
			text += "\n"
		}
		if text != "" {
			text += "\n"
		}
		if err := writeFile(path, []byte(text+codexMCP)); err != nil {
			return "", "", err
		}
		return Added, "", nil
	}
	if at < 1 || strings.TrimSpace(lines[at-1]) != marker {
		return Unchanged, "", nil
	}
	end := at + 1
	for ; end < len(lines); end++ {
		l := strings.TrimSpace(lines[end])
		if strings.HasPrefix(l, "[") && !strings.HasPrefix(l, "[mcp_servers.agentbus.") {
			break
		}
	}
	start := at - 1
	// At the end of the file, take the blank line setup put before the table with it; before
	// another table, the table's own trailing blank lines went instead.
	if end == len(lines) && start > 0 && strings.TrimSpace(lines[start-1]) == "" {
		start--
	}
	left := strings.Join(append(lines[:start:start], lines[end:]...), "")
	if strings.TrimSpace(left) == "" {
		return removeEmptied(path)
	}
	if err := writeFile(path, []byte(left)); err != nil {
		return "", "", err
	}
	return Removed, "", nil
}

func openCodePlugin(path string, install bool) (Result, string, error) {
	data, err := readFile(path)
	if err != nil {
		return "", "", err
	}
	if !install {
		if data == nil {
			return Unchanged, "", nil
		}
		if err := os.Remove(path); err != nil {
			return "", "", err
		}
		return Removed, "", nil
	}
	if bytes.Equal(data, opencode.Plugin) {
		return Unchanged, "", nil
	}
	if _, err := opencode.Install(); err != nil {
		return "", "", err
	}
	return Added, "", nil
}
