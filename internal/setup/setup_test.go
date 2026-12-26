package setup

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/instructions"
)

// home points every harness's configuration at a fresh folder, with the given programs on PATH,
// and records the commands setup runs.
type home struct {
	dir, claude, claudeJSON, codex, opencode string
	ran                                      []string
}

func newHome(t *testing.T, programs ...string) *home {
	t.Helper()
	dir := t.TempDir()
	h := &home{
		dir:        dir,
		claude:     filepath.Join(dir, "claude"),
		claudeJSON: filepath.Join(dir, "claude", ".claude.json"),
		codex:      filepath.Join(dir, "codex"),
		opencode:   filepath.Join(dir, "xdg", "opencode", "plugins", "agentbus.js"),
	}
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	t.Setenv("CLAUDE_CONFIG_DIR", h.claude)
	t.Setenv("CODEX_HOME", h.codex)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "xdg"))
	oldLook, oldRun, oldVersion := lookPath, run, openCodeVersion
	t.Cleanup(func() { lookPath, run, openCodeVersion = oldLook, oldRun, oldVersion })
	openCodeVersion = func() string { return "1.19.6" }
	lookPath = func(name string) (string, error) {
		if slices.Contains(programs, name) {
			return "/usr/bin/" + name, nil
		}
		return "", exec.ErrNotFound
	}
	run = func(name string, args ...string) error {
		h.ran = append(h.ran, name+" "+strings.Join(args, " "))
		// Stand in for `claude mcp add` and `remove`, which edit .claude.json.
		if name == "claude" && len(args) > 1 && args[0] == "mcp" {
			body := `{"mcpServers":{}}`
			if args[1] == "add" {
				body = `{"mcpServers":{"agentbus":{"command":"agentbus","args":["mcp"]}}}`
			}
			return os.WriteFile(h.claudeJSON, []byte(body), 0o600)
		}
		return nil
	}
	return h
}

func write(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func results(steps []Step) map[string]Result {
	m := map[string]Result{}
	for _, s := range steps {
		m[s.Harness+" "+s.Item] = s.Result
	}
	return m
}

// The user's own settings, hooks and Codex configuration around agentbus's.
const (
	claudeSettings = `{
  "model": "opus",
  "hooks": {
    "SessionStart": [
      {"hooks": [{"type": "command", "command": "my-hook <&>"}]}
    ]
  }
}`
	userCodexConfig = `model = "gpt"

[mcp_servers.other]
command = "other"
`
)

func TestInstallIsIdempotentAndUndone(t *testing.T) {
	h := newHome(t, "claude", "codex", "opencode")
	write(t, filepath.Join(h.claude, "settings.json"), claudeSettings)
	write(t, filepath.Join(h.codex, "config.toml"), userCodexConfig)
	write(t, h.claudeJSON, `{"mcpServers":{}}`)

	steps, err := Install()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Result{
		"Claude Code hooks": Added, "Claude Code MCP server": Added,
		"Codex hooks": Added, "Codex sandbox rule": Added, "Codex MCP server": Added,
		"OpenCode plugin": Added,
	}
	if got := results(steps); !maps(got, want) {
		t.Fatalf("install = %v, want %v", got, want)
	}

	settings := read(t, filepath.Join(h.claude, "settings.json"))
	for _, s := range []string{`"model": "opus"`, `"my-hook <&>"`, `"agentbus hook claude"`} {
		if !strings.Contains(settings, s) {
			t.Errorf("settings.json lacks %s:\n%s", s, settings)
		}
	}
	hooks := read(t, filepath.Join(h.codex, "hooks.json"))
	if strings.Count(hooks, `"agentbus hook codex"`) != 2 || !strings.Contains(hooks, "SessionEnd") {
		t.Errorf("hooks.json:\n%s", hooks)
	}
	if rule := read(t, filepath.Join(h.codex, "rules", "agentbus.rules")); !strings.HasSuffix(rule, instructions.CodexRule) {
		t.Errorf("agentbus.rules:\n%s", rule)
	}
	config := read(t, filepath.Join(h.codex, "config.toml"))
	if !strings.HasPrefix(config, userCodexConfig) || !strings.Contains(config, "[mcp_servers.agentbus]\n") ||
		!strings.Contains(config, `env_vars = ["XDG_RUNTIME_DIR", "LOCALAPPDATA"]`) {
		t.Errorf("config.toml:\n%s", config)
	}
	if read(t, h.opencode) == "" {
		t.Error("no OpenCode plugin")
	}
	if len(h.ran) != 1 || h.ran[0] != "claude mcp add --scope user agentbus -- agentbus mcp" {
		t.Errorf("ran %q", h.ran)
	}

	// Running it again changes nothing.
	before := snapshot(t, h)
	steps, err = Install()
	if err != nil {
		t.Fatal(err)
	}
	for k, r := range results(steps) {
		if r != Unchanged {
			t.Errorf("second install: %s %s", k, r)
		}
	}
	if after := snapshot(t, h); after != before {
		t.Errorf("second install changed files:\n%s\n----\n%s", before, after)
	}

	steps, err = Undo()
	if err != nil {
		t.Fatal(err)
	}
	for k, r := range results(steps) {
		if r != Removed {
			t.Errorf("undo: %s %s", k, r)
		}
	}
	settings = read(t, filepath.Join(h.claude, "settings.json"))
	if strings.Contains(settings, "agentbus") || !strings.Contains(settings, `"my-hook <&>"`) || !strings.Contains(settings, `"opus"`) {
		t.Errorf("settings.json after undo:\n%s", settings)
	}
	if hooks := read(t, filepath.Join(h.codex, "hooks.json")); strings.Contains(hooks, "agentbus") {
		t.Errorf("hooks.json after undo:\n%s", hooks)
	}
	if config := read(t, filepath.Join(h.codex, "config.toml")); config != userCodexConfig {
		t.Errorf("config.toml after undo:\n%q\nwant\n%q", config, userCodexConfig)
	}
	for _, p := range []string{filepath.Join(h.codex, "rules", "agentbus.rules"), h.opencode} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is still there", p)
		}
	}
	if h.ran[len(h.ran)-1] != "claude mcp remove --scope user agentbus" {
		t.Errorf("ran %q", h.ran)
	}

	steps, err = Undo()
	if err != nil {
		t.Fatal(err)
	}
	for k, r := range results(steps) {
		if r != Unchanged {
			t.Errorf("second undo: %s %s", k, r)
		}
	}
}

func snapshot(t *testing.T, h *home) string {
	var b strings.Builder
	for _, p := range []string{filepath.Join(h.claude, "settings.json"), h.claudeJSON, filepath.Join(h.codex, "hooks.json"),
		filepath.Join(h.codex, "rules", "agentbus.rules"), filepath.Join(h.codex, "config.toml"), h.opencode} {
		b.WriteString(p + "\n" + read(t, p) + "\n")
	}
	return b.String()
}

func maps(a, b map[string]Result) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// A harness that isn't on this workstation is left alone, and one whose CLI is missing has its
// MCP server skipped rather than failing setup.
func TestInstallOnlyWhatIsThere(t *testing.T) {
	h := newHome(t)
	if err := os.MkdirAll(h.claude, 0o755); err != nil {
		t.Fatal(err)
	}
	steps, err := Install()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Result{"Claude Code hooks": Added, "Claude Code MCP server": Skipped}
	if got := results(steps); !maps(got, want) {
		t.Fatalf("install = %v, want %v", got, want)
	}
	for _, p := range []string{h.codex, h.opencode} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("made %s", p)
		}
	}
}

// What setup didn't write, it doesn't take away: a rule file Spammy wrote, and an MCP server the
// user configured themselves.
func TestUndoLeavesOthersAlone(t *testing.T) {
	h := newHome(t, "codex")
	spammyRule := "# Written by spammy-hook install.\n" + instructions.CodexRule
	write(t, filepath.Join(h.codex, "rules", "agentbus.rules"), spammyRule)
	own := userCodexConfig + "\n[mcp_servers.agentbus]\ncommand = \"/opt/agentbus\"\nargs = [\"mcp\"]\n"
	write(t, filepath.Join(h.codex, "config.toml"), own)

	steps, err := Install()
	if err != nil {
		t.Fatal(err)
	}
	if got := results(steps); got["Codex sandbox rule"] != Unchanged || got["Codex MCP server"] != Unchanged {
		t.Fatalf("install = %v", got)
	}
	steps, err = Undo()
	if err != nil {
		t.Fatal(err)
	}
	if got := results(steps); got["Codex sandbox rule"] != Unchanged || got["Codex MCP server"] != Unchanged || got["Codex hooks"] != Removed {
		t.Fatalf("undo = %v", got)
	}
	if read(t, filepath.Join(h.codex, "rules", "agentbus.rules")) != spammyRule || read(t, filepath.Join(h.codex, "config.toml")) != own {
		t.Error("undo removed what setup didn't write")
	}
}

// previousRule is the rule file setup wrote up to v3.12.0, before agents could read threads.
const previousRule = "# Written by agentbus setup. It lets agents reach the daemon from Codex's sandbox.\n" +
	`prefix_rule(pattern=["agentbus", ["list", "send", "reply", "inbox"]], decision="allow")` + "\n"

func TestInstallUpdatesThePreviousReleasesRule(t *testing.T) {
	h := newHome(t, "codex")
	path := filepath.Join(h.codex, "rules", "agentbus.rules")
	write(t, path, previousRule)
	steps, err := Install()
	if err != nil {
		t.Fatal(err)
	}
	if got := results(steps)["Codex sandbox rule"]; got != Added {
		t.Errorf("install = %s, want %s", got, Added)
	}
	if got := read(t, path); got != codexRule {
		t.Errorf("agentbus.rules = %q, want %q", got, codexRule)
	}
}

func TestUndoRemovesThePreviousReleasesRule(t *testing.T) {
	h := newHome(t, "codex")
	path := filepath.Join(h.codex, "rules", "agentbus.rules")
	write(t, path, previousRule)
	steps, err := Undo()
	if err != nil {
		t.Fatal(err)
	}
	if got := results(steps)["Codex sandbox rule"]; got != Removed || exists(path) {
		t.Errorf("undo = %s, file there: %t", got, exists(path))
	}
}

// An older rule a host wrote, or setup's own with the user's lines added, isn't setup's to replace or
// remove; install says so.
func TestSetupLeavesOthersOlderRules(t *testing.T) {
	_, rule, _ := strings.Cut(previousRule, "\n")
	for name, body := range map[string]string{
		"a host's":        "# Written by spammy-hook install.\n" + rule,
		"the user's own":  rule,
		"setup's, edited": previousRule + `prefix_rule(pattern=["gh"], decision="allow")` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			h := newHome(t, "codex")
			path := filepath.Join(h.codex, "rules", "agentbus.rules")
			write(t, path, body)
			steps, err := Install()
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range steps {
				if s.Item == "sandbox rule" && (s.Result != Skipped || s.Detail == "") {
					t.Errorf("install = %+v, want it skipped, saying why", s)
				}
			}
			if steps, err = Undo(); err != nil {
				t.Fatal(err)
			}
			if got := results(steps)["Codex sandbox rule"]; got != Unchanged {
				t.Errorf("undo = %s, want %s", got, Unchanged)
			}
			if got := read(t, path); got != body {
				t.Errorf("agentbus.rules = %q, want it as it was: %q", got, body)
			}
		})
	}
}

// Setup removes its own table and the subtables Codex adds under it, wherever they ended up.
func TestUndoCodexTableWithSubtables(t *testing.T) {
	h := newHome(t, "codex")
	write(t, filepath.Join(h.codex, "config.toml"), userCodexConfig)
	if _, err := Install(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(h.codex, "config.toml")
	write(t, path, read(t, path)+"\n[mcp_servers.agentbus.tools.send]\napproval_mode = \"approve\"\n\n[later]\nx = 1\n")
	if _, err := Undo(); err != nil {
		t.Fatal(err)
	}
	if got, want := read(t, path), userCodexConfig+"\n[later]\nx = 1\n"; got != want {
		t.Errorf("config.toml after undo:\n%q\nwant\n%q", got, want)
	}
}

// A settings file setup can't read is reported, not overwritten.
func TestInstallRefusesUnreadableSettings(t *testing.T) {
	h := newHome(t)
	write(t, filepath.Join(h.claude, "settings.json"), "{ not json")
	steps, err := Install()
	if err == nil {
		t.Fatalf("install = %v, want an error", steps)
	}
	if got := read(t, filepath.Join(h.claude, "settings.json")); got != "{ not json" {
		t.Errorf("settings.json = %q", got)
	}
}

// A file setup created goes with what setup put in it: an undo leaves no empty settings behind.
func TestUndoRemovesTheFilesInstallCreated(t *testing.T) {
	h := newHome(t, "claude", "codex", "opencode")
	files := []string{
		filepath.Join(h.claude, "settings.json"),
		filepath.Join(h.codex, "hooks.json"),
		filepath.Join(h.codex, "config.toml"),
		filepath.Join(h.codex, "rules", "agentbus.rules"),
		h.opencode,
	}
	if _, err := Install(); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if !exists(f) {
			t.Fatalf("Install didn't write %s", f)
		}
	}
	if _, err := Undo(); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if exists(f) {
			t.Errorf("undo left %s, holding %q", f, read(t, f))
		}
	}
}
