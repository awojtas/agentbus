package opencode

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/instructions"
	"github.com/awojtas/agentbus/v3/wire"
)

// The plugin is JavaScript, so it carries its own copy of the protocol version; a bump must move
// it too, or the daemon refuses the plugin two minors later.
func TestPluginSpeaksTheWireProtocol(t *testing.T) {
	m := regexp.MustCompile(`(?m)^const PROTOCOL = "([0-9.]+)";$`).FindSubmatch(Plugin)
	if m == nil || string(m[1]) != wire.ProtocolVersion {
		t.Fatalf("the plugin's PROTOCOL is %q, want wire.ProtocolVersion %q", m, wire.ProtocolVersion)
	}
}

// The plugin carries its own copy of the agents' instructions too, and finds a host's copy, which may
// be another release's, by the text's opening.
func TestPluginCarriesTheInstructions(t *testing.T) {
	m := regexp.MustCompile(`(?m)^const INSTRUCTIONS =\n  (".*");$`).FindSubmatch(Plugin)
	var got string
	if m == nil || json.Unmarshal(m[1], &got) != nil || got != instructions.Agent {
		t.Errorf("the plugin's INSTRUCTIONS is %q, want instructions.Agent %q", got, instructions.Agent)
	}
	m = regexp.MustCompile(`(?m)^const INSTRUCTIONS_OPENING = "(.*)";$`).FindSubmatch(Plugin)
	if m == nil || !strings.HasPrefix(instructions.Agent, string(m[1])) {
		t.Errorf("the plugin's INSTRUCTIONS_OPENING is %q, want how instructions.Agent opens", m)
	}
}

func TestPluginPath(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", "/cfg")
	if p, err := PluginPath(); err != nil || p != filepath.Join("/cfg", "opencode", "plugins", "agentbus.js") {
		t.Fatalf("PluginPath = %q, %v", p, err)
	}
}

// Version reads what each major version of OpenCode prints, seen from 1.19.6 and 2.6.7, and answers
// nothing when OpenCode isn't there, fails, or prints something else.
func TestVersion(t *testing.T) {
	for _, tc := range []struct {
		name, line, want string
		exit             int
	}{
		{"version 1", "1.19.6", "1.19.6", 0},
		{"version 2", "opencode v2.6.7", "2.6.7", 0},
		{"prerelease", "opencode v2.0.0-beta.1", "2.0.0-beta.1", 0},
		{"something else", "needs glibc 2.39.1 or later", "", 0},
		{"failing", "opencode v2.6.7", "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			name, body := "opencode", fmt.Sprintf("#!/bin/sh\necho '%s'\nexit %d\n", tc.line, tc.exit)
			if runtime.GOOS == "windows" {
				name, body = "opencode.cmd", fmt.Sprintf("@echo %s\r\n@exit /b %d\r\n", tc.line, tc.exit)
			}
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir)
			if got := Version(); got != tc.want {
				t.Errorf("Version() = %q, want %q", got, tc.want)
			}
		})
	}
	t.Setenv("PATH", "")
	if got := Version(); got != "" {
		t.Errorf("Version() with no OpenCode = %q", got)
	}
}

func TestVersionWarning(t *testing.T) {
	for version, warns := range map[string]bool{"": false, "0.0.0-dev-202611170722": false, "1.19.6": false, "2.0.0-beta.1": true, "2.2.7": true, "2.3.0": false, "2.6.7": false, "3.0.0": false} {
		if got := VersionWarning(version); (got != "") != warns || warns && !strings.Contains(got, version) {
			t.Errorf("VersionWarning(%q) = %q; want one: %v", version, got, warns)
		}
	}
}
