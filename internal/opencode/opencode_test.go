package opencode

import (
	"encoding/json"
	"path/filepath"
	"regexp"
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
