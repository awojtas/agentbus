package opencode

import (
	"path/filepath"
	"regexp"
	"testing"

	"github.com/awojtas/agentbus/v2/wire"
)

// The plugin is JavaScript, so it carries its own copy of the protocol version; a bump must move
// it too, or the daemon refuses the plugin two minors later.
func TestPluginSpeaksTheWireProtocol(t *testing.T) {
	m := regexp.MustCompile(`(?m)^const PROTOCOL = "([0-9.]+)";$`).FindSubmatch(Plugin)
	if m == nil || string(m[1]) != wire.ProtocolVersion {
		t.Fatalf("the plugin's PROTOCOL is %q, want wire.ProtocolVersion %q", m, wire.ProtocolVersion)
	}
}

func TestPluginPath(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", "/cfg")
	if p, err := PluginPath(); err != nil || p != filepath.Join("/cfg", "opencode", "plugins", "agentbus.js") {
		t.Fatalf("PluginPath = %q, %v", p, err)
	}
}
