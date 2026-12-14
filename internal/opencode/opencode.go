// Package opencode holds agentbus's OpenCode plugin, which the CLI installs (docs/api.md, OpenCode).
package opencode

import (
	_ "embed"
	"os"
	"path/filepath"

	"github.com/awojtas/agentbus/v2/internal/endpoint"
)

// Plugin is the plugin's source. It ships in the binary, rather than from npm, so it always matches
// the CLI installed with it, and OpenCode needn't fetch it on its first launch.
//
//go:embed agentbus.js
var Plugin []byte

// PluginPath is where OpenCode loads the plugin from: agentbus.js in its global plugins folder,
// $XDG_CONFIG_HOME/opencode/plugins, or ~/.config/opencode/plugins, on every platform.
func PluginPath() (string, error) {
	base := os.Getenv("XDG_CONFIG_HOME")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		base = filepath.Join(home, ".config")
	}
	return filepath.Join(base, "opencode", "plugins", "agentbus.js"), nil
}

// Install writes the plugin where OpenCode loads it and returns that path. OpenCode loads it when
// it next starts.
func Install() (string, error) {
	path, err := PluginPath()
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	return path, endpoint.WriteAtomic(path, Plugin)
}
