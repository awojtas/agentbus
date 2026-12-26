// Package opencode holds agentbus's OpenCode plugin, which the CLI installs (docs/api.md, OpenCode).
package opencode

import (
	"context"
	_ "embed"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/internal/endpoint"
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

// versionWait bounds how long OpenCode has to print its version.
const versionWait = 10 * time.Second

// versionLine is what `opencode --version` prints: 1.19.6 from version 1, and opencode v2.6.7 from
// version 2.
var versionLine = regexp.MustCompile(`(?m)^(?:opencode )?v?(\d+\.\d+\.\d+\S*)\s*$`)

// Version is the version of the OpenCode on PATH, such as 1.19.6, or empty when it can't be read.
func Version() string {
	path, err := exec.LookPath("opencode")
	if err != nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), versionWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "--version")
	cmd.WaitDelay = time.Second // npm's shim leaves a child that can hold the pipe open
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	m := versionLine.FindSubmatch(out)
	if m == nil {
		return ""
	}
	return string(m[1])
}

// VersionWarning is what to tell someone whose OpenCode, at version, doesn't load the plugin; it is
// empty when version does, or is empty. OpenCode 2 refuses a plugin written for version 1.
func VersionWarning(version string) string {
	first, _, _ := strings.Cut(version, ".")
	major, err := strconv.Atoi(first)
	if err != nil || major < 2 {
		return ""
	}
	return fmt.Sprintf("this workstation has OpenCode %s, and agentbus's plugin loads only in OpenCode 1. Until agentbus supports OpenCode %d, its sessions aren't listed and can't be messaged.", version, major)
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
