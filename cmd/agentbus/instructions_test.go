package main

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/awojtas/agentbus/v3/instructions"
)

// Hosts place this text without reading it, so a command renamed or removed here must fail a test
// rather than an agent.
func TestInstructionsNameRealCommands(t *testing.T) {
	named := regexp.MustCompile("`agentbus ([a-z-]+)").FindAllStringSubmatch(instructions.Agent, -1)
	if len(named) == 0 {
		t.Fatalf("instructions.Agent names no command: %q", instructions.Agent)
	}
	m := regexp.MustCompile(`^prefix_rule\(pattern=\["agentbus", \[(.*)\]\], decision="allow"\)\n$`).
		FindStringSubmatch(instructions.CodexRule)
	if m == nil {
		t.Fatalf("instructions.CodexRule isn't one agentbus prefix_rule: %q", instructions.CodexRule)
	}
	var allowed []string
	for _, q := range strings.Split(m[1], ", ") {
		allowed = append(allowed, strings.Trim(q, `"`))
	}
	for _, name := range allowed {
		if _, ok := commands[name]; !ok {
			t.Errorf("CodexRule allows %q, which isn't a command", name)
		}
	}
	for _, n := range named {
		if _, ok := commands[n[1]]; !ok {
			t.Errorf("Agent names %q, which isn't a command", n[1])
		}
		// A command the agent is told to run must also get out of Codex's sandbox.
		if !slices.Contains(allowed, n[1]) {
			t.Errorf("Agent names %q, which CodexRule doesn't allow", n[1])
		}
	}
	if slices.Contains(allowed, "register") {
		t.Error("CodexRule allows register, which hooks run, not agents")
	}
}
