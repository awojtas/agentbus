package main

import (
	"slices"
	"strings"
)

// proc is what codexTUI needs to know about a process.
type proc struct {
	ppid int
	name string // the executable's file name, such as codex.exe
	args []string
}

// readProc reads a process of this user's; proc_*.go holds each platform's.
var readProc = readProcess

// shells are what a harness may run a hook command through, so a hook's parent can be one.
var shells = []string{"sh", "dash", "bash", "zsh", "fish", "cmd", "powershell", "pwsh"}

// maxBetween bounds the walk up through shells and npm's launcher.
const maxBetween = 4

// between reports whether p is a process that can stand between Codex and this one: a shell, or
// Node running agentbus's npm launcher (npm/agentbus/bin/agentbus.js), which runs this binary as
// its child.
func between(name string, p proc) bool {
	if slices.Contains(shells, name) {
		return true
	}
	return name == "node" && slices.ContainsFunc(p.args, func(a string) bool {
		return strings.HasSuffix(strings.ReplaceAll(a, `\`, "/"), "/agentbus.js")
	})
}

// codexTUI is the process ID of the Codex TUI that ran this hook, through any shell or npm's
// launcher, as its own child, so whose
// environment is the session's, or 0. Codex's shared app-server runs every session's hooks in the
// environment of whichever session started it, so a hook under one, or under a process that can't
// be read or isn't Codex, gets 0: a wrong role is worse than none.
func codexTUI(ppid int, read func(int) (proc, error)) int {
	pid := ppid
	for range maxBetween + 1 {
		p, err := read(pid)
		if err != nil {
			return 0
		}
		name := strings.TrimSuffix(strings.ToLower(p.name), ".exe")
		if between(name, p) {
			pid = p.ppid
			continue
		}
		// npm's package has named its binary codex-<target>. app-server is the shared server;
		// remote-control runs one too.
		if name != "codex" && !strings.HasPrefix(name, "codex-") || len(p.args) == 0 || slices.Contains(p.args[1:], "app-server") || slices.Contains(p.args[1:], "remote-control") {
			return 0
		}
		return pid
	}
	return 0
}
