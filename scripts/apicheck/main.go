// Command apicheck fails when a promised Go export (docs/embedding.md) changes incompatibly since
// the last release and the pull request's title doesn't say so. It runs apidiff
// (golang.org/x/exp/cmd/apidiff) on each promised package, the release checked out beside this one.
//
//	go run ./scripts/apicheck -title "$PR_TITLE"
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// promise is docs/embedding.md's Go API table, as apidiff names things: a type's fields and methods
// are promised only where "Type.*" is listed, and "*" promises the whole package.
var promise = map[string][]string{
	"broker":       {"Open", "NewServer", "Server.Handler", "Store.Backup", "Store.Close", "Store.EndHost", "Store.Sessions", "Store.SetLimits", "Store.SetRetention", "Store.Stats", "Limits", "Limits.*"},
	"daemon":       {"Run", "Config", "Config.*"},
	"client":       {"New", "Client", "Client.*", "NewBroker", "Broker", "Identity", "ClaudeHandle", "ErrNotRunning"},
	"local":        {"Dir", "Client", "Listen", "ErrNotRunning", "ErrBlocked", "ErrLocked"},
	"instructions": {"Agent", "CodexRule"},
	"wire":         {"*"},
}

// receiver matches apidiff's method names, "(*T).M" or "(T).M".
var receiver = regexp.MustCompile(`^\(\*?([A-Za-z0-9_]+)\)\.`)

// promised returns the lines of apidiff's report on pkg that name a promised identifier.
func promised(pkg, report string) []string {
	var out []string
	for _, line := range strings.Split(report, "\n") {
		line = strings.TrimPrefix(strings.TrimSpace(line), "- ")
		name, _, ok := strings.Cut(line, ": ")
		if !ok {
			continue
		}
		name = receiver.ReplaceAllString(name, "$1.")
		if isPromised(pkg, name) && !protocolMinor(pkg, line) && !instructionsText(pkg, line) {
			out = append(out, line)
		}
	}
	return out
}

// protocolValue matches apidiff's report of wire.ProtocolVersion's new value.
var protocolValue = regexp.MustCompile(`^ProtocolVersion: value changed from "(\d+)\.\d+" to "(\d+)\.\d+"$`)

// protocolMinor reports a wire protocol bump within one major. apidiff calls any constant's new value
// incompatible, but a minor protocol bump is the compatible change docs/embedding.md asks for, and
// marking it breaking would make its release a major for nothing.
func protocolMinor(pkg, line string) bool {
	m := protocolValue.FindStringSubmatch(line)
	return pkg == "wire" && m != nil && m[1] == m[2]
}

// instructionsText reports a new value for the agents' text. It is meant to change with the CLI it
// describes, and a host takes the new text with its pin bump (docs/embedding.md), so it isn't a break.
func instructionsText(pkg, line string) bool {
	return pkg == "instructions" && (strings.HasPrefix(line, "Agent: value changed ") || strings.HasPrefix(line, "CodexRule: value changed "))
}

func isPromised(pkg, name string) bool {
	for _, p := range promise[pkg] {
		if p == "*" || p == name {
			return true
		}
		if owner, ok := strings.CutSuffix(p, ".*"); ok && strings.HasPrefix(name, owner+".") {
			return true
		}
	}
	return false
}

// breakingTitle is a conventional-commit title marked breaking: "type!:" or "type(scope)!:". The
// same rule as scripts/nextversion, which makes such a pull request's release the next major.
var breakingTitle = regexp.MustCompile(`^[a-z]+(\([^)]*\))?!:`)

func saysBreaking(title string) bool { return breakingTitle.MatchString(title) }

func main() {
	base := flag.String("base", "", "release tag to compare with (default: the latest v* tag)")
	title := flag.String("title", "", "the pull request's title")
	apidiff := flag.String("apidiff", "apidiff", "the apidiff binary")
	flag.Parse()
	breaks, ref, err := run(*base, *apidiff)
	if err != nil {
		fmt.Fprintln(os.Stderr, "apicheck:", err)
		os.Exit(2)
	}
	if len(breaks) == 0 {
		fmt.Printf("No promised export changed incompatibly since %s.\n", ref)
		return
	}
	fmt.Printf("Promised exports changed incompatibly since %s:\n", ref)
	for _, b := range breaks {
		fmt.Println("  " + b)
	}
	if saysBreaking(*title) {
		fmt.Println("The pull request's title marks it breaking, so its release is the next major.")
		return
	}
	fmt.Println("Mark the pull request's title breaking, as in \"feat(broker)!: ...\", so its release is the next major " +
		"(docs/embedding.md, Go module), or keep the export compatible.")
	os.Exit(1)
}

// run compares each promised package with ref and returns the promised incompatible changes.
func run(ref, apidiff string) ([]string, string, error) {
	if ref == "" {
		out, err := git("tag", "--list", "v*", "--sort=-v:refname")
		if err != nil {
			return nil, "", err
		}
		ref, _, _ = strings.Cut(out, "\n")
		if ref == "" {
			return nil, "", errors.New("no v* tag to compare with; fetch tags first")
		}
	}
	tmp, err := os.MkdirTemp("", "apicheck-")
	if err != nil {
		return nil, "", err
	}
	defer os.RemoveAll(tmp)
	old := filepath.Join(tmp, "base")
	if _, err := git("worktree", "add", "--detach", old, ref); err != nil {
		return nil, "", err
	}
	defer git("worktree", "remove", "--force", old)

	// A major release moves the module path (docs/releasing.md), so each tree names its own.
	oldModule, err := modulePath(old)
	if err != nil {
		return nil, "", err
	}
	module, err := modulePath(".")
	if err != nil {
		return nil, "", err
	}

	pkgs := make([]string, 0, len(promise))
	for p := range promise {
		pkgs = append(pkgs, p)
	}
	sort.Strings(pkgs)
	var breaks []string
	for _, pkg := range pkgs {
		// A package the release didn't have can't break anything.
		if _, err := os.Stat(filepath.Join(old, pkg)); errors.Is(err, os.ErrNotExist) {
			continue
		}
		if _, err := os.Stat(pkg); errors.Is(err, os.ErrNotExist) {
			breaks = append(breaks, pkg+": package removed")
			continue
		}
		exp := filepath.Join(tmp, pkg+".exp")
		if _, err := command(old, apidiff, "-w", exp, oldModule+"/"+pkg); err != nil {
			return nil, "", err
		}
		report, err := command("", apidiff, "-incompatible", exp, module+"/"+pkg)
		if err != nil {
			return nil, "", err
		}
		for _, line := range promised(pkg, report) {
			breaks = append(breaks, pkg+": "+line)
		}
	}
	return breaks, ref, nil
}

var moduleLine = regexp.MustCompile(`(?m)^module\s+(\S+)`)

// modulePath is the module path in dir's go.mod.
func modulePath(dir string) (string, error) {
	b, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		return "", err
	}
	m := moduleLine.FindSubmatch(b)
	if m == nil {
		return "", fmt.Errorf("no module line in %s", filepath.Join(dir, "go.mod"))
	}
	return string(m[1]), nil
}

func git(args ...string) (string, error) { return command("", "git", args...) }

func command(dir, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return string(out), nil
}
