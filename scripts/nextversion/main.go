// Command nextversion prints the tag the Publish workflow gives a push to main (docs/releasing.md):
// the next major when the push is breaking, otherwise the next minor. A push is breaking when its
// commit subject, the squash-merged pull request's title, is marked breaking, or when the wire
// protocol's major moved since the last release.
//
//	go run ./scripts/nextversion -last v0.18.0 -subject "$(git log -1 --format=%s)"
//
// It reads go.mod and wire/wire.go from the working tree, and wire/wire.go at -last from git.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

// breakingTitle is a conventional-commit title marked breaking: "type!:" or "type(scope)!:". The
// same rule as scripts/apicheck, which lets such a title break the promised Go API.
var breakingTitle = regexp.MustCompile(`^[a-z]+(\([^)]*\))?!:`)

var protocolConst = regexp.MustCompile(`(?m)^const ProtocolVersion = "([0-9]+\.[0-9]+)"`)

var majorSuffix = regexp.MustCompile(`/v([0-9]+)$`)

// next returns the release after last ("" when there is none yet).
func next(last, subject, protoLast, protoNow, module string) (string, error) {
	v := "v0.1.0"
	if last != "" {
		major, minor, err := parseTag(last)
		if err != nil {
			return "", err
		}
		breaking := breakingTitle.MatchString(subject)
		if !breaking {
			was, err1 := protocolMajor(protoLast)
			now, err2 := protocolMajor(protoNow)
			if err := errors.Join(err1, err2); err != nil {
				return "", err
			}
			breaking = now != was
		}
		if breaking {
			v = fmt.Sprintf("v%d.0.0", major+1)
		} else {
			v = fmt.Sprintf("v%d.%d.0", major, minor+1)
		}
	}
	return v, checkModule(v, module)
}

// checkModule enforces Go's rule that a module tagged v2 or later ends its path in /vN: without it a
// host's `go get` of the tag fails or resolves only as +incompatible.
func checkModule(v, module string) error {
	major, _, err := parseTag(v)
	if err != nil {
		return err
	}
	want := ""
	if major >= 2 {
		want = fmt.Sprintf("/v%d", major)
	}
	if got := majorSuffix.FindString(module); got != want {
		if want == "" {
			return fmt.Errorf("%s needs go.mod's module path without a /vN suffix, not %s", v, module)
		}
		return fmt.Errorf("%s needs go.mod's module path to end in %s, not %s: the breaking pull request "+
			"moves it, and every import with it (docs/releasing.md)", v, want, module)
	}
	return nil
}

func parseTag(tag string) (major, minor int, err error) {
	parts := strings.Split(strings.TrimPrefix(tag, "v"), ".")
	if len(parts) != 3 || !strings.HasPrefix(tag, "v") {
		return 0, 0, fmt.Errorf("tag %q is not vX.Y.Z", tag)
	}
	if major, err = strconv.Atoi(parts[0]); err == nil {
		minor, err = strconv.Atoi(parts[1])
	}
	if err != nil {
		return 0, 0, fmt.Errorf("tag %q is not vX.Y.Z", tag)
	}
	return major, minor, nil
}

func protocolMajor(version string) (int, error) {
	major, _, _ := strings.Cut(version, ".")
	n, err := strconv.Atoi(major)
	if err != nil {
		return 0, fmt.Errorf("protocol version %q is not major.minor", version)
	}
	return n, nil
}

// protocolVersion reads wire.ProtocolVersion from wire/wire.go's source, as the last release's copy
// can't be imported.
func protocolVersion(src string) (string, error) {
	m := protocolConst.FindStringSubmatch(src)
	if m == nil {
		return "", errors.New("no const ProtocolVersion in wire/wire.go")
	}
	return m[1], nil
}

func modulePath(gomod string) (string, error) {
	for _, line := range strings.Split(gomod, "\n") {
		if path, ok := strings.CutPrefix(strings.TrimSpace(line), "module "); ok {
			return strings.Trim(strings.TrimSpace(path), `"`), nil
		}
	}
	return "", errors.New("no module line in go.mod")
}

func main() {
	last := flag.String("last", "", "the latest release tag, fetched; empty when there is none")
	subject := flag.String("subject", "", "the pushed commit's subject")
	flag.Parse()
	v, err := run(*last, *subject)
	if err != nil {
		fmt.Fprintln(os.Stderr, "nextversion:", err)
		os.Exit(1)
	}
	fmt.Println(v)
}

func run(last, subject string) (string, error) {
	gomod, err := os.ReadFile("go.mod")
	if err != nil {
		return "", err
	}
	module, err := modulePath(string(gomod))
	if err != nil {
		return "", err
	}
	src, err := os.ReadFile("wire/wire.go")
	if err != nil {
		return "", err
	}
	protoNow, err := protocolVersion(string(src))
	if err != nil {
		return "", err
	}
	protoLast := ""
	if last != "" {
		cmd := exec.Command("git", "show", last+":wire/wire.go")
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		old, err := cmd.Output()
		if err != nil {
			return "", fmt.Errorf("git show %s:wire/wire.go: %w: %s", last, err, strings.TrimSpace(stderr.String()))
		}
		if protoLast, err = protocolVersion(string(old)); err != nil {
			return "", fmt.Errorf("%s: %w", last, err)
		}
	}
	return next(last, subject, protoLast, protoNow, module)
}
