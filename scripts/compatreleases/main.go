// Command compatreleases prints the release tags the Publish workflow tests this tree against, one a
// line (docs/embedding.md, Versions running together): the latest release and, when that already
// speaks this tree's protocol minor, the newest release on the minor before. Without the second,
// nothing would test the older minor the broker still accepts once a new one has shipped.
//
//	go run ./scripts/compatreleases
//
// It reads the tags, which must be fetched, and each one's wire/wire.go from git. A tag that
// contains HEAD is skipped, so a re-run on a released commit doesn't test it against itself.
package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"

	"github.com/awojtas/agentbus/v3/wire"
)

var releaseTag = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)

var protocolConst = regexp.MustCompile(`(?m)^const ProtocolVersion = "([0-9]+\.[0-9]+)"`)

// releases picks from tags, newest first, those to test a tree speaking protocol now against.
func releases(tags []string, now string, protocolOf func(tag string) (string, error)) ([]string, error) {
	if len(tags) == 0 {
		return nil, errors.New("no release tags: fetch them first")
	}
	major, minor, err := parseProtocol(now)
	if err != nil {
		return nil, err
	}
	picked := tags[:1:1]
	for _, tag := range tags {
		v, err := protocolOf(tag)
		if err != nil {
			return nil, err
		}
		tagMajor, tagMinor, err := parseProtocol(v)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", tag, err)
		}
		if tagMajor == major && tagMinor == minor {
			continue
		}
		if tagMajor == major && tagMinor == minor-1 && tag != tags[0] {
			picked = append(picked, tag)
		}
		break
	}
	return picked, nil
}

func parseProtocol(v string) (major, minor int, err error) {
	a, b, _ := strings.Cut(v, ".")
	major, err1 := strconv.Atoi(a)
	minor, err2 := strconv.Atoi(b)
	if err1 != nil || err2 != nil {
		return 0, 0, fmt.Errorf("protocol version %q is not major.minor", v)
	}
	return major, minor, nil
}

func releaseTags() ([]string, error) {
	out, err := git("tag", "--list", "v*", "--sort=-v:refname", "--no-contains", "HEAD")
	if err != nil {
		return nil, err
	}
	var tags []string
	for _, tag := range strings.Fields(out) {
		if releaseTag.MatchString(tag) {
			tags = append(tags, tag)
		}
	}
	return tags, nil
}

func protocolAt(tag string) (string, error) {
	src, err := git("show", tag+":wire/wire.go")
	if err != nil {
		return "", err
	}
	m := protocolConst.FindStringSubmatch(src)
	if m == nil {
		return "", fmt.Errorf("no const ProtocolVersion in %s's wire/wire.go", tag)
	}
	return m[1], nil
}

func git(args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return string(out), nil
}

func main() {
	tags, err := releaseTags()
	if err == nil {
		tags, err = releases(tags, wire.ProtocolVersion, protocolAt)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "compatreleases:", err)
		os.Exit(1)
	}
	fmt.Println(strings.Join(tags, "\n"))
}
