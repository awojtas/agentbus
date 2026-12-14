package main

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestPromisedKeepsOnlyPromisedChanges(t *testing.T) {
	report := strings.Join([]string{
		"- (*Store).Resolve: removed",
		"- (*Store).Close: removed",
		"- (*Server).Handler: changed from func() net/http.Handler to func() int",
		"- Open: changed from func(string) (*Store, error) to func() (*Store, error)",
		"- DefaultInboxLimit: removed",
	}, "\n")
	got := promised("broker", report)
	want := []string{
		"(*Store).Close: removed",
		"(*Server).Handler: changed from func() net/http.Handler to func() int",
		"Open: changed from func(string) (*Store, error) to func() (*Store, error)",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func TestPromisedTypeCoversMembersOnlyWhenSaid(t *testing.T) {
	report := "- (*Client).Send: removed\n- (*Broker).Sync: removed\n- Broker: removed\n- ClaudePID: removed\n"
	got := promised("client", report)
	want := []string{"(*Client).Send: removed", "Broker: removed"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if got := promised("daemon", "- Config.Host: removed\n"); len(got) != 1 {
		t.Fatalf("a Config field change was dropped: %q", got)
	}
}

func TestPromisedWire(t *testing.T) {
	if got := promised("wire", "- Message.Text: removed\n- SendWait: removed\n"); len(got) != 2 {
		t.Fatalf("wire changes dropped: %q", got)
	}
}

func TestSaysBreaking(t *testing.T) {
	for title, want := range map[string]bool{
		"feat(broker)!: drop Store.Inbox":   true,
		"fix!: rename Config.Host":          true,
		"feat: add a field":                 false,
		"feat(broker): mention ! somewhere": false,
		"":                                  false,
	} {
		if got := saysBreaking(title); got != want {
			t.Errorf("saysBreaking(%q) = %v, want %v", title, got, want)
		}
	}
}

// The list the check enforces is the one docs/embedding.md promises: each package's row names, in
// backticks, exactly the identifiers listed for it here.
func TestPromiseMatchesEmbeddingDoc(t *testing.T) {
	raw, err := os.ReadFile("../../docs/embedding.md")
	if err != nil {
		t.Fatal(err)
	}
	// Windows checks the doc out with CRLF line endings.
	doc := strings.ReplaceAll(string(raw), "\r\n", "\n")
	row := regexp.MustCompile("(?m)^\\| `([a-z]+)` \\| (.*) \\|$")
	tick := regexp.MustCompile("`([^`]+)`")
	seen := map[string]bool{}
	for _, m := range row.FindAllStringSubmatch(doc, -1) {
		pkg := m[1]
		names, ok := promise[pkg]
		if !ok {
			t.Errorf("docs/embedding.md promises package %s, which the check doesn't know", pkg)
			continue
		}
		seen[pkg] = true
		var inDoc []string
		for _, n := range tick.FindAllStringSubmatch(m[2], -1) {
			inDoc = append(inDoc, n[1])
		}
		if len(inDoc) == 0 {
			inDoc = []string{"*"}
		}
		var inCheck []string
		for _, n := range names {
			n = strings.TrimSuffix(n, ".*")
			if !slices.Contains(inCheck, n) {
				inCheck = append(inCheck, n)
			}
		}
		slices.Sort(inDoc)
		slices.Sort(inCheck)
		if !slices.Equal(inDoc, inCheck) {
			t.Errorf("%s: docs/embedding.md promises %q, the check %q", pkg, inDoc, inCheck)
		}
	}
	for pkg := range promise {
		if !seen[pkg] {
			t.Errorf("the check promises package %s, which docs/embedding.md doesn't list", pkg)
		}
	}
}

func TestPromisedWireProtocolMinorIsCompatible(t *testing.T) {
	report := `- ProtocolVersion: value changed from "2.1" to "2.2"
- MaxBody: value changed from 1048576 to 2097152
`
	got := promised("wire", report)
	want := []string{"MaxBody: value changed from 1048576 to 2097152"}
	if !slices.Equal(got, want) {
		t.Errorf("promised = %q, want %q", got, want)
	}
	if got := promised("wire", `- ProtocolVersion: value changed from "2.2" to "3.0"`); len(got) != 1 {
		t.Errorf("a protocol major bump = %q, want it reported", got)
	}
}

func TestInstructionsTextIsCompatible(t *testing.T) {
	report := `- Agent: value changed from "To message ..." to "To message ..."
- CodexRule: value changed from "prefix_rule(..." to "prefix_rule(..."
- Agent: removed
`
	if got, want := promised("instructions", report), []string{"Agent: removed"}; !slices.Equal(got, want) {
		t.Errorf("promised = %q, want %q", got, want)
	}
}
