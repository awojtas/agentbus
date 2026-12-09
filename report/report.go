// Package report reads a child session's turn as its report to the session that launched it
// (Spammy's docs/inter-agent-messaging.md, Completion routing).
package report

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/awojtas/agentbus/wire"
)

// doneLine is a child's done line. The AGENTDECK_ spelling is accepted while agent-deck's skills
// still print it.
var doneLine = regexp.MustCompile(`(?m)^===(?:AGENTDECK_)?DONE===[ \t]+status=(ok|fail)[ \t]+summary=(.*?)[ \t]*\r?$`)

// needLine is a line that asks the parent something.
var needLine = regexp.MustCompile(`(?m)^NEED:`)

// Report is what a turn tells the parent.
type Report struct {
	Kind   wire.Kind
	Urgent bool
	Text   string
}

// Of reads a turn's last message. A done line is an urgent completion, its status and summary; a
// NEED: line, or a message ending in a question, is urgent progress; anything else is progress the
// parent reads without being woken. An empty message is no report.
func Of(last string) (Report, bool) {
	last = strings.TrimSpace(last)
	if last == "" {
		return Report{}, false
	}
	if all := doneLine.FindAllStringSubmatch(last, -1); len(all) > 0 {
		m := all[len(all)-1]
		return Report{Kind: wire.KindCompletion, Urgent: true, Text: clip("Done (" + m[1] + "): " + m[2])}, true
	}
	urgent := needLine.MatchString(last) || strings.HasSuffix(last, "?")
	return Report{Kind: wire.KindProgress, Urgent: urgent, Text: clip(last)}, true
}

// clip keeps a long message's end, where a turn says where it got to, within wire.MaxText.
func clip(s string) string {
	if len(s) <= wire.MaxText {
		return s
	}
	const mark = "…"
	cut := len(s) - (wire.MaxText - len(mark))
	for cut < len(s) && !utf8.RuneStart(s[cut]) {
		cut++
	}
	return mark + s[cut:]
}
