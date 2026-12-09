package report

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/awojtas/agentbus/wire"
)

func TestOf(t *testing.T) {
	for _, tc := range []struct {
		name, last string
		want       Report
	}{
		{"done", "Merged it.\n===AGENTDECK_DONE=== status=ok summary=PR #12 merged",
			Report{wire.KindCompletion, true, "Done (ok): PR #12 merged"}},
		{"done without the prefix", "===DONE=== status=fail summary=tests won't pass  ",
			Report{wire.KindCompletion, true, "Done (fail): tests won't pass"}},
		{"the last done line wins", "===DONE=== status=fail summary=a\n===DONE=== status=ok summary=b",
			Report{wire.KindCompletion, true, "Done (ok): b"}},
		{"need", "Blocked on the token.\nNEED: the relay token", Report{wire.KindProgress, true, "Blocked on the token.\nNEED: the relay token"}},
		{"question", "Should I squash it?", Report{wire.KindProgress, true, "Should I squash it?"}},
		{"progress", "Wrote the parser.", Report{wire.KindProgress, false, "Wrote the parser."}},
		{"a done line quoted mid-line isn't one", "Print `===DONE=== status=ok summary=x` when done.",
			Report{wire.KindProgress, false, "Print `===DONE=== status=ok summary=x` when done."}},
		{"a bad status isn't a done line", "===DONE=== status=maybe summary=x", Report{wire.KindProgress, false, "===DONE=== status=maybe summary=x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := Of(tc.last)
			if !ok || got != tc.want {
				t.Fatalf("Of(%q) = %+v, %v; want %+v", tc.last, got, ok, tc.want)
			}
		})
	}
	if _, ok := Of("  \n "); ok {
		t.Error("an empty turn made a report")
	}
}

func TestLongProgressKeepsItsEnd(t *testing.T) {
	long := strings.Repeat("é", wire.MaxText) + " where I got to"
	got, _ := Of(long)
	if len(got.Text) > wire.MaxText || !utf8.ValidString(got.Text) || !strings.HasSuffix(got.Text, "where I got to") || !strings.HasPrefix(got.Text, "…") {
		t.Fatalf("clipped to %d bytes, valid %v, ending %q", len(got.Text), utf8.ValidString(got.Text), got.Text[len(got.Text)-20:])
	}
}
