package daemon

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// spammyHeader is how Spammy finds a delivered message's header.
var spammyHeader = regexp.MustCompile(`^\[(?:agent message|message from a person)\b[^\n]*\]`)

// sentNow is the end of the header of a message delivered at once.
var sentNow = regexp.MustCompile(` · sent \d{4}-\d\d-\d\d \d\d:\d\d:\d\d [+-]\d\d:\d\d\]\n`)

func TestFrameSaysWhenAMessageWasSent(t *testing.T) {
	sent := time.Date(2026, 12, 22, 21, 35, 49, 0, time.UTC)
	stamp := "sent " + sent.Local().Format("2006-01-02 15:04:05 -07:00")
	kinds := map[string]wire.Message{
		"agent":  {Thread: "t1", FromHost: "h1", FromTitle: "sender", Text: "hold", Sent: sent},
		"person": {Thread: "t1", FromTitle: "person", Person: true, Text: "hold", Sent: sent},
	}
	for name, read := range map[string]struct {
		at   time.Time
		want string
	}{
		"at once":                   {sent.Add(time.Second), stamp},
		"just under a minute":       {sent.Add(59 * time.Second), stamp},
		"a minute":                  {sent.Add(time.Minute), stamp + " (1m ago)"},
		"minutes":                   {sent.Add(10*time.Minute + 37*time.Second), stamp + " (10m ago)"},
		"an hour":                   {sent.Add(time.Hour + 5*time.Second), stamp + " (1h ago)"},
		"hours":                     {sent.Add(26*time.Hour + 10*time.Minute), stamp + " (26h10m ago)"},
		"ahead of the host's clock": {sent.Add(-10 * time.Minute), stamp},
		"read at an unknown time":   {time.Time{}, stamp},
	} {
		for kind, m := range kinds {
			t.Run(kind+" "+name, func(t *testing.T) {
				got := frame(m, read.at)
				header, text, _ := strings.Cut(got, "\n")
				if !strings.HasSuffix(header, " · "+read.want+"]") {
					t.Errorf("header = %q, want it to end %q", header, read.want)
				}
				if spammyHeader.FindString(got) != header || text != "hold" {
					t.Errorf("frame = %q, want one header line, then the text", got)
				}
			})
		}
	}
}
