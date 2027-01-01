package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v3/wire"
)

// statsDaemon answers /v1/stats with report, or with refusal when it is set, and records each query.
type statsDaemon struct {
	report  wire.Stats
	refusal *wire.Error
	queries []string
}

func startStats(t *testing.T, d *statsDaemon) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path != "/v1/stats":
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(wire.Error{Code: wire.ErrNotFound, Message: "no route"})
		case d.refusal != nil:
			w.WriteHeader(http.StatusNotImplemented)
			_ = json.NewEncoder(w).Encode(d.refusal)
		default:
			d.queries = append(d.queries, r.URL.RawQuery)
			_ = json.NewEncoder(w).Encode(d.report)
		}
	}))
	t.Cleanup(srv.Close)
	setConnect(t, func() (*http.Client, string, error) { return srv.Client(), srv.URL, nil })
}

var report = wire.Stats{
	Since:     sent.Add(-24 * time.Hour),
	Until:     sent,
	Messages:  wire.MessageStats{Sent: 5, Delivered: 4, Queued: 1},
	Asks:      wire.AskStats{Asked: 3, Answered: 2, Unanswered: 1, ReplyMedianSeconds: 20, ReplyP90Seconds: 90.4},
	Delivery:  &wire.DeliveryStats{WaitMedianSeconds: 3, WaitP90Seconds: 133, WaitLongestSeconds: 732},
	Unreached: &wire.UnreachedStats{UnknownTitle: 2, AmbiguousTitle: 1, AmbiguousRole: 1},
}

func TestStats(t *testing.T) {
	d := &statsDaemon{report: report}
	startStats(t, d)
	r := runCLI("", personEnv, "stats", "--since", "24h")
	want := sent.Add(-24*time.Hour).Local().Format("2006-01-02 15:04") + " to " + sent.Local().Format("2006-01-02 15:04") + "\n" +
		"threads:     3 started, 2 got a reply, 1 with no reply\n" +
		"reply time:  median 20s, 90th percentile 1m30s\n" +
		"delivery:    median 3s, 90th percentile 2m13s, longest 12m12s\n" +
		"messages:    5 sent: 4 delivered, 1 queued, 0 held, 0 unconfirmed, 0 failed, 0 muted, 0 withdrawn\n" +
		"unreached:   4 sends reached no one: 2 unknown title, 1 ambiguous title, 0 unknown role, 1 ambiguous role\n" +
		"a person:    0 messages posted\n" +
		"no reply:    agentbus threads --no-reply lists them\n" +
		"queued:      agentbus threads --queued lists every message still waiting, oldest first\n"
	if r.code != exitOK || r.stdout != want {
		t.Fatalf("stats = %+v, want:\n%s", r, want)
	}
	if len(d.queries) != 1 || d.queries[0] != "since=24h0m0s" {
		t.Errorf("queries = %q", d.queries)
	}

	d.report.Asks = wire.AskStats{Asked: 1, Unanswered: 1}
	if r := runCLI("", personEnv, "stats"); !strings.Contains(r.stdout, "reply time:  no replies\n") || d.queries[1] != "since=24h0m0s" {
		t.Errorf("stats with no replies, by default the last day: %+v, queries %q", r, d.queries)
	}
}

func TestStatsDeliveryWait(t *testing.T) {
	none := report
	none.Messages = wire.MessageStats{Sent: 1, Queued: 1}
	none.Delivery = &wire.DeliveryStats{}
	startStats(t, &statsDaemon{report: none})
	if r := runCLI("", personEnv, "stats"); r.code != exitOK || !strings.Contains(r.stdout, "\ndelivery:    no deliveries\n") {
		t.Errorf("stats with nothing delivered = %+v", r)
	}
	if r := runCLI("", personEnv, "stats", "--json"); r.code != exitOK || strings.Contains(r.stdout, "wait") {
		t.Errorf("stats --json with nothing delivered = %+v, want no figures", r)
	}

	// An older broker's report, whether or not it delivered anything, says nothing of the wait.
	for _, m := range []wire.MessageStats{report.Messages, none.Messages} {
		older := report
		older.Messages, older.Delivery = m, nil
		startStats(t, &statsDaemon{report: older})
		for _, args := range [][]string{{"stats"}, {"stats", "--json"}} {
			if r := runCLI("", personEnv, args...); r.code != exitOK || strings.Contains(r.stdout, "delivery") {
				t.Errorf("%v from an older broker = %+v, want no delivery", args, r)
			}
		}
	}
}

// A broker or daemon older than protocol 2.7 leaves unreached sends out of the report, which isn't the
// same as none.
func TestStatsFromABrokerThatDoesntCountUnreached(t *testing.T) {
	older := report
	older.Unreached = nil
	startStats(t, &statsDaemon{report: older})
	if r := runCLI("", personEnv, "stats"); r.code != exitOK || !strings.Contains(r.stdout, "unreached:   not reported: the broker or daemon is older than protocol 2.7\n") {
		t.Errorf("stats from an older broker = %+v", r)
	}
	r := runCLI("", personEnv, "stats", "--json")
	if r.code != exitOK || strings.Contains(r.stdout, "unreached") {
		t.Errorf("stats --json from an older broker = %+v, want no unreached", r)
	}
	var st wire.Stats
	if err := json.Unmarshal([]byte(`{"since":"2026-01-01T00:00:00Z","until":"2026-01-02T00:00:00Z","messages":{"sent":1},"asks":{},"personMessages":0}`), &st); err != nil || st.Unreached != nil {
		t.Errorf("an older broker's report decodes to %+v, %v; want unreached absent", st, err)
	}
}

func TestStatsJSONHoldsCountsOnly(t *testing.T) {
	startStats(t, &statsDaemon{report: report})
	r := runCLI("", personEnv, "stats", "--json")
	var got map[string]any
	if err := json.Unmarshal([]byte(r.stdout), &got); err != nil || r.code != exitOK {
		t.Fatalf("stats --json = %+v, %v", r, err)
	}
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, e := range v {
				walk(path+"."+k, e)
			}
		case nil:
			t.Errorf("%s is null", path)
		case string:
			if path != ".since" && path != ".until" {
				t.Errorf("%s is a string, %q: the report holds counts and times only", path, v)
			}
		}
	}
	walk("", got)
	// Scripts read these names, whatever the printed report calls them.
	asks, _ := got["asks"].(map[string]any)
	for k, want := range map[string]float64{"asked": 3, "answered": 2, "unanswered": 1, "replyMedianSeconds": 20, "replyP90Seconds": 90.4} {
		if asks[k] != want {
			t.Errorf("stats --json asks.%s = %v, want %v", k, asks[k], want)
		}
	}
	if u, ok := got["unreached"].(map[string]any); !ok || u["unknownTitle"] != 2.0 || u["ambiguousRole"] != 1.0 {
		t.Errorf("stats --json unreached = %v", got["unreached"])
	}
}

func TestStatsRefusals(t *testing.T) {
	startStats(t, &statsDaemon{refusal: &wire.Error{Code: wire.ErrUnsupported, Message: "the broker is too old for stats"}})
	if r := runCLI("", personEnv, "stats"); r.code != exitRefused || r.stderr != "the broker is too old for stats\n" {
		t.Errorf("stats from a broker too old = %+v", r)
	}
	for _, args := range [][]string{{"stats", "--since", "0s"}, {"stats", "--since", "-1h"}, {"stats", "extra"}} {
		if r := runCLI("", personEnv, args...); r.code != exitUsage {
			t.Errorf("%v = %+v, want usage", args, r)
		}
	}
}

// From a count of failed messages, stats points at the command that lists them, over the same period.
func TestStatsPointsAtTheFailedMessages(t *testing.T) {
	failed := report
	failed.Messages = wire.MessageStats{Sent: 6, Delivered: 1, Failed: 5}
	failed.Asks = wire.AskStats{}
	startStats(t, &statsDaemon{report: failed})
	for args, want := range map[string]string{
		"":            "failed:      agentbus threads --failed lists them\n",
		"--since 72h": "failed:      agentbus threads --failed --since 72h lists them\n",
		"--since 90m": "failed:      agentbus threads --failed --since 1h30m lists them\n",
	} {
		r := runCLI("", personEnv, append([]string{"stats"}, strings.Fields(args)...)...)
		if r.code != exitOK || !strings.HasSuffix(r.stdout, "a person:    0 messages posted\n"+want) {
			t.Errorf("stats %s = %+v, want it to end %q", args, r, want)
		}
	}
	startStats(t, &statsDaemon{report: report})
	if r := runCLI("", personEnv, "stats"); strings.Contains(r.stdout, "--failed") {
		t.Errorf("stats with nothing failed points at the failed list: %q", r.stdout)
	}
}

// From a count of threads with no reply, stats points at the command that lists them, over the same
// period.
func TestStatsPointsAtTheThreadsWithNoReply(t *testing.T) {
	startStats(t, &statsDaemon{report: report})
	if r := runCLI("", personEnv, "stats", "--since", "72h"); r.code != exitOK ||
		!strings.Contains(r.stdout, "\nno reply:    agentbus threads --no-reply --since 72h lists them\n") {
		t.Errorf("stats --since 72h = %+v", r)
	}
	replied := report
	replied.Asks = wire.AskStats{Asked: 2, Answered: 2}
	startStats(t, &statsDaemon{report: replied})
	if r := runCLI("", personEnv, "stats"); r.code != exitOK || strings.Contains(r.stdout, "--no-reply") {
		t.Errorf("stats with every thread replied to = %+v, want no command", r)
	}
}

// A period that reaches before the broker's history starts is cut short there, and stats says so.
func TestStatsSaysWhereTheHistoryStarts(t *testing.T) {
	held := report
	held.Since, held.History = brokerStart, &wire.History{Since: brokerStart}
	startStats(t, &statsDaemon{report: held})
	start := brokerStart.Local().Format("2006-01-02 15:04")
	r := runCLI("", personEnv, "stats", "--since", "108h")
	if want := start + " to " + sent.Local().Format("2006-01-02 15:04") + "\nhistory:     since " + start +
		"; the period before that isn't held\n"; r.code != exitOK || !strings.HasPrefix(r.stdout, want) {
		t.Errorf("stats --since 108h = %+v, want it to start %q", r, want)
	}
	if r := runCLI("", personEnv, "stats", "--since", "24h"); strings.Contains(r.stdout, "history") {
		t.Errorf("stats over a period the broker holds = %q, want no history line", r.stdout)
	}

	held.History.Upgraded = true
	startStats(t, &statsDaemon{report: held})
	if r := runCLI("", personEnv, "stats", "--since", "108h"); !strings.Contains(r.stdout, "history:     since "+start+" (its database is older") {
		t.Errorf("stats from an upgraded database = %q", r.stdout)
	}
	r = runCLI("", personEnv, "stats", "--since", "108h", "--json")
	var st wire.Stats
	if err := json.Unmarshal([]byte(r.stdout), &st); err != nil || st.History == nil || !st.History.Since.Equal(brokerStart) || !st.History.Upgraded {
		t.Errorf("stats --json = %q, %v", r.stdout, err)
	}
}

// From a count of queued messages, stats points at the command that lists what is waiting, which has
// no period.
func TestStatsPointsAtTheQueuedMessages(t *testing.T) {
	startStats(t, &statsDaemon{report: report})
	if r := runCLI("", personEnv, "stats", "--since", "72h"); r.code != exitOK ||
		!strings.HasSuffix(r.stdout, "\nqueued:      agentbus threads --queued lists every message still waiting, oldest first\n") {
		t.Errorf("stats with one queued = %+v", r)
	}
	none := report
	none.Messages = wire.MessageStats{Sent: 4, Delivered: 4}
	startStats(t, &statsDaemon{report: none})
	if r := runCLI("", personEnv, "stats"); r.code != exitOK || strings.Contains(r.stdout, "--queued") {
		t.Errorf("stats with nothing queued = %+v, want no command", r)
	}
}
