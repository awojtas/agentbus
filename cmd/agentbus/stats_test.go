package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/awojtas/agentbus/v2/wire"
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
	Since:    sent.Add(-24 * time.Hour),
	Until:    sent,
	Messages: wire.MessageStats{Sent: 5, Delivered: 4, Queued: 1},
	Asks:     wire.AskStats{Asked: 3, Answered: 2, Unanswered: 1, ReplyMedianSeconds: 20, ReplyP90Seconds: 90.4},
}

func TestStats(t *testing.T) {
	d := &statsDaemon{report: report}
	startStats(t, d)
	r := runCLI("", personEnv, "stats", "--since", "24h")
	want := sent.Add(-24*time.Hour).Local().Format("2006-01-02 15:04") + " to " + sent.Local().Format("2006-01-02 15:04") + "\n" +
		"asks:        3 sent, 2 answered, 1 unanswered\n" +
		"reply time:  median 20s, 90th percentile 1m30s\n" +
		"messages:    5 sent: 4 delivered, 1 queued, 0 held, 0 unconfirmed, 0 failed, 0 muted\n" +
		"a person:    0 messages posted\n"
	if r.code != exitOK || r.stdout != want {
		t.Fatalf("stats = %+v, want:\n%s", r, want)
	}
	if len(d.queries) != 1 || d.queries[0] != "since=24h0m0s" {
		t.Errorf("queries = %q", d.queries)
	}

	d.report.Asks = wire.AskStats{Asked: 1, Unanswered: 1}
	if r := runCLI("", personEnv, "stats"); !strings.Contains(r.stdout, "reply time:  no replies\n") || d.queries[1] != "since=24h0m0s" {
		t.Errorf("stats with nothing answered, by default the last day: %+v, queries %q", r, d.queries)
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
		case string:
			if path != ".since" && path != ".until" {
				t.Errorf("%s is a string, %q: the report holds counts and times only", path, v)
			}
		}
	}
	walk("", got)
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
