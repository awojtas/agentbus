package broker

import (
	"context"
	"testing"

	"github.com/awojtas/agentbus/v3/wire"
)

// A daemon from before titles were cleaned reports them as they were registered.
func TestSyncHostCleansTitles(t *testing.T) {
	s := open(t)
	reports := []wire.Report{
		{ID: "a", Title: "two\nlines", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "b", Title: "two lines", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
		{ID: "c", Title: "other", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	}
	if err := s.syncHost(context.Background(), "host1", reports); err != nil {
		t.Fatal(err)
	}
	got := listed(t, s)
	for id, want := range map[string]string{"a": "two lines-2", "b": "two lines", "c": "other"} {
		if got[id].Title != want {
			t.Errorf("%s is listed as %q, want %q", id, got[id].Title, want)
		}
	}
	if m := send(t, s, "c", wire.SendRequest{ID: "m1", To: "two lines-2", Text: "hi"}); m.To != "a" {
		t.Errorf("sent to %q, want a", m.To)
	}
}

func TestSyncHostRefusesATitleWithNothingPrintable(t *testing.T) {
	s := open(t)
	err := s.syncHost(context.Background(), "host1", []wire.Report{
		{ID: "a", Title: "\n ", Harness: wire.HarnessClaude, Status: wire.StatusIdle},
	})
	if code(t, err) != wire.ErrBadRequest {
		t.Errorf("err = %v, want bad_request", err)
	}
}
