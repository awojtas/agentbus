package wire

import "testing"

func TestCompatible(t *testing.T) {
	for v, want := range map[string]bool{
		"2.15": true, "2.14": true, "2.16": false, "2.13": false, "2.12": false, "2.11": false, "2.10": false, "2.9": false, "2.0": false, "1.9": false, "1.0": false, "3.0": false, "": false, "2": false, "2.x": false, "2.-1": false,
	} {
		if got := Compatible(v); got != want {
			t.Errorf("Compatible(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestKnownHarness(t *testing.T) {
	for _, h := range []Harness{HarnessClaude, HarnessCodex, HarnessOpenCode, HarnessOther} {
		if !KnownHarness(h) {
			t.Errorf("%q isn't known", h)
		}
	}
	for _, h := range []Harness{"", "Claude", "cursor"} {
		if KnownHarness(h) {
			t.Errorf("%q is known", h)
		}
	}
}

func TestIdentitySession(t *testing.T) {
	vars := []string{"A", "B"}
	for _, c := range []struct {
		id   Identity
		want string
	}{
		{Identity{}, ""},
		{Identity{"B": "b"}, "b"},
		{Identity{"A": "a", "B": "b"}, "a"},
		{Identity{"A": "", "B": "b"}, "b"},
		{Identity{"C": "c"}, ""},
	} {
		if got := c.id.Session(vars); got != c.want {
			t.Errorf("%v: got %q, want %q", c.id, got, c.want)
		}
	}
}
