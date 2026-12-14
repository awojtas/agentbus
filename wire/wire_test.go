package wire

import "testing"

func TestCompatible(t *testing.T) {
	for v, want := range map[string]bool{
		"2.1": true, "2.0": true, "2.2": false, "1.9": false, "1.0": false, "3.0": false, "": false, "2": false, "2.x": false, "2.-1": false,
	} {
		if got := Compatible(v); got != want {
			t.Errorf("Compatible(%q) = %v, want %v", v, got, want)
		}
	}
}
