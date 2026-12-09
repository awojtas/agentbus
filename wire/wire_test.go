package wire

import "testing"

func TestCompatible(t *testing.T) {
	for v, want := range map[string]bool{
		"1.0": true, "1.1": false, "0.9": false, "2.0": false, "": false, "1": false, "1.x": false, "1.-1": false,
	} {
		if got := Compatible(v); got != want {
			t.Errorf("Compatible(%q) = %v, want %v", v, got, want)
		}
	}
}
