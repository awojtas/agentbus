package title

import (
	"slices"
	"testing"
)

func TestClean(t *testing.T) {
	for in, want := range map[string]string{
		"plain title":       "plain title",
		"été 日本 🚀":          "été 日本 🚀",
		"two\nlines":        "two lines",
		"two\r\n\r\nlines":  "two lines",
		"a\u2028b\u0085c":   "a b c",
		"tab\there":         "tab here",
		"esc\x1b[31mred":    "esc [31mred",
		"no\u00a0break":     "no break",
		"  padded   out \n": "padded out",
		"bad\xffbyte":       "bad byte",
		"\n\t \x00":         "",
		"":                  "",
	} {
		if got := Clean(in); got != want {
			t.Errorf("Clean(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCleanAllKeepsTitlesApart(t *testing.T) {
	in := []string{"a\nb", "a\tb", "a b", "a b-2", "same", "same", "\n", "\t"}
	want := []string{"a b-3", "a b-4", "a b", "a b-2", "same", "same", "", ""}
	if got := CleanAll(in); !slices.Equal(got, want) {
		t.Errorf("CleanAll = %q, want %q", got, want)
	}
}
