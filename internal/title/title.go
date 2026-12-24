// Package title makes session titles fit to list and to put in a message's one-line header.
package title

import (
	"strconv"
	"strings"
	"unicode"
)

// Clean is t as one line: each run of spaces and of what isn't printable is one space, with none at
// either end. It is never longer than t, and is empty when nothing in t is printable.
func Clean(t string) string {
	return strings.Join(strings.FieldsFunc(strings.ToValidUTF8(t, " "), func(r rune) bool {
		return r == ' ' || !unicode.IsPrint(r)
	}), " ")
}

// CleanAll cleans one host's titles. One that cleaning changed gives way to the others, as Free has
// it, since two sessions the host told apart must stay apart; titles that were already the same stay
// so if they were clean.
func CleanAll(titles []string) []string {
	out := make([]string, len(titles))
	taken := map[string]bool{}
	for i, t := range titles {
		if out[i] = Clean(t); out[i] == t {
			taken[t] = true
		}
	}
	for i, t := range titles {
		if out[i] != t && out[i] != "" {
			out[i] = Free(out[i], taken)
			taken[out[i]] = true
		}
	}
	return out
}

// Free is t, or when it is taken, t with the first free -2, -3… after it.
func Free(t string, taken map[string]bool) string {
	free := t
	for n := 2; taken[free]; n++ {
		free = t + "-" + strconv.Itoa(n)
	}
	return free
}
