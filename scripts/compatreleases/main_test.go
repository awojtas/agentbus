package main

import (
	"errors"
	"slices"
	"testing"
)

func TestReleases(t *testing.T) {
	type release struct{ tag, protocol string }
	for _, tc := range []struct {
		name, now string
		history   []release // newest first
		want      []string
	}{
		{"the latest speaks this minor", "2.10",
			[]release{{"v3.7.0", "2.10"}, {"v3.6.0", "2.9"}, {"v3.5.0", "2.9"}}, []string{"v3.7.0", "v3.6.0"}},
		{"several releases on this minor", "2.10",
			[]release{{"v3.8.0", "2.10"}, {"v3.7.0", "2.10"}, {"v3.6.0", "2.9"}}, []string{"v3.8.0", "v3.6.0"}},
		{"the latest is the previous minor", "2.10",
			[]release{{"v3.6.0", "2.9"}, {"v3.5.0", "2.9"}, {"v3.1.0", "2.8"}}, []string{"v3.6.0"}},
		{"the major has no earlier minor", "3.0",
			[]release{{"v4.0.0", "3.0"}, {"v3.9.0", "2.10"}}, []string{"v4.0.0"}},
		{"the latest is on the major before", "3.0",
			[]release{{"v3.9.0", "2.10"}, {"v3.6.0", "2.9"}}, []string{"v3.9.0"}},
		{"the previous minor was never released", "2.10",
			[]release{{"v3.7.0", "2.10"}, {"v3.6.0", "2.8"}}, []string{"v3.7.0"}},
		{"no release before this minor", "2.10",
			[]release{{"v3.7.0", "2.10"}}, []string{"v3.7.0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tags []string
			protocols := map[string]string{}
			for _, r := range tc.history {
				tags = append(tags, r.tag)
				protocols[r.tag] = r.protocol
			}
			got, err := releases(tags, tc.now, func(tag string) (string, error) { return protocols[tag], nil })
			if err != nil || !slices.Equal(got, tc.want) {
				t.Errorf("releases = %v, %v, want %v", got, err, tc.want)
			}
		})
	}
}

// An empty or partial answer would let the jobs pass having tested less than they should.
func TestReleasesFails(t *testing.T) {
	if got, err := releases(nil, "2.10", nil); err == nil {
		t.Errorf("no tags answered %v, want an error", got)
	}
	unread := errors.New("unread")
	got, err := releases([]string{"v3.7.0", "v3.6.0"}, "2.10", func(tag string) (string, error) {
		if tag == "v3.6.0" {
			return "", unread
		}
		return "2.10", nil
	})
	if !errors.Is(err, unread) {
		t.Errorf("an unreadable tag answered %v, %v, want its error", got, err)
	}
}
