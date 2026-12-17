// Package release names the agentbus release a binary was built from, whether agentbus is the
// binary's main module or a host such as Spammy built it in.
package release

import (
	"reflect"
	"runtime/debug"
	"strings"
)

// modulePath is agentbus's module path, read from this package's own import path so a major
// version's move to a new path can't leave it stale.
var modulePath = strings.TrimSuffix(reflect.TypeOf(marker{}).PkgPath(), "/internal/release")

type marker struct{}

// stamped is a release set at link time, which wins over the module's build info.
var stamped string

// Stamp records the release a build was stamped with, such as by scripts/build-release.sh.
func Stamp(v string) { stamped = v }

// Version is the release, or "dev" when neither a stamp nor the build info knows it, as in a
// go build in a checkout.
func Version() string {
	if stamped != "" {
		return stamped
	}
	bi, _ := debug.ReadBuildInfo()
	return fromBuildInfo(bi)
}

func fromBuildInfo(bi *debug.BuildInfo) string {
	if bi == nil {
		return "dev"
	}
	m := &bi.Main
	if m.Path != modulePath {
		m = nil
		for _, d := range bi.Deps {
			if d.Path == modulePath {
				m = d
				break
			}
		}
	}
	if m == nil {
		return "dev"
	}
	if m.Replace != nil {
		m = m.Replace
	}
	if m.Version == "" || m.Version == "(devel)" {
		return "dev"
	}
	return m.Version
}
