package release

import (
	"runtime/debug"
	"testing"
)

func TestFromBuildInfo(t *testing.T) {
	agentbus := modulePath
	for _, tc := range []struct {
		name string
		bi   *debug.BuildInfo
		want string
	}{
		{"go install of agentbus", &debug.BuildInfo{Main: debug.Module{Path: agentbus, Version: "v3.1.0"}}, "v3.1.0"},
		{"agentbus a dependency of its host", &debug.BuildInfo{
			Main: debug.Module{Path: "github.com/awojtas/spammy-agent", Version: "v1.4.0"},
			Deps: []*debug.Module{{Path: "golang.org/x/sys", Version: "v0.30.0"}, {Path: agentbus, Version: "v3.0.2"}},
		}, "v3.0.2"},
		{"a replaced dependency", &debug.BuildInfo{
			Main: debug.Module{Path: "github.com/awojtas/spammy-agent", Version: "(devel)"},
			Deps: []*debug.Module{{Path: agentbus, Version: "v3.0.2", Replace: &debug.Module{Path: "../agentbus", Version: ""}}},
		}, "dev"},
		{"go build in a checkout", &debug.BuildInfo{Main: debug.Module{Path: agentbus, Version: "(devel)"}}, "dev"},
		{"a host without agentbus", &debug.BuildInfo{Main: debug.Module{Path: "example.com/other", Version: "v9.0.0"}}, "dev"},
		{"no build info", nil, "dev"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := fromBuildInfo(tc.bi); got != tc.want {
				t.Fatalf("fromBuildInfo = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestModulePath(t *testing.T) {
	if modulePath != "github.com/awojtas/agentbus/v3" {
		t.Fatalf("modulePath = %q", modulePath)
	}
}

func TestStampWins(t *testing.T) {
	t.Cleanup(func() { stamped = "" })
	Stamp("v3.2.0")
	if got := Version(); got != "v3.2.0" {
		t.Fatalf("Version = %q after Stamp, want v3.2.0", got)
	}
}
