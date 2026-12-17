package main

import "github.com/awojtas/agentbus/v3/internal/release"

// A go install or a host's build isn't stamped, so the release comes from the build info; a stamped
// build hands its stamp on, so a daemon this binary runs reports the same release.
func init() {
	if version == "dev" {
		version = release.Version()
	} else {
		release.Stamp(version)
	}
}
