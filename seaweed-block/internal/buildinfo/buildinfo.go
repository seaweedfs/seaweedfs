package buildinfo

import (
	"fmt"
	"runtime/debug"
)

// Version returns a compact provenance string suitable for lab artifacts.
func Version(component string) string {
	revision := Revision()
	modified := "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.modified":
				if setting.Value != "" {
					modified = setting.Value
				}
			}
		}
	}
	return fmt.Sprintf("%s revision=%s modified=%s", component, revision, modified)
}

// Revision is the component-independent VCS revision, or "unknown" when
// build provenance is unavailable. It is diagnostic, never an identity or
// admission fact; two unknown revisions do not establish equal builds.
func Revision() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" && setting.Value != "" {
				return setting.Value
			}
		}
	}
	return "unknown"
}
