package buildinfo

import (
	"fmt"
	"runtime/debug"
)

// Version returns a compact provenance string suitable for lab artifacts.
func Version(component string) string {
	return fmt.Sprintf("%s revision=%s", component, Revision())
}

// Revision is the component-independent VCS revision and modified flag.
// Unavailable build metadata is explicit; unknown never proves equal builds.
// This is diagnostic, never an identity or admission fact.
func Revision() string {
	revision, modified := "unknown", "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Value == "" {
				continue
			}
			switch setting.Key {
			case "vcs.revision":
				revision = setting.Value
			case "vcs.modified":
				modified = setting.Value
			}
		}
	}
	return fmt.Sprintf("%s modified=%s", revision, modified)
}
