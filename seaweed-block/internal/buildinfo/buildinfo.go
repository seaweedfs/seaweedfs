package buildinfo

import (
	"fmt"
	"runtime/debug"

	"github.com/seaweedfs/seaweed-block/core/geometry"
)

// LabMarker is in every revision of a lab build (geometry.LabBigVolume), and
// V11FormatMarker in every revision of a build with the draft v1.1 store
// format (V11FormatDraft): a published image refuses any binary that reports
// either (scripts/refuse-lab-binary.sh, run in each image Dockerfile, refuses
// "LAB BUILD").
const (
	LabMarker       = "LAB BUILD(swblock_lab_bigvol)"
	V11FormatMarker = "LAB BUILD(swblock_v11_format)"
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
	out := fmt.Sprintf("%s modified=%s", revision, modified)
	if geometry.LabBigVolume {
		out += " " + LabMarker
	}
	if V11FormatDraft {
		out += " " + V11FormatMarker
	}
	return out
}
