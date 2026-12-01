package buildinfo

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/geometry"
)

// A lab build names itself in every revision (so in -version and in the
// volume's /status); a release build never does.
func TestRevisionNamesALabBuild(t *testing.T) {
	has := strings.Contains(Revision(), LabMarker) && strings.Contains(Version("x"), LabMarker)
	if has != geometry.LabBigVolume {
		t.Fatalf("lab build %v, revision %q", geometry.LabBigVolume, Revision())
	}
}

// A build with the draft v1.1 store format names itself in every revision,
// independently of the lab cap tag; a release build never does.
func TestRevisionNamesADraftFormatBuild(t *testing.T) {
	has := strings.Contains(Revision(), V11FormatMarker) && strings.Contains(Version("x"), V11FormatMarker)
	if has != V11FormatDraft {
		t.Fatalf("draft format build %v, revision %q", V11FormatDraft, Revision())
	}
	if strings.Contains(Revision(), LabMarker) != geometry.LabBigVolume {
		t.Fatalf("the cap tag's marker does not follow the cap tag alone: %q", Revision())
	}
}
