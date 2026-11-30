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
